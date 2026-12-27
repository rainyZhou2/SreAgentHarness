package localapp

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/localdb"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/store/cpsql"
)

// Files that never go into a backup: credentials and scratch space.
var secretFiles = map[string]bool{"token": true, "token.json": true, "local.env": true, ".lock": true}

const backupFormat = 3

// BackupManifest describes a backup archive.
type BackupManifest struct {
	DeltaFiles           int       `json:"delta_files,omitempty"`
	SavedBytes           int64     `json:"saved_bytes,omitempty"`
	BaseDigest           string    `json:"base_sha256,omitempty"`
	Reused               int       `json:"reused_files,omitempty"`
	Digest               string    `json:"sha256,omitempty"`
	EmbeddedControlPlane bool      `json:"embedded_control_plane,omitempty"`
	Format               int       `json:"format"`
	SchemaVersion        int       `json:"schema_version"`
	CreatedAt            time.Time `json:"created_at"`
	Files                int       `json:"files"`
	Bytes                int64     `json:"bytes"`
	HasControlPlane      bool      `json:"has_control_plane,omitempty"`
}

// Backup snapshots SQLite databases before copying event archives and artifacts.
// Installation credentials (token files and local.env) stay in the data directory.
func Backup(dataDir, out string) (BackupManifest, error) {
	return BackupWithBase(dataDir, out, "")
}
func BackupWithBase(dataDir, out, baseArchive string) (BackupManifest, error) {
	var m BackupManifest
	base, err := openBase(baseArchive)
	if err != nil {
		return m, err
	}
	defer base.close()
	root, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		return m, err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(out))
	if err != nil {
		return m, err
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return m, err
	}
	parent, err = filepath.Abs(parent)
	if err != nil {
		return m, err
	}
	for _, sub := range []string{"events", "artifacts"} {
		if rel, err := filepath.Rel(filepath.Join(root, sub), parent); err == nil && filepath.IsLocal(rel) {
			return m, errors.New("backup destination overlaps archived data")
		}
	}
	dbPath := kernelPath(dataDir)
	if _, err := os.Stat(dbPath); err != nil {
		return m, fmt.Errorf("no harness database in %s", dataDir)
	}
	if _, err := os.Stat(out); err == nil {
		return m, fmt.Errorf("%s already exists", out)
	}
	tmpDir, err := os.MkdirTemp(filepath.Dir(out), ".backup-*")
	if err != nil {
		return m, err
	}
	defer os.RemoveAll(tmpDir)
	snap := filepath.Join(tmpDir, "harness.db")
	cpSnap, err := snapshotDatabases(dataDir, dbPath, snap)
	if err != nil {
		return m, err
	}

	version, embedded, err := validateSnapshots(tmpDir, cpSnap != "")
	if err != nil {
		return m, err
	}

	staged := filepath.Join(tmpDir, "backup.tgz")
	f, err := os.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return m, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	hash := sha256.New()

	add := func(name, src string) error {
		st, err := os.Lstat(src)
		if err != nil {
			return err
		}
		if !st.Mode().IsRegular() || st.Size() > maxRestoreBytes-m.Bytes-(1<<20) {
			return errors.New("unsafe or oversized backup source")
		}
		in, err := os.Open(src)
		if err != nil {
			return err
		}
		defer in.Close()
		if info, err := in.Stat(); err != nil || !os.SameFile(st, info) {
			return errors.New("backup source changed")
		}
		// Append-only logs can grow while we copy: take exactly the size
		// seen now.
		size := st.Size()
		h := &tar.Header{Name: name, Mode: 0600, Size: size, ModTime: st.ModTime(), Typeflag: tar.TypeReg}
		var writer io.Writer = io.MultiWriter(tw, hash)
		var bits blockMap
		if base.root != "" && size > 0 && deltaTarget(name) {
			bits, h.Size, err = base.changes(name, in, size)
			if err != nil {
				return err
			}
			if bits != nil {
				h.PAXRecords = map[string]string{baseArtifact: base.digest, deltaSize: strconv.FormatInt(size, 10)}
				m.BaseDigest = base.digest
				m.DeltaFiles++
				m.SavedBytes += size - h.Size
			}
			if h.Size == 0 {
				h.PAXRecords = map[string]string{baseArtifact: base.digest}
				writer = hash
				m.Reused++
				m.BaseDigest = base.digest
			}
		}
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		fmt.Fprintf(hash, "%d/%s/%d/", len(name), name, size)
		m.Files++
		m.Bytes += size
		if bits != nil {
			return bits.write(tw, hash, in, size)
		}
		_, err = io.CopyN(writer, in, size)
		if errors.Is(err, io.EOF) { // shrank meanwhile: pad is impossible, fail
			return fmt.Errorf("%s changed while being copied", src)
		}
		return err
	}
	m = BackupManifest{
		Format: backupFormat, EmbeddedControlPlane: embedded,
		SchemaVersion:   version,
		CreatedAt:       time.Now().UTC(),
		HasControlPlane: cpSnap != "",
	}
	if err := add("harness.db", snap); err != nil {
		return m, err
	}
	if cpSnap != "" {
		if err := add("controlplane.db", cpSnap); err != nil {
			return m, err
		}
	}
	if cfg := filepath.Join(dataDir, "harness.local.json"); fileExists(cfg) {
		if err := add("harness.local.json", cfg); err != nil {
			return m, err
		}
	}
	for _, sub := range []string{"events", "artifacts"} {
		root := filepath.Join(dataDir, sub)
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					return nil
				}
				return err
			}
			if d.IsDir() || !d.Type().IsRegular() || strings.HasPrefix(d.Name(), ".tmp") {
				return nil
			}
			rel, _ := filepath.Rel(dataDir, p)
			return add(filepath.ToSlash(rel), p)
		})
		if err != nil {
			return m, err
		}
	}
	m.Digest = hex.EncodeToString(hash.Sum(nil))
	mb, err := json.Marshal(m)
	if err != nil {
		return m, err
	}
	if err := tw.WriteHeader(&tar.Header{Name: "manifest.json", Mode: 0o600, Size: int64(len(mb)), ModTime: m.CreatedAt, Typeflag: tar.TypeReg}); err != nil {
		return m, err
	}
	if _, err := tw.Write(mb); err != nil {
		return m, err
	}
	if err := tw.Close(); err != nil {
		return m, err
	}
	if err := gz.Close(); err != nil {
		return m, err
	}
	if err := f.Sync(); err != nil {
		return m, err
	}
	if err := f.Close(); err != nil {
		return m, err
	}
	ok = true
	if err := os.Link(staged, out); err != nil {
		return m, fmt.Errorf("publish backup: %w", err)
	}
	return m, nil
}

func snapshotDatabases(dataDir, dbPath, snap string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	db, err := sql.Open("sqlite", localdb.URI(dbPath)+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return "", err
	}
	defer db.Close()
	// data_version comparisons are meaningful only on the same connection.
	conn, err := db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	var before, after int64
	if err := conn.QueryRowContext(ctx, "PRAGMA data_version").Scan(&before); err != nil {
		return "", err
	}
	if _, err := conn.ExecContext(ctx, "VACUUM INTO ?", snap); err != nil {
		return "", fmt.Errorf("snapshot database: %w", err)
	}
	path, custom := controlPath(dataDir)
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) && !custom {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return "", errors.New("invalid controlplane.db")
	}
	cp, err := sql.Open("sqlite", localdb.URI(path)+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return "", err
	}
	defer cp.Close()
	cpSnap := filepath.Join(filepath.Dir(snap), "controlplane.db")
	if _, err := cp.ExecContext(ctx, "VACUUM INTO ?", cpSnap); err != nil {
		return "", fmt.Errorf("snapshot controlplane database: %w", err)
	}
	if err := conn.QueryRowContext(ctx, "PRAGMA data_version").Scan(&after); err != nil {
		return "", err
	}
	if before != after {
		return "", errors.New("harness database changed during control plane snapshot; retry backup with writes paused")
	}
	return cpSnap, nil
}

func validateSnapshots(dir string, hasControlPlane bool) (int, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	version, err := localstore.InspectSQLite(ctx, filepath.Join(dir, "harness.db"))
	if err != nil {
		return 0, false, fmt.Errorf("invalid harness.db: %w", err)
	}
	if version > localstore.SchemaVersion {
		return 0, false, fmt.Errorf("invalid harness.db: %w (schema v%d)", localstore.ErrNewerSchema, version)
	}
	db, err := sql.Open("sqlite", localdb.URI(filepath.Join(dir, "harness.db"))+"?mode=ro")
	if err != nil {
		return 0, false, err
	}
	defer db.Close()
	if version >= 8 {
		if err := localstore.ValidateArchives(ctx, db); err != nil {
			return 0, false, fmt.Errorf("validate event archives: %w", err)
		}
	}
	embedded, err := hasEmbeddedControl(ctx, db)
	if err != nil {
		return 0, false, err
	}
	if embedded {
		if hasControlPlane {
			return 0, false, errors.New("conflicting control plane snapshots")
		}
		if err := cpsql.ValidateSQLiteSnapshot(ctx, filepath.Join(dir, "harness.db")); err != nil {
			return 0, false, fmt.Errorf("invalid embedded control plane: %w", err)
		}
	}
	if hasControlPlane {
		if err := cpsql.ValidateSQLiteSnapshot(ctx, filepath.Join(dir, "controlplane.db")); err != nil {
			return 0, false, fmt.Errorf("invalid controlplane.db: %w", err)
		}
	}
	return version, embedded, nil
}

func fileExists(p string) bool { _, err := os.Stat(p); return err == nil }

const maxRestoreBytes = 64 << 30

// Restore replaces the data directory with the contents of a backup. The
// harness must not be running (the data directory lock is taken). The old
// directory is never deleted: it is renamed to <dir>.before-restore-<time>,
// and its credentials (token files, local.env) are carried over so existing
// clients keep working. It returns where the old data went ("" if there was none).
func Restore(dataDir, archive string) (previous string, m BackupManifest, err error) {
	return RestoreWithBase(dataDir, archive, "")
}
func RestoreWithBase(dataDir, archive, baseArchive string) (previous string, m BackupManifest, err error) {
	if filepath.Clean(kernelPath(dataDir)) != filepath.Join(dataDir, "harness.db") {
		return "", m, errors.New("unset HARNESS_LOCAL_DB before restore; kernel snapshots are restored as harness.db in the destination")
	}
	if _, custom := controlPath(dataDir); custom {
		return "", m, errors.New("unset HARNESS_CONTROLPLANE_DB before restore; separate snapshots are restored inside the destination directory")
	}
	base, err := openBase(baseArchive)
	if err != nil {
		return "", m, err
	}
	defer base.close()
	return restoreArchive(dataDir, archive, base)
}

func restoreArchive(dataDir, archive string, base backupBase) (previous string, m BackupManifest, err error) {
	reused, deltas := 0, 0
	var saved int64
	in, err := os.Open(archive)
	if err != nil {
		return "", m, err
	}
	defer in.Close()
	release, existing, err := lockDirectory(dataDir, false)
	if err != nil {
		return "", m, err
	}
	defer release()
	dataDir = filepath.Clean(dataDir)
	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	tmp, err := os.MkdirTemp(filepath.Dir(dataDir), ".restore-*")
	if err != nil {
		return "", m, err
	}
	committed := false
	defer func() {
		if !committed {
			os.RemoveAll(tmp)
		}
	}()
	gz, err := gzip.NewReader(in)
	if err != nil {
		return "", m, fmt.Errorf("not a harness backup: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	hash := sha256.New()
	var total int64
	var files int
	var hasControlPlane bool
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", m, fmt.Errorf("read backup: %w", err)
		}
		if h.Typeflag != tar.TypeReg {
			return "", m, errors.New("invalid backup entry type")
		}
		name := filepath.Clean(filepath.FromSlash(h.Name))
		if !filepath.IsLocal(name) || filepath.ToSlash(name) != h.Name || name == "." || strings.HasPrefix(name, "..") || secretFiles[name] {
			return "", m, fmt.Errorf("backup holds an unsafe path %q", h.Name)
		}
		switch name {
		case "controlplane.db":
			hasControlPlane = true
		case "manifest.json":
			if h.Size > 1<<20 {
				return "", m, errors.New("backup manifest is too large")
			}
		default:
			if name != "harness.db" && name != "harness.local.json" && !strings.HasPrefix(h.Name, "artifacts/") && !strings.HasPrefix(h.Name, "events/") {
				return "", m, fmt.Errorf("unexpected database file %q", name)
			}
		}
		var source io.Reader = tr
		encoded := h.Size
		delta := h.PAXRecords[deltaSize]
		digest := h.PAXRecords[baseArtifact]
		if delta != "" {
			size, err := strconv.ParseInt(delta, 10, 64)
			if err != nil || size <= encoded || size > maxRestoreBytes-total || encoded <= 0 || digest == "" || digest != base.digest || !deltaTarget(h.Name) {
				return "", m, errors.New("invalid block delta or missing matching full backup")
			}
			h.Size = size
			deltas++
			saved += size - encoded
		} else if digest != "" {
			if digest != base.digest || h.Size != 0 || !reusable(h.Name) {
				return "", m, errors.New("matching full backup required for incremental restore")
			}
			f, err := os.Open(base.file(h.Name))
			if err != nil {
				return "", m, err
			}
			st, err := f.Stat()
			if err != nil || !st.Mode().IsRegular() {
				f.Close()
				return "", m, errors.New("invalid base artifact")
			}
			source = f
			h.Size = st.Size()
			reused++
		}
		if err := func() error {
			if f, ok := source.(*os.File); ok {
				defer f.Close()
			}
			if h.Size > maxRestoreBytes-total {
				return errors.New("backup is implausibly large")
			}
			total += h.Size
			files++
			dst := filepath.Join(tmp, name)
			if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
				return err
			}
			out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			var writer io.Writer = out
			if name != "manifest.json" {
				fmt.Fprintf(hash, "%d/%s/%d/", len(h.Name), h.Name, h.Size)
				writer = io.MultiWriter(out, hash)
			}
			var copyErr error
			if delta != "" {
				copyErr = base.apply(name, writer, source, h.Size, encoded)
			} else {
				_, copyErr = io.CopyN(writer, source, h.Size)
			}
			if err := errors.Join(copyErr, out.Sync(), out.Close()); err != nil {
				return err
			}
			if !h.ModTime.IsZero() {
				return os.Chtimes(dst, h.ModTime, h.ModTime)
			}
			return nil
		}(); err != nil {
			return "", m, err
		}
	}
	// tar EOF can precede gzip's checksum trailer.
	if n, err := io.Copy(io.Discard, io.LimitReader(gz, 1)); err != nil || n != 0 {
		return "", m, errors.New("invalid backup checksum or trailing data")
	}
	mb, err := os.ReadFile(filepath.Join(tmp, "manifest.json"))
	if err != nil {
		return "", m, errors.New("not a harness backup: manifest.json is missing")
	}
	if err := json.Unmarshal(mb, &m); err != nil || (m.Format < 1 || m.Format > backupFormat) {
		return "", m, fmt.Errorf("unsupported backup format %d", m.Format)
	}
	if deltas != m.DeltaFiles || saved != m.SavedBytes || deltas > 0 && m.Format < 3 || reused != m.Reused ||
		reused+deltas > 0 && (m.Format < 2 || m.BaseDigest != base.digest) || reused+deltas == 0 && m.BaseDigest != "" {
		return "", m, errors.New("inconsistent base backup manifest")
	}
	if m.SchemaVersion > localstore.SchemaVersion {
		return "", m, fmt.Errorf("backup was made by a newer harness (schema v%d, this build reads v%d)", m.SchemaVersion, localstore.SchemaVersion)
	}
	if m.Files != files-1 || m.Bytes != total-int64(len(mb)) {
		return "", m, errors.New("backup contents do not match manifest file count or size")
	}
	if !fileExists(filepath.Join(tmp, "harness.db")) {
		return "", m, errors.New("backup has no database")
	}
	if m.HasControlPlane != hasControlPlane {
		return "", m, errors.New("controlplane.db does not match backup manifest")
	}
	version, embedded, err := validateSnapshots(tmp, hasControlPlane)
	if err != nil {
		return "", m, err
	}
	if version != m.SchemaVersion || embedded != m.EmbeddedControlPlane {
		return "", m, errors.New("database layout differs from backup manifest")
	}
	if m.Format >= 2 && m.Digest != hex.EncodeToString(hash.Sum(nil)) {
		return "", m, errors.New("backup digest mismatch")
	}
	if err := os.Remove(filepath.Join(tmp, "manifest.json")); err != nil {
		return "", m, err
	}

	if existing {
		previous = dataDir + ".before-restore-" + stamp
		// Credentials stay with the installation, not the backup.
		for n := range secretFiles {
			if n == ".lock" {
				continue
			}
			b, err := os.ReadFile(filepath.Join(dataDir, n))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return "", m, err
			}
			if err := os.WriteFile(filepath.Join(tmp, n), b, 0o600); err != nil {
				return "", m, err
			}
		}
		if err := os.Rename(dataDir, previous); err != nil {
			return "", m, err
		}
	}
	if err := os.Rename(tmp, dataDir); err != nil {
		if previous != "" {
			if rollbackErr := os.Rename(previous, dataDir); rollbackErr != nil {
				return previous, m, errors.Join(err, fmt.Errorf("restore previous installation from %s: %w", previous, rollbackErr))
			}
		}
		return "", m, err
	}
	committed = true
	return previous, m, nil
}

type PruneReport = artifact.PruneReport

func Prune(dataDir string, olderThan time.Duration, dryRun bool) (PruneReport, error) {
	r := PruneReport{DryRun: dryRun}
	if olderThan <= 0 {
		return r, errors.New("older-than must be positive")
	}
	release, exists, err := lockDirectory(dataDir, false)
	if err != nil {
		return r, err
	}
	defer release()
	if !exists {
		return r, os.ErrNotExist
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	control, custom := controlPath(dataDir)
	kernel := kernelPath(dataDir)
	for _, file := range []string{kernel, control} {
		st, err := os.Lstat(file)
		if file == control && !custom && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return r, err
		}
		if !st.Mode().IsRegular() {
			return r, errors.New("invalid local database file")
		}
		unlock, err := lockFile(file + ".lock")
		if err != nil {
			return r, err
		}
		defer unlock()
		if file == kernel {
			version, err := localstore.InspectSQLite(ctx, file)
			if err != nil {
				return r, err
			}
			if version > localstore.SchemaVersion {
				return r, localstore.ErrNewerSchema
			}
		} else if err = cpsql.ValidateSQLiteSnapshot(ctx, file); err != nil {
			return r, err
		}
		if !dryRun {
			db, err := sql.Open("sqlite", localdb.URI(file)+"?mode=rw&_pragma=busy_timeout(5000)")
			if err != nil {
				return r, err
			}
			if err = errors.Join(localstore.CheckpointSQLite(ctx, db), db.Close()); err != nil {
				return r, err
			}
		}
	}
	objects := artifact.FS{Root: filepath.Join(dataDir, "artifacts")}
	return objects.PruneReplay(ctx, time.Now().Add(-olderThan), dryRun, 0)
}

// DirUsage is the disk use of the data directory by area.
type DirUsage struct {
	Total  int64            `json:"total"`
	ByArea map[string]int64 `json:"by_area"`
}

// Usage sums file sizes under dataDir, grouped by its top-level entry.
func Usage(dataDir string) (DirUsage, error) {
	u := DirUsage{ByArea: map[string]int64{}}
	err := filepath.WalkDir(dataDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !d.Type().IsRegular() || d.Name() == ".lock" {
			return err
		}
		st, err := d.Info()
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dataDir, p)
		area := strings.SplitN(filepath.ToSlash(rel), "/", 2)[0]
		if strings.HasPrefix(area, "harness.db") || strings.HasPrefix(area, "controlplane.db") {
			area = "database"
		}
		u.ByArea[area] += st.Size()
		u.Total += st.Size()
		return nil
	})
	return u, err
}

// FormatBytes renders n in binary units.
func FormatBytes(n int64) string {
	const k = 1024
	if n < k {
		return fmt.Sprintf("%d B", n)
	}
	units := "KMGT"
	f, i := float64(n)/k, 0
	for f >= k && i < len(units)-1 {
		f /= k
		i++
	}
	return fmt.Sprintf("%.1f %ciB", f, units[i])
}

// areas returns the keys of m in descending value order (for reports).
func areas(m map[string]int64) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool { return m[ks[i]] > m[ks[j]] })
	return ks
}

func hasEmbeddedControl(ctx context.Context, db *sql.DB) (bool, error) {
	var n int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('agent_works','cp_schema_migrations')").Scan(&n); err != nil {
		return false, err
	}
	if n == 1 {
		return false, errors.New("incomplete embedded control plane")
	}
	return n == 2, nil
}
