package localstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go-sre-harness/internal/domain"
)

// The local store keeps its working set in memory and mirrors every object to
// SQLite. Commands must be atomic: a rejected command may not leave partial
// state behind, and a command that fails midway must not persist half of its
// writes. stateBuf buffers object writes and events for a command or Kernel
// mutation; state, event payloads and Run cursors share one transaction.

type putOp struct {
	kind   string
	id     string
	parent string
	seq    int64
	data   []byte
}

type pendingEvent struct {
	tenant    string
	runID     string
	stepID    string
	attemptID string
	typ       string
	actorType string
	actorID   string
	payload   json.RawMessage
	at        time.Time
}

type stateBuf struct {
	activeDelta int
	undo        []func()
	check       func(context.Context, *sql.Tx) error
	err         error
	puts        map[string]putOp
	dels        map[string]struct{}
	events      []pendingEvent
}

func objectKey(kind, id string) string { return kind + "\x00" + id }

func splitObjectKey(key string) (string, string) {
	if i := strings.IndexByte(key, 0); i >= 0 {
		return key[:i], key[i+1:]
	}
	return key, ""
}

func newStateBuf() *stateBuf {
	return &stateBuf{puts: map[string]putOp{}, dels: map[string]struct{}{}}
}

func (s *Store) execPut(op putOp) error {
	_, err := s.db.Exec(`INSERT INTO objects(kind,id,parent,seq,data) VALUES(?,?,?,?,?)
		ON CONFLICT(kind,id) DO UPDATE SET parent=excluded.parent, seq=excluded.seq, data=excluded.data`,
		op.kind, op.id, op.parent, op.seq, op.data)
	return err
}

// commitBufferLocked materializes events after mutations so stale Run copies
// cannot overwrite their cursor. The caller restores memory if SQL fails.
func (s *Store) commitBufferLocked(ctx context.Context, buf *stateBuf) error {
	if s.failed != nil {
		return s.failed
	}
	if s.buf != buf {
		return errors.New("localstore: state transaction buffer mismatch")
	}
	defer func() { s.buf = nil }()
	if buf.activeDelta > 0 && s.active+buf.activeDelta > s.activeLimit {
		return &domain.RejectedError{Reason: "active_run_limit"}
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, e := range buf.events {
		if err := s.bufferEventLocked(e); err != nil {
			return err
		}
	}
	if buf.err != nil {
		return buf.err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if buf.check != nil {
		if err := buf.check(ctx, tx); err != nil {
			return err
		}
	}
	for _, op := range buf.puts {
		query := `INSERT INTO objects(kind,id,parent,seq,data) VALUES(?,?,?,?,?)`
		if op.kind != "event" {
			query += ` ON CONFLICT(kind,id) DO UPDATE SET parent=excluded.parent, seq=excluded.seq, data=excluded.data`
		}
		if _, err := tx.ExecContext(ctx, query, op.kind, op.id, op.parent, op.seq, op.data); err != nil {
			return fmt.Errorf("persist %s: %w", op.kind, err)
		}
		if op.kind == "memory" {
			if err := indexMemory(ctx, tx, s.memories[op.id]); err != nil {
				return fmt.Errorf("index memory: %w", err)
			}
		}
	}
	for key := range buf.dels {
		kind, id := splitObjectKey(key)
		if _, err := tx.ExecContext(ctx, `DELETE FROM objects WHERE kind=? AND id=?`, kind, id); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.active += buf.activeDelta
	for _, op := range buf.puts {
		if op.kind == "run" || op.kind == "flow" {
			s.indexRun(op.id, true)
			s.retainTerminal(op.id)
		}
	}
	return nil
}

func writeValueLocked[T any](ctx context.Context, s *Store, mutate func() (T, error)) (T, error) {
	var result T
	err := s.withStateTxLocked(ctx, func() error { var err error; result, err = mutate(); return err })
	if err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}

func createLocked[T any](ctx context.Context, s *Store, mutate func() (T, bool, error)) (T, bool, error) {
	var result T
	var created bool
	err := s.withStateTxLocked(ctx, func() error { var err error; result, created, err = mutate(); return err })
	if err != nil {
		var zero T
		return zero, false, err
	}
	return result, created, nil
}

func rememberEntry[K comparable, V any](buf *stateBuf, items map[K]V, key K) {
	if buf == nil {
		return
	}
	old, ok := items[key]
	buf.undo = append(buf.undo, func() {
		if ok {
			items[key] = old
		} else {
			delete(items, key)
		}
	})
}
func storeEntry[K comparable, V any](buf *stateBuf, items map[K]V, key K, value V) {
	rememberEntry(buf, items, key)
	items[key] = value
}
func removeEntry[K comparable, V any](buf *stateBuf, items map[K]V, key K) {
	rememberEntry(buf, items, key)
	delete(items, key)
}

// The mutex hides tentative writes. Reverse order restores repeated writes
// to the same key without copying unrelated objects.
func (s *Store) withStateTxLocked(ctx context.Context, mutate func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.failed != nil {
		return s.failed
	}
	if s.buf != nil {
		return errors.New("localstore: nested mutation")
	}
	b := newStateBuf()
	s.buf = b
	defer func() {
		s.buf = nil
		for i := len(b.undo) - 1; i >= 0; i-- {
			b.undo[i]()
		}
	}()
	if err := mutate(); err != nil {
		return err
	}
	if err := s.commitBufferLocked(ctx, b); err != nil {
		return err
	}
	b.undo = nil
	return nil
}
