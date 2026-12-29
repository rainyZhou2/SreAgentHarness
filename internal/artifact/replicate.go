package artifact

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

var snapshotKey = regexp.MustCompile(`^s3://([A-Za-z0-9_:-]{1,128})/([A-Za-z0-9_:-]{1,128})/([0-9a-f]{64})$`)

// CopySnapshot returns the verified prefix length. A retry can safely start at zero.
func CopySnapshot(ctx context.Context, source, destination Store, tenant string, refs []string) (int, error) {
	if len(refs) == 0 || len(refs) > 10000 {
		return 0, errors.New("expected 1 to 10000 artifact references")
	}
	seen := make(map[string]bool, len(refs))
	for i, ref := range refs {
		match := snapshotKey.FindStringSubmatch(ref)
		if match == nil || match[1] != tenant || seen[ref] {
			return 0, fmt.Errorf("invalid or repeated artifact reference at index %d", i)
		}
		seen[ref] = true
	}
	for i, ref := range refs {
		if err := ctx.Err(); err != nil {
			return i, err
		}
		if err := copyObject(ctx, source, destination, tenant, ref); err != nil {
			return i, fmt.Errorf("artifact at index %d: %w", i, err)
		}
	}
	return len(refs), nil
}

func copyObject(ctx context.Context, source, destination Store, tenant, ref string) error {
	key := strings.Split(strings.TrimPrefix(ref, "s3://"), "/")
	digest := "sha256:" + key[2]
	data, err := source.Get(ctx, tenant, ref)
	if err != nil {
		return fmt.Errorf("read source: %w", err)
	}
	if Hash(data) != digest {
		return ErrCorrupt
	}
	target, h, err := destination.Put(ctx, tenant, key[1], data)
	if err != nil {
		return fmt.Errorf("write destination: %w", err)
	}
	if target != ref || h != digest {
		return ErrCorrupt
	}
	restored, err := destination.Get(ctx, tenant, ref)
	if err != nil {
		return fmt.Errorf("verify destination: %w", err)
	}
	if Hash(restored) != digest {
		return ErrCorrupt
	}
	return nil
}
