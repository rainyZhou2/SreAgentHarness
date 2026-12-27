package localstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"go-sre-harness/internal/domain"
	contracts "go-sre-harness/internal/store"
)

func canonicalProfile(raw json.RawMessage) json.RawMessage {
	var value any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil {
		return nil
	}
	b, _ := json.Marshal(value)
	return b
}

func (s *Store) RegisterProfile(ctx context.Context, tenantID, profileID string, version int64, spec json.RawMessage) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (bool, error) {
		key := profileKey(tenantID, profileID, version)

		if !json.Valid(spec) {
			return false, fmt.Errorf("invalid profile JSON")
		}
		if p, exists := s.profiles[key]; exists {
			normalized := canonicalProfile(spec)
			if !bytes.Equal(canonicalProfile(p.Spec), normalized) {
				return false, domain.ErrVersionConflict
			}
			return false, nil
		}
		var parsed struct {
			Strategy string `json:"strategy"`
		}
		_ = json.Unmarshal(spec, &parsed)
		p := profileRec{TenantID: tenantID, ID: profileID, Version: version, Status: "ACTIVE",
			Strategy: parsed.Strategy, Spec: append(json.RawMessage(nil), spec...), CreatedAt: now()}
		storeEntry(s.buf, s.profiles, key, p)
		s.put("profile", key, tenantID, version, p)
		return true, nil
	})
}

func (s *Store) ProfileSpec(ctx context.Context, tenantID, profileID string, version int64) (json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.profileSpec(tenantID, profileID, version)
}

func (s *Store) ListProfiles(ctx context.Context, tenantID string) ([]domain.ProfileInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.ProfileInfo
	for _, p := range s.sortedProfiles(tenantID) {
		out = append(out, domain.ProfileInfo{ID: p.ID, Version: p.Version, Status: p.Status,
			Strategy: p.Strategy, Default: p.Default})
	}
	return out, nil
}

func (s *Store) CreateProfileVersion(ctx context.Context, tenantID, profileID string, spec json.RawMessage, status string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (int64, error) {
		var version int64
		for key, p := range s.profiles {
			if p.TenantID == tenantID && p.ID == profileID && p.Version > version {
				version = p.Version
				_ = key
			}
		}
		version++
		var parsed struct {
			Strategy string `json:"strategy"`
		}
		_ = json.Unmarshal(spec, &parsed)
		p := profileRec{TenantID: tenantID, ID: profileID, Version: version, Status: status,
			Strategy: parsed.Strategy, Spec: append(json.RawMessage(nil), spec...), CreatedAt: now()}
		key := profileKey(tenantID, profileID, version)
		storeEntry(s.buf, s.profiles, key, p)
		s.put("profile", key, tenantID, version, p)
		return version, nil
	})
}

func (s *Store) SetProfileStatus(ctx context.Context, tenantID, profileID string, version int64, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		key := profileKey(tenantID, profileID, version)
		p, ok := s.profiles[key]
		if !ok {
			return domain.ErrNotFound
		}
		p.Status = status
		storeEntry(s.buf, s.profiles, key, p)
		s.put("profile", key, tenantID, version, p)
		return nil
	})
}

func (s *Store) SetActiveVersion(ctx context.Context, tenantID, profileID string, version int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		found := false
		for key, p := range s.profiles {
			if p.TenantID == tenantID && p.ID == profileID {
				p.Default = p.Version == version
				if p.Default {
					found = true
				}
				storeEntry(s.buf, s.profiles, key, p)
				s.put("profile", key, tenantID, p.Version, p)
			}
		}
		if !found {
			return fmt.Errorf("%w: profile version", domain.ErrNotFound)
		}
		return nil
	})
}

func (s *Store) ActiveVersion(ctx context.Context, tenantID, profileID string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best int64
	for _, p := range s.profiles {
		if p.TenantID == tenantID && p.ID == profileID && p.Default && p.Version > best {
			best = p.Version
		}
	}
	if best == 0 {
		return 0, domain.ErrNotFound
	}
	return best, nil
}

func (s *Store) ListProfileVersions(ctx context.Context, tenantID, profileID string) ([]contracts.ProfileVersion, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []contracts.ProfileVersion
	for _, p := range s.profiles {
		if p.TenantID != tenantID || p.ID != profileID {
			continue
		}
		out = append(out, contracts.ProfileVersion{ProfileID: p.ID, Version: p.Version, Status: p.Status,
			SpecHash: hashBytes(p.Spec), Spec: p.Spec, CreatedAt: p.CreatedAt})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}
