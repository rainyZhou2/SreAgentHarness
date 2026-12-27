package localstore

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/reasoning"
)

func TestDeleteOldReasoningScores(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "h.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"old", "new"} {
		if err := s.PutReasoningScore(ctx, reasoning.RunScore{TenantID: "t", RunID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.Exec(`UPDATE objects SET data=json_set(data,'$.score.scored_at',?) WHERE kind='reasoningscore' AND id=?`, time.Now().UTC().Add(-100*24*time.Hour).Format(time.RFC3339Nano), scoreKey("t", "old")); err != nil {
		t.Fatal(err)
	}
	n, err := s.DeleteOldReasoningScores(ctx, time.Now().Add(-90*24*time.Hour), 100)
	if err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	_ = s.Close()
	s, _ = Open(path)
	defer s.Close()
	if _, err := s.ReasoningScore(ctx, "t", "old"); err != domain.ErrNotFound {
		t.Fatal("deletion must persist")
	}
	if _, err := s.ReasoningScore(ctx, "t", "new"); err != nil {
		t.Fatal(err)
	}
}
