package localapp

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/retention"
)

type cleanupResult struct {
	archive                  localstore.ArchiveReport
	claims, memories, scores int64
	replay                   artifact.PruneReport
}

func maintainStorage(ctx context.Context, store *localstore.Store, objects *artifact.FS, cfg LocalFile, log *slog.Logger) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		batch, cancel := context.WithTimeout(ctx, 15*time.Second)
		result, err := cleanupStorage(batch, store, objects, cfg, time.Now())
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Warn("local storage cleanup", "err", err)
		}
		if result.archive.Events > 0 || result.claims+result.memories+result.scores > 0 || result.replay.Files > 0 {
			log.Info("local storage cleanup", "archived_events", result.archive.Events, "archive_bytes", result.archive.StoredBytes, "trigger_claims", result.claims, "stale_memories", result.memories, "reasoning_scores", result.scores, "replay_files", result.replay.Files, "replay_bytes", result.replay.Bytes)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func cleanupStorage(ctx context.Context, store *localstore.Store, objects *artifact.FS, cfg LocalFile, at time.Time) (cleanupResult, error) {
	const batch = 500
	var r cleanupResult
	age := retention.DefaultReasoningRetention
	if cfg.ReasoningRetentionDays > 0 {
		age = time.Duration(cfg.ReasoningRetentionDays) * 24 * time.Hour
	}
	var claimsErr, memoryErr, scoreErr, replayErr error
	r.claims, claimsErr = store.PurgeTriggerClaims(ctx, at, batch)
	r.memories, memoryErr = store.ExpireMemories(ctx, at, batch)
	r.scores, scoreErr = store.DeleteOldReasoningScores(ctx, at.Add(-age), batch)
	if cfg.ReplayRetentionDays > 0 && errors.Join(claimsErr, memoryErr, scoreErr) == nil {
		cutoff := at.Add(-time.Duration(cfg.ReplayRetentionDays) * 24 * time.Hour)
		r.replay, replayErr = objects.PruneReplay(ctx, cutoff, false, batch)
	}
	if err := errors.Join(claimsErr, memoryErr, scoreErr, replayErr); err != nil {
		return r, err
	}
	if cfg.EventArchiveDays > 0 {
		cutoff := at.Add(-time.Duration(cfg.EventArchiveDays) * 24 * time.Hour)
		var err error
		r.archive, err = localstore.ArchiveEvents(ctx, store.SQLite(), cutoff, batch, false)
		return r, err
	}
	return r, nil
}
