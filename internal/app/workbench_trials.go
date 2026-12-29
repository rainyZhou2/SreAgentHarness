package app

import (
	"context"
	"encoding/hex"
	"errors"

	"go-sre-harness/internal/workbench"
)

type trialOptions struct{ path, key, signature, dataset string }

func (o trialOptions) run(ctx context.Context, cmd, path, probes string, emit func(any) error) (bool, error) {
	if o.path == "" {
		return false, errors.New("private ledger path required")
	}
	if cmd == "seal" {
		if o.signature != "" || probes != "" {
			return false, errors.New("seal cannot import probe results")
		}
		key, err := hex.DecodeString(o.key)
		if err != nil {
			return false, err
		}
		seal, err := workbench.SealDatasetTrials(ctx, o.path, path, o.dataset, key)
		if err != nil {
			return false, err
		}
		return true, emit(map[string]string{"manifest_digest": seal})
	}
	if o.key != "" || o.dataset != "" {
		return false, errors.New("the judge key and dataset are fixed at seal time")
	}
	signature, err := hex.DecodeString(o.signature)
	if err != nil {
		return false, err
	}
	a, err := workbench.JudgeSealed(ctx, o.path, path, probes, signature)
	if err != nil {
		return false, err
	}
	return a.Report.Verdict == "PASS", emit(a)
}
