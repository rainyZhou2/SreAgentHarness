package jetstreamcfg

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

var ErrConfig = errors.New("incompatible JetStream configuration")

func Validate(replicas int) error {
	if replicas < 0 || replicas > 5 {
		return fmt.Errorf("%w: replicas must be between 1 and 5 when configured", ErrConfig)
	}
	return nil
}

func Ensure(ctx context.Context, js jetstream.StreamManager, want jetstream.StreamConfig) error {
	if err := Validate(want.Replicas); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	current, err := js.Stream(ctx, want.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		current, err = js.CreateStream(ctx, want)
		if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			current, err = js.Stream(ctx, want.Name)
		}
	}
	if err != nil {
		return err
	}
	next := current.CachedInfo().Config
	changed, err := reconcile(&next, want)
	if err != nil || !changed {
		return err
	}
	_, err = js.UpdateStream(ctx, next)
	return err
}

func reconcile(current *jetstream.StreamConfig, want jetstream.StreamConfig) (bool, error) {
	if current.Storage != want.Storage || current.Retention != want.Retention || !slices.Equal(current.Subjects, want.Subjects) {
		return false, fmt.Errorf("%w: stream %s has different storage, retention or subjects", ErrConfig, want.Name)
	}
	if want.Replicas != 0 && current.Replicas != want.Replicas {
		return false, fmt.Errorf("%w: stream %s has %d replicas, expected %d; resize the stream before starting", ErrConfig, want.Name, current.Replicas, want.Replicas)
	}
	changed := current.Duplicates != want.Duplicates
	current.Duplicates = want.Duplicates
	if want.Retention == jetstream.LimitsPolicy {
		changed = changed || current.MaxAge != want.MaxAge || current.MaxBytes != want.MaxBytes || current.Discard != want.Discard
		current.MaxAge, current.MaxBytes, current.Discard = want.MaxAge, want.MaxBytes, want.Discard
	}
	return changed, nil
}
