// Package admission bounds the wait for a durable, deduplicated intake request.
package admission

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

type Operation string

const (
	Roles Operation = "roles"
	Work  Operation = "work"
	Event Operation = "event"

	attemptTimeout = 8 * time.Second
	maxAttempts    = 64
)

var ErrUnavailable = errors.New("admission temporarily unavailable")

type Policy struct {
	timeout   time.Duration
	slots     chan struct{}
	transient func(error) bool
	observe   func(operation, result string)
}

func New(timeout time.Duration, limit int, transient func(error) bool, observe func(operation, result string)) *Policy {
	return &Policy{timeout: timeout, slots: make(chan struct{}, limit), transient: transient, observe: observe}
}

type budgetKey struct{}

// Begin shares one deadline across authentication and every envelope in a request.
func (p *Policy) Begin(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithValue(ctx, budgetKey{}, p), p.timeout)
}

func (p *Policy) record(op Operation, result string) {
	if p.observe != nil {
		p.observe(string(op), result)
	}
}

// Run is only for role reads and inserts that reconcile an uncertain commit
// using the same durable key. Never include event processing or external effects.
func Run(ctx context.Context, op Operation, attempt func(context.Context) error) error {
	p, _ := ctx.Value(budgetKey{}).(*Policy)
	if p == nil || op != Roles && op != Work && op != Event {
		return attempt(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case p.slots <- struct{}{}:
		defer func() { <-p.slots }()
	default:
		p.record(op, "overloaded")
		return ErrUnavailable
	}

	delay := 100 * time.Millisecond
	for n := 1; ; n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		c, cancel := context.WithTimeout(ctx, attemptTimeout)
		err := attempt(c)
		cancel()
		if err == nil {
			if n > 1 {
				p.record(op, "recovered")
			}
			return nil
		}
		if ctx.Err() != nil {
			p.record(op, "cancelled")
			return ctx.Err()
		}
		if !p.transient(err) {
			return err
		}
		if n >= maxAttempts {
			p.record(op, "exhausted")
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		p.record(op, "retry")
		timer := time.NewTimer(delay/2 + rand.N(delay/2))
		select {
		case <-ctx.Done():
			timer.Stop()
			p.record(op, "cancelled")
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(2*time.Second, delay*2)
	}
}
