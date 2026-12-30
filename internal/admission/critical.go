package admission

import "context"

type criticalWorkKey struct{}

func WithCriticalWork(ctx context.Context) context.Context {
	return context.WithValue(ctx, criticalWorkKey{}, true)
}

func IsCriticalWork(ctx context.Context) bool {
	return ctx.Value(criticalWorkKey{}) == true
}
