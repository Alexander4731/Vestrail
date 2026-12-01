package agent

import "context"

type workerHealthKey struct{}

func WithWorkerHealth(ctx context.Context, snapshot func() string) context.Context {
	return context.WithValue(ctx, workerHealthKey{}, snapshot)
}

func renderWorkerHealth(ctx context.Context) string {
	if snapshot, ok := ctx.Value(workerHealthKey{}).(func() string); ok {
		return snapshot()
	}
	return ""
}
