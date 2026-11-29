package intercept

import (
	"context"
	"time"

	"github.com/Autumn-27/norma/harness"
)

type approvalDeadlineKey struct{}

func WithApprovalDeadline(ctx context.Context, deadline time.Time) context.Context {
	return context.WithValue(ctx, approvalDeadlineKey{}, deadline)
}

func WithLiveApprovalDeadline(ctx context.Context, deadline func() time.Time) context.Context {
	return context.WithValue(ctx, approvalDeadlineKey{}, deadline)
}

func approvalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if resolve, ok := ctx.Value(approvalDeadlineKey{}).(func() time.Time); ok {
		return harness.WithLiveDeadline(ctx, resolve)
	}
	if deadline, ok := ctx.Value(approvalDeadlineKey{}).(time.Time); ok {
		return context.WithDeadline(ctx, deadline)
	}
	return ctx, func() {}
}
