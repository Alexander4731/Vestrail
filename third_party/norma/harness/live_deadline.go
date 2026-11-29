package harness

import (
	"context"
	"errors"
	"time"
)

type liveDeadlineContext struct{ context.Context }

func (ctx liveDeadlineContext) Err() error {
	if errors.Is(context.Cause(ctx.Context), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return ctx.Context.Err()
}

// WithLiveDeadline follows an absolute deadline that can be extended, shortened,
// or cleared while a model/tool call is in flight. It never cancels the parent.
func WithLiveDeadline(parent context.Context, deadline func() time.Time) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	go func() {
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			wait := 250 * time.Millisecond
			if at := deadline(); !at.IsZero() {
				remaining := time.Until(at)
				if remaining <= 0 {
					cancel(context.DeadlineExceeded)
					return
				}
				wait = min(wait, remaining)
			}
			timer.Reset(wait)
		}
	}()
	return liveDeadlineContext{ctx}, func() { cancel(context.Canceled) }
}

func (limits LiveLimits) explorationDeadline(start time.Time) time.Time {
	deadline := limits.Deadline
	if limits.MaxDuration > 0 {
		relative := start.Add(limits.MaxDuration)
		if deadline.IsZero() || relative.Before(deadline) {
			deadline = relative
		}
	}
	return deadline
}
