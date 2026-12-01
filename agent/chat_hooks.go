package agent

import (
	"context"

	"github.com/Autumn-27/norma/harness"
)

type chatHooksKey struct{}

// WithChatHooks installs per-run hooks without mutating a shared agent instance.
func WithChatHooks(ctx context.Context, wrap func(harness.HookRunner) harness.HookRunner) context.Context {
	return context.WithValue(ctx, chatHooksKey{}, wrap)
}

func chatHooks(ctx context.Context, inner harness.HookRunner) harness.HookRunner {
	if wrap, ok := ctx.Value(chatHooksKey{}).(func(harness.HookRunner) harness.HookRunner); ok {
		return wrap(inner)
	}
	return inner
}
