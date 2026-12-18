package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/selfupdate"
)

func TestShutdownContextPreservesNamedCause(t *testing.T) {
	signalCtx, signalCancel := context.WithCancel(context.Background())
	ctx, shutdown := shutdownContext(signalCtx)
	defer shutdown(nil)
	signalCancel()
	<-ctx.Done()
	if code, _, _, ok := agent.AbortReason(ctx); !ok || code != "shutdown" {
		t.Fatalf("code=%q ok=%v, want shutdown", code, ok)
	}
}

func TestShutdownFailureExitCode(t *testing.T) {
	for _, tc := range []struct {
		code int
		err  error
		want int
	}{
		{0, nil, 0},
		{0, context.DeadlineExceeded, 1},
		{1, context.DeadlineExceeded, 1},
		{selfupdate.ExitRestart, context.DeadlineExceeded, selfupdate.ExitRestart},
	} {
		if got := shutdownFailureExitCode(tc.code, tc.err); got != tc.want {
			t.Fatalf("code=%d error=%v: exit=%d, want %d", tc.code, tc.err, got, tc.want)
		}
	}
}

func TestShutdownExitCode(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		want  int
	}{
		{"signal", agent.AbortShutdown, 0},
		{"runtime lock lost", fmt.Errorf("%w: %w: %w", agent.AbortShutdown, db.ErrRuntimeLockLost, context.DeadlineExceeded), 1},
		{"internal failure", errors.New("runtime failure"), 1},
		{"unnamed cancellation", context.Canceled, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			cancel(tc.cause)
			if got := shutdownExitCode(ctx); got != tc.want {
				t.Fatalf("exit=%d, want %d", got, tc.want)
			}
		})
	}
}

func TestRuntimeShutdownPreservesRecoveryCause(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(runtimeShutdownCause(fmt.Errorf("%w: %w", db.ErrRuntimeLockLost, context.DeadlineExceeded)))
	if code, _, _, ok := agent.AbortReason(ctx); !ok || code != "shutdown" {
		t.Fatalf("recovery cause=%q ok=%v", code, ok)
	}
	if !errors.Is(context.Cause(ctx), db.ErrRuntimeLockLost) || shutdownExitCode(ctx) != 1 {
		t.Fatalf("runtime failure lost its error or exit code: %v", context.Cause(ctx))
	}
}
