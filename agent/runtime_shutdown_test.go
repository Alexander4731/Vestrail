package agent

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/harness"
)

func TestRuntimeLockLossOutcomePreservesShutdown(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(fmt.Errorf("%w: %w: %w", AbortShutdown, db.ErrRuntimeLockLost, context.DeadlineExceeded))
	outcome := buildCanceledOutcome(ctx, "partial output", harness.ReasonAbortedStreaming)
	if outcome.AbortCode != kernel.TermShutdown || !errors.Is(outcome.AbortCause, db.ErrRuntimeLockLost) {
		t.Fatalf("runtime shutdown lost its recovery code: %+v", outcome)
	}
}
