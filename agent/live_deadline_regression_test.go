package agent

import (
	"context"
	"github.com/Alexander4731/Vestrail/kernel"
	"testing"
	"time"
)

func TestRegressionAbsoluteTaskDeadlineDoesNotMoveEarlier(t *testing.T) {
	deadline := time.Now().Add(time.Minute).Unix()
	observed := make(chan time.Time, 8)
	ctx := WithRunBudgetObserver(context.Background(), func(at time.Time) { observed <- at })
	zero := 0
	_, cancel := runDynamicBudgetDeadline(ctx, func() kernel.BudgetPlan {
		return resolveBudgetPlanWithPolicy(0, TaskClock{DeadlineUnix: deadline}, kernel.BudgetPolicy{HardBufferSeconds: &zero})
	})
	defer cancel()
	first := <-observed
	timeout := time.After(3 * time.Second)
	for {
		select {
		case at := <-observed:
			if first.Sub(at) > time.Second {
				t.Fatalf("unchanged absolute task deadline moved earlier by %s", first.Sub(at))
			}
		case <-timeout:
			return
		}
	}
}
