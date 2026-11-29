package server

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Autumn-27/norma/llm"
)

func TestPlannerErrorClassesAreDisjoint(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want plannerModelFailure
	}{
		{agent.ErrStreamIdleTimeout, plannerFailureRetry},
		{fmt.Errorf("wrapper: %w", agent.ErrStreamIdleTimeout), plannerFailureRetry},
		{fmt.Errorf("llm: SSE stream idle timeout (1m0s without chunk)"), plannerFailureRetry},
		{io.ErrUnexpectedEOF, plannerFailureRetry},
		{&llm.HTTPStatusError{Status: 429}, plannerFailureRetry},
		{&llm.HTTPStatusError{Status: 401}, plannerFailureConfiguration},
		{fmt.Errorf("llm: local transcript permission denied"), plannerFailureOther},
		{context.Canceled, plannerFailureOther},
		{agent.ErrLocalRunBudgetExceeded, plannerFailureOther},
	} {
		if got := classifyPlannerModelError(tc.err); got != tc.want {
			t.Errorf("%v: got %v want %v", tc.err, got, tc.want)
		}
		if retryablePlannerModelError(tc.err) && needsConfigurationPlannerError(tc.err) {
			t.Fatal("overlapping error classes")
		}
	}
}
