package server

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/llmpool"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
)

const (
	PlannerHealthReady         = "ready"
	PlannerHealthPlanning      = "planning"
	PlannerHealthWaitingModel  = "waiting_model"
	PlannerHealthNeedsConfig   = "needs_configuration"
	PlannerHealthWaitingBudget = "waiting_budget"
	PlannerHealthWaitingInput  = "waiting_input"
)

// PlannerHealthSnapshot exposes the planner's live operational state independently
// from the task lifecycle, so transient model errors or credential exhaustion never
// masquerade as a user pause or terminate running workers.
type PlannerHealthSnapshot struct {
	State       string `json:"state"`
	Reason      string `json:"reason,omitempty"`
	RetryAtUnix int64  `json:"retry_at_unix,omitempty"`
	Failures    int    `json:"failures,omitempty"`
}

// plannerModelFailure classifies once so retry and configuration states cannot overlap.
type plannerModelFailure int

const (
	plannerFailureOther plannerModelFailure = iota
	plannerFailureRetry
	plannerFailureConfiguration
)

func classifyPlannerModelError(err error) plannerModelFailure {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, agent.ErrLocalRunBudgetExceeded) || errors.Is(err, agent.AbortRunHardTimeout) {
		return plannerFailureOther
	}
	if isQuotaExhaustedError(err) || isTaskLLMChainExhausted(err) || errors.Is(err, llmpool.ErrExhausted) {
		return plannerFailureConfiguration
	}
	var cooling *llmpool.CoolingError
	if errors.As(err, &cooling) || errors.Is(err, agent.ErrStreamIdleTimeout) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, agent.ErrRetryBudget) || errors.Is(err, harness.ErrEmptyResponse) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return plannerFailureRetry
	}
	var status *llm.HTTPStatusError
	if errors.As(err, &status) {
		switch status.Status {
		case 401, 402, 403, 404:
			return plannerFailureConfiguration
		case 408, 429, 500, 502, 503, 504, 529:
			return plannerFailureRetry
		default:
			return plannerFailureOther
		}
	}
	var network net.Error
	if errors.As(err, &network) {
		var operation *net.OpError
		if network.Timeout() || errors.As(err, &operation) {
			return plannerFailureRetry
		}
	}
	text := strings.ToLower(err.Error())
	for _, marker := range []string{
		"status 408", "status 429", "status 500", "status 502", "status 503", "status 504", "status 529",
		"overloaded_error", "overloaded", "server_error", "connection reset", "unexpected eof", "broken pipe",
		"http2:", "internal_error", "stream error", "protocol_error", "refused_stream", "goaway",
		"tls handshake timeout", "i/o timeout", "bad gateway", "service unavailable", "gateway timeout", "sse stream idle timeout",
	} {
		if strings.Contains(text, marker) {
			return plannerFailureRetry
		}
	}
	for _, marker := range []string{
		"status 401", "status 402", "status 403", "status 404", "model_not_found", "unsupported model", "model_not_supported",
		"no available channel", "无可用渠道", "当前分组", "distributor", "invalid proxy", "unsupported proxy scheme", "missing scheme",
		"api key", "invalid_api_key", "unauthorized", "authentication", "all selected profiles are quota exhausted", "no available fallback llm provider",
	} {
		if strings.Contains(text, marker) {
			return plannerFailureConfiguration
		}
	}
	return plannerFailureOther
}
func retryablePlannerModelError(err error) bool {
	return classifyPlannerModelError(err) == plannerFailureRetry
}
func needsConfigurationPlannerError(err error) bool {
	return classifyPlannerModelError(err) == plannerFailureConfiguration
}

func plannerModelBackoff(failures int) time.Duration {
	return min(time.Second*time.Duration(1<<min(max(failures, 1), 6)), time.Minute)
}
