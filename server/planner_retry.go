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

// Only known model/transport failures may wait indefinitely. Configuration,
// transcript and graph errors need an explicit action instead of a fast retry loop.
func retryablePlannerModelError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) ||
		errors.Is(err, agent.ErrLocalRunBudgetExceeded) ||
		errors.Is(err, agent.AbortRunHardTimeout) ||
		isQuotaExhaustedError(err) {
		return false
	}
	var cooling *llmpool.CoolingError
	if errors.As(err, &cooling) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, agent.ErrRetryBudget) || errors.Is(err, harness.ErrEmptyResponse) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var status *llm.HTTPStatusError
	if errors.As(err, &status) {
		return status.Status == 408 || status.Status == 429 || status.Status == 500 || status.Status == 502 || status.Status == 503 || status.Status == 504 || status.Status == 529
	}
	var network net.Error
	if errors.As(err, &network) {
		var operation *net.OpError
		return network.Timeout() || errors.As(err, &operation)
	}
	text := strings.ToLower(err.Error())
	// Providers and gateways can also deliver HTTP/2 resets or overload errors mid-stream.
	for _, marker := range []string{
		"status 408", "status 429", "status 500", "status 502", "status 503", "status 504", "status 529",
		"overloaded_error", "overloaded", "server_error", "connection reset", "unexpected eof", "broken pipe",
		"http2:", "internal_error", "stream error", "protocol_error", "refused_stream", "goaway",
		"tls handshake timeout", "i/o timeout", "bad gateway", "service unavailable", "gateway timeout",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// needsConfigurationPlannerError identifies LLM configuration, authentication,
// model-availability, or quota/chain exhaustion errors. Instead of calling
// pauseForInput (which cancels running workers and sets paused=true), the planner
// enters needs_configuration so active workers keep landing results and the planner
// wakes immediately once an operator updates/restores an LLM profile or task chain.
func needsConfigurationPlannerError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if isQuotaExhaustedError(err) || isTaskLLMChainExhausted(err) || errors.Is(err, llmpool.ErrExhausted) {
		return true
	}
	var status *llm.HTTPStatusError
	if errors.As(err, &status) {
		switch status.Status {
		case 401, 402, 403, 404:
			return true
		}
	}
	text := strings.ToLower(err.Error())
	for _, marker := range []string{
		"status 401", "status 402", "status 403", "status 404",
		"model_not_found", "does not exist", "unsupported model", "model_not_supported",
		"no available channel", "无可用渠道", "当前分组", "distributor",
		"invalid proxy", "llm:", "api key", "invalid_api_key", "unauthorized", "authentication",
		"all selected profiles are quota exhausted", "no available fallback llm provider",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func plannerModelBackoff(failures int) time.Duration {
	return min(time.Second*time.Duration(1<<min(max(failures, 1), 6)), time.Minute)
}
