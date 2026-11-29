package llmrec

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Autumn-27/norma/llm"
)

type attemptAdmissionKey struct{}
type attemptAdmitter struct {
	fn func(context.Context, db.LLMUsage, int64) error
}

var globalAttemptAdmitter atomic.Value

// SetAttemptAdmitter installs the host's durable admission policy. The recorder
// supplies attribution; the transport invokes it immediately before each send.
func SetAttemptAdmitter(fn func(context.Context, db.LLMUsage, int64) error) {
	globalAttemptAdmitter.Store(attemptAdmitter{fn: fn})
}

func BeginHTTPAttempt(ctx context.Context, body []byte) error {
	if begin, ok := ctx.Value(attemptAdmissionKey{}).(func([]byte) error); ok {
		return begin(body)
	}
	return nil
}

// EstimateWireReserve deliberately assumes no cache hit. Bytes bound ordinary
// text tokenization conservatively; output is reserved at the actual wire cap.
// This is budget headroom, never fabricated provider usage or billed tokens.
func EstimateWireReserve(body []byte) int64 {
	var wire struct {
		MaxTokens           int64 `json:"max_tokens"`
		MaxCompletionTokens int64 `json:"max_completion_tokens"`
		MaxOutputTokens     int64 `json:"max_output_tokens"`
	}
	_ = json.Unmarshal(body, &wire)
	output := max(wire.MaxTokens, wire.MaxCompletionTokens, wire.MaxOutputTokens)
	if output <= 0 {
		output = 16384
	}
	return int64(len(body)) + 256 + output
}

// An attempt meter is confined to one provider invocation. HTTP redirects and
// SDK retries get separate IDs, while usage callbacks settle the current ID.
type attemptMeter struct {
	row      db.LLMUsage
	active   bool
	denied   bool
	observed int
	usage    llm.Usage
	record   func(llm.Usage, error, int)
}

func (r *Recorder) newAttemptMeter(taskID, worker, callID, session string, attr attribution, start time.Time) *attemptMeter {
	return &attemptMeter{
		row: db.LLMUsage{TaskID: taskID, Worker: worker, CallID: callID, Model: r.model,
			ProfileName: r.prof, ExplorationID: attr.ExplorationID, IntentID: attr.IntentID,
			Purpose: attr.Purpose, SessionID: session},
		record: func(usage llm.Usage, err error, attempt int) {
			status := "ok"
			if err != nil {
				status = "error"
			}
			r.recordUsage(taskID, attr.ExplorationID, worker, usage, int(time.Since(start).Milliseconds()),
				status, callID, attempt, attr, session, usageIsKnown(usage, err))
		},
	}
}

func (meter *attemptMeter) attach(ctx context.Context) context.Context {
	ctx = context.WithValue(ctx, attemptAdmissionKey{}, func(body []byte) error {
		if meter.active {
			meter.settle(llm.Usage{}, errors.New("HTTP attempt ended without usage"))
		}
		meter.row.AttemptID++
		meter.denied = false
		if policy, ok := globalAttemptAdmitter.Load().(attemptAdmitter); ok && policy.fn != nil {
			if err := policy.fn(ctx, meter.row, EstimateWireReserve(body)); err != nil {
				meter.denied = true
				return err
			}
		}
		meter.active = true
		return nil
	})
	return llm.WithAttemptObserver(ctx, meter.settle)
}

func (meter *attemptMeter) settle(usage llm.Usage, err error) {
	if meter.denied || llm.IsLocalRequestError(err) {
		return // a local denial did not send an HTTP request
	}
	if !meter.active {
		meter.row.AttemptID++ // providers without the HTTP transport still meter usage
	}
	meter.record(usage, err, meter.row.AttemptID)
	meter.usage.Add(usage)
	meter.observed++
	meter.active = false
}

func usageIsKnown(usage llm.Usage, err error) bool {
	if usage.InputTokens > 0 || usage.OutputTokens > 0 || usage.CacheReadTokens > 0 || usage.CacheWriteTokens > 0 {
		return err == nil
	}
	var status *llm.HTTPStatusError
	return errors.As(err, &status) && status.Status >= 400 && status.Status != 408
}
