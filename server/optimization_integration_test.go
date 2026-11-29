package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/llmrec"
	"github.com/Autumn-27/norma/llm"
)

func TestPhysicalHTTPAttemptsUseDurableBudget(t *testing.T) {
	dsn, _, err := db.DSN()
	if err != nil {
		t.Skip("isolated postgres required")
	}
	pg, err := db.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	row, err := pg.CreateTask("wire-budget", "local fixture", nil, 0, 300)
	if err != nil {
		t.Fatal(err)
	}
	taskID := strconv.FormatInt(row.ID, 10)
	defer pg.Exec(`DELETE FROM llm_usage WHERE task_id=$1`, taskID)
	var sends atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sends.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\n")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()
	cfg := agent.Config{Format: llm.FormatOpenAI, BaseURL: srv.URL, APIKey: "fixture", Model: "fixture"}
	cfg.Retry.ConnectAttempts = 1
	cfg.Retry.ConnectInterval = time.Millisecond
	provider, err := cfg.NewProvider()
	if err != nil {
		t.Fatal(err)
	}
	llmrec.SetAttemptAdmitter(func(ctx context.Context, usage db.LLMUsage, reserve int64) error {
		return pg.ReserveLLMAttempt(ctx, usage, reserve, 10000)
	})
	defer llmrec.SetAttemptAdmitter(nil)
	recorder := llmrec.Wrap(provider, pg, "fixture", "fixture", "", "", func() bool { return false })
	ctx := llmrec.WithTaskID(t.Context(), taskID)
	request := llm.CompletionRequest{MaxTokens: 64, Messages: []llm.Message{{Role: "user", Content: []llm.ContentBlock{{Type: "text", Text: "fixture"}}}}}
	for _, err := range recorder.Stream(ctx, request) {
		if err != nil {
			t.Fatal(err)
		}
	}
	var attempts, distinctCalls int
	if err := pg.QueryRow(`SELECT count(*),count(DISTINCT call_id) FROM llm_usage WHERE task_id=$1`, taskID).Scan(&attempts, &distinctCalls); err != nil {
		t.Fatal(err)
	}
	used, reserved, estimated, err := pg.TaskTokenBudgetUsage(taskID)
	if err != nil || attempts != 2 || distinctCalls != 1 || sends.Load() != 2 || used != 12 || reserved != 0 || estimated != 0 {
		t.Fatalf("wire accounting: attempts=%d calls=%d sends=%d used=%d reserved=%d estimated=%d err=%v", attempts, distinctCalls, sends.Load(), used, reserved, estimated, err)
	}
	var admissions atomic.Int32
	llmrec.SetAttemptAdmitter(func(context.Context, db.LLMUsage, int64) error { admissions.Add(1); return db.ErrTokenBudgetExceeded })
	var denied error
	for _, err := range recorder.Stream(ctx, request) {
		if err != nil {
			denied = err
		}
	}
	if !errors.Is(denied, db.ErrTokenBudgetExceeded) || admissions.Load() != 1 || sends.Load() != 2 {
		t.Fatalf("denial retried or sent: %v admissions=%d sends=%d", denied, admissions.Load(), sends.Load())
	}
}

func TestPlannerTriggerRestartAndConcurrentAcknowledgement(t *testing.T) {
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Skipf("isolated postgres required: %v", err)
	}
	defer m.Close()
	exp, err := m.pg.CreateExploration("cursor", "fixture")
	if err != nil {
		t.Fatal(err)
	}
	defer m.pg.Exec(`DELETE FROM explorations WHERE id=$1`, exp)
	first := &Task{Store: m.pg.Exploration(exp), notify: make(chan struct{}, 1)}
	for i := 0; i < 130; i++ {
		first.appendTrigger(agent.TriggerEvent{Kind: "hint", Detail: fmt.Sprint(i)})
	}
	restarted := &Task{Store: m.pg.Exploration(exp), notify: make(chan struct{}, 1)}
	events, cursor, err := restarted.readTriggerSnapshot()
	if err != nil || len(events) != 128 {
		t.Fatalf("restart snapshot: %d %v", len(events), err)
	}
	newEvent, _ := json.Marshal(agent.TriggerEvent{Kind: "goal_deleted", Detail: "during plan"})
	if err := first.Store.AppendPlannerTrigger(newEvent); err != nil {
		t.Fatal(err)
	}
	restarted.ackTriggers(cursor)
	remaining, _, err := first.readTriggerSnapshot()
	if err != nil || len(remaining) != 3 || remaining[2].Detail != "during plan" {
		t.Fatalf("ack discarded later events: %+v %v", remaining, err)
	}
	select {
	case <-restarted.notify:
	default:
		t.Fatal("remaining batch not notified")
	}
}
