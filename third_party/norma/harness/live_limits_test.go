package harness

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Autumn-27/norma/llm"
	"github.com/Autumn-27/norma/permission"
	"github.com/Autumn-27/norma/tool"
)

func TestLiveDeadlineExtendsClearsAndShortensInFlight(t *testing.T) {
	var deadline atomic.Int64
	deadline.Store(time.Now().Add(400 * time.Millisecond).UnixNano())
	ctx, cancel := WithLiveDeadline(t.Context(), func() time.Time {
		if value := deadline.Load(); value > 0 {
			return time.Unix(0, value)
		}
		return time.Time{}
	})
	defer cancel()
	deadline.Store(time.Now().Add(2 * time.Second).UnixNano())
	select {
	case <-ctx.Done():
		t.Fatal("old deadline cancelled extended call")
	case <-time.After(500 * time.Millisecond):
	}
	deadline.Store(0)
	select {
	case <-ctx.Done():
		t.Fatal("cleared deadline cancelled call")
	case <-time.After(1700 * time.Millisecond):
	}
	deadline.Store(time.Now().Add(50 * time.Millisecond).UnixNano())
	select {
	case <-ctx.Done():
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatal(ctx.Err())
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("shortened deadline did not cancel in-flight call")
	}
}

func TestLiveLimitsHotReloadTurnsAndFreshTokens(t *testing.T) {
	var liveTurns atomic.Int32
	var liveFreshTokens atomic.Int64
	liveTurns.Store(2)
	liveFreshTokens.Store(0)

	reg := tool.NewRegistry()
	reg.Add(tool.Build(tool.Spec{
		Name:   "probe",
		Schema: map[string]any{"type": "object"},
		Run: func(_ context.Context, _ json.RawMessage, _ *tool.ToolContext) (tool.Result, error) {
			return tool.Text("ok"), nil
		},
	}))
	calls := 0
	deps := QueryDeps{CallModelSync: func(_ context.Context, _ llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
		calls++
		// Mid-run at turn 2: raise MaxTurns from 2 -> 10, then cap fresh tokens at 750!
		// Turn 1: fresh = (1000-900)+150 = 250; Turn 2: fresh = 500 (<750, continues via raised turns!);
		// Turn 3: fresh = 750 >= 750 -> stops with ReasonTokenBudget!
		if calls == 2 {
			liveTurns.Store(10)
			liveFreshTokens.Store(750)
		}
		return llm.Message{
			Role: llm.RoleAssistant,
			Content: []llm.ContentBlock{{
				Type:  llm.BlockToolUse,
				ID:    "tu_1",
				Name:  "probe",
				Input: json.RawMessage(`{}`),
			}},
		}, "tool_use", llm.Usage{InputTokens: 1000, CacheReadTokens: 900, OutputTokens: 150}, nil
	}}

	var term *Terminal
	for ev, err := range Query(context.Background(), QueryInput{
		Messages:       []llm.Message{llm.UserText("go")},
		Tools:          reg,
		PermissionMode: permission.ModeBypass,
		NonStreaming:   true,
		MaxTurns:       2,
		LiveLimitsFunc: func() LiveLimits {
			return LiveLimits{
				MaxTurns:       int(liveTurns.Load()),
				MaxDuration:    30 * time.Second,
				MaxFreshTokens: liveFreshTokens.Load(),
			}
		},
	}, deps) {
		if err != nil {
			t.Fatalf("unexpected query error: %v", err)
		}
		if ev.Kind == KindResult {
			term = ev.Terminal
		}
	}
	if term == nil {
		t.Fatal("missing terminal event")
	}
	if term.Reason != ReasonTokenBudget {
		t.Fatalf("expected ReasonTokenBudget after hot-reloading turns 2->10 and fresh token cap=750, got %q (turns=%d)", term.Reason, term.Turns)
	}
	if calls != 3 || term.Turns != 3 {
		t.Fatalf("expected 3 turns (turn 2 survived MaxTurns=2 via hot-reload, turn 3 hit 750 fresh tokens with 2700 cached excluded), got calls=%d turns=%d", calls, term.Turns)
	}
}
