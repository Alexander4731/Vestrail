package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Autumn-27/norma/llm"
	actool "github.com/Autumn-27/norma/tool"
)

func TestOperatorRequestWorkerPauseAndHTTPResume(t *testing.T) {
	for _, scenario := range []string{"ask_operator", "network_unreachable", "auth_required"} {
		t.Run(scenario, func(t *testing.T) {
			originalAugment, originalResolve := agent.ToolAugment, agent.ToolResolve
			agent.ToolAugment = nil
			t.Cleanup(func() { agent.ToolAugment, agent.ToolResolve = originalAugment, originalResolve })
			agent.ToolResolve = func(_ context.Context, _ string, tools []actool.CoreTool) []actool.CoreTool {
				for i, tool := range tools {
					if tool.Name() == "Bash" {
						tools[i] = actool.Build(actool.Spec{Name: "Bash", Schema: map[string]any{"type": "object"}, Run: func(context.Context, json.RawMessage, *actool.ToolContext) (actool.Result, error) {
							if scenario == "network_unreachable" {
								return actool.Errorf("connection refused"), nil
							}
							return actool.Text("HTTP/1.1 401 Unauthorized\n"), nil
						}})
					}
				}
				return tools
			}
			m, err := NewManager(t.TempDir(), "")
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			task, err := m.CreateTask(t.Name(), "local fixture only", nil, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer m.DeleteTask(task.ID, DeleteTaskOptions{})
			id, err := task.Store.AddIntent(map[string]any{"summary": "fixture blocked worker"}, 5, nil, "fixture")
			if err != nil {
				t.Fatal(err)
			}
			e := NewEngine(m)
			node := e.claimNext(task, "worker")
			if node == nil || node.ID != id {
				t.Fatal("claim failed")
			}
			siblingCtx, siblingCancel := context.WithCancelCause(t.Context())
			defer siblingCancel(nil)
			e.registerWork(id+100000, siblingCancel)
			calls := 0
			provider := retestProvider{complete: func(context.Context, llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
				calls++
				name, input := "Bash", json.RawMessage(`{"command":"curl https://fixture.example/"}`)
				if scenario == "ask_operator" {
					name = "ask_operator"
					input = json.RawMessage(`{"category":"env_missing","severity":"blocking_intent","scope":"fixture.example","title":"Fixture setup missing","detail":"Restore local fixture"}`)
				}
				if calls > 4 {
					t.Error("worker failed to park")
					return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("stop fixture")}}, "end_turn", llm.Usage{}, nil
				}
				return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{{Type: llm.BlockToolUse, ID: fmt.Sprint(calls), Name: name, Input: input}}}, "tool_use", llm.Usage{}, nil
			}}
			worker := agent.NewWorker(provider, "fixture", m.dir, nil, 32000, 8)
			worker.SetNonStreaming(func() bool { return true })
			e.runIntent(t.Context(), task, "worker", worker, node, "", "")
			node, err = task.Store.GetNode(id)
			if err != nil || node.State != "paused" || node.BlockedReason != db.IntentBlockedOperator {
				t.Fatalf("node=%+v err=%v calls=%d", node, err, calls)
			}
			if e.IsPaused(task.ID) || siblingCtx.Err() != nil {
				t.Fatal("request stopped sibling or task")
			}
			taskID, _ := strconv.ParseInt(task.ID, 10, 64)
			requests, err := m.pg.ListOperatorRequests(t.Context(), taskID)
			if err != nil || len(requests) != 1 {
				t.Fatalf("requests=%v err=%v", requests, err)
			}
			s := &Server{ctx: t.Context(), m: m, engine: e}
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"values":{}}`))
			r.SetPathValue("id", task.ID)
			r.SetPathValue("reqID", fmt.Sprint(requests[0].ID))
			w := httptest.NewRecorder()
			s.resolveOperatorRequest(w, r)
			if w.Code != 200 {
				t.Fatalf("resolve=%d %s", w.Code, w.Body)
			}
			node, err = task.Store.GetNode(id)
			if err != nil || node.State != "open" {
				t.Fatalf("resume=%+v %v", node, err)
			}
		})
	}
}
