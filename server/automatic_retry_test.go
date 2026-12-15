package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
	"github.com/Autumn-27/norma/llm"
)

func testAutomaticPolicy() *db.AutomaticRetryPolicy {
	return &db.AutomaticRetryPolicy{Enabled: true, Attempts: 2, IntervalMS: 1, RequestTimeoutMS: 20, Notify: true, NotifyIntervalMS: 1000}
}

func TestAutomaticRetryAllModelErrorTypes(t *testing.T) {
	for _, failure := range []error{errors.New("HTTP 400"), errors.New("HTTP 401"), errors.New("HTTP 403"), errors.New("HTTP 404"), errors.New("HTTP 402 quota exhausted"), errors.New("HTTP 429"), errors.New("HTTP 503"), errors.New("invalid protocol response"), errors.New("empty response"), context.DeadlineExceeded, context.Canceled} {
		t.Run(failure.Error(), func(t *testing.T) {
			calls := 0
			var stages []string
			err := runAutomaticModelRetry(t.Context(), testAutomaticPolicy, func(context.Context) (bool, error) {
				calls++
				if calls < 3 {
					return false, failure
				}
				return false, nil
			}, func(stage string, _ int, _ time.Duration) { stages = append(stages, stage) })
			if err != nil || calls != 3 || strings.Join(stages, ",") != "retrying,recovered" {
				t.Fatalf("calls=%d err=%v stages=%v", calls, err, stages)
			}
		})
	}
}

func TestAutomaticRetryFreshAttemptContext(t *testing.T) {
	parent, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	calls := 0
	var previous context.Context
	err := runAutomaticModelRetry(parent, testAutomaticPolicy, func(ctx context.Context) (bool, error) {
		calls++
		if calls == 1 {
			previous = ctx
			<-ctx.Done()
			return false, ctx.Err()
		}
		if ctx == previous || ctx.Err() != nil || previous.Err() == nil {
			t.Fatal("retry did not receive a fresh live context")
		}
		return false, nil
	}, nil)
	if err != nil || calls != 2 || parent.Err() != nil {
		t.Fatalf("calls=%d err=%v parent=%v", calls, err, parent.Err())
	}
}

func TestAutomaticRetryStopsOnCancellationAndBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	err := runAutomaticModelRetry(ctx, testAutomaticPolicy, func(context.Context) (bool, error) {
		calls++
		cancel()
		return false, errors.New("model failure")
	}, nil)
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	calls = 0
	err = runAutomaticModelRetry(t.Context(), testAutomaticPolicy, func(context.Context) (bool, error) {
		calls++
		return false, agent.ErrLocalRunBudgetExceeded
	}, nil)
	if !errors.Is(err, agent.ErrLocalRunBudgetExceeded) || calls != 1 {
		t.Fatalf("budget calls=%d err=%v", calls, err)
	}
}

func TestAutomaticRetryLimitCommittedAndDisabled(t *testing.T) {
	for _, tc := range []struct {
		name                string
		committed, disabled bool
		want                int
	}{
		{"limit", false, false, 3}, {"committed", true, false, 1}, {"disabled", false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testAutomaticPolicy()
			p.Enabled = !tc.disabled
			calls := 0
			failure := errors.New("model failure")
			err := runAutomaticModelRetry(t.Context(), func() *db.AutomaticRetryPolicy { return p }, func(context.Context) (bool, error) {
				calls++
				return tc.committed, failure
			}, nil)
			if calls != tc.want || !errors.Is(err, failure) || (tc.name == "limit" && !automaticRetryFinished(err)) {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestAutomaticRetryUnlimitedAndInterval(t *testing.T) {
	p := testAutomaticPolicy()
	p.Attempts, p.IntervalMS = 0, 10
	calls := 0
	previous := time.Now()
	err := runAutomaticModelRetry(t.Context(), func() *db.AutomaticRetryPolicy { return p }, func(context.Context) (bool, error) {
		if calls > 0 && time.Since(previous) < 8*time.Millisecond {
			t.Fatal("retry interval was skipped")
		}
		previous = time.Now()
		calls++
		if calls < 4 {
			return false, errors.New("model unavailable")
		}
		return false, nil
	}, nil)
	if err != nil || calls != 4 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestAutomaticRetryLiveDisable(t *testing.T) {
	p := testAutomaticPolicy()
	calls := 0
	err := runAutomaticModelRetry(t.Context(), func() *db.AutomaticRetryPolicy { return p }, func(context.Context) (bool, error) {
		calls++
		p.Enabled = false
		return false, errors.New("model failure")
	}, nil)
	if err == nil || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestAutomaticRetryPolicyOverride(t *testing.T) {
	global := testAutomaticPolicy()
	off := &db.AutomaticRetryPolicy{Enabled: false, IntervalMS: 100}
	if got := resolveAutomaticRetry(global, nil); got == nil || !got.Enabled {
		t.Fatal("global not inherited")
	}
	if got := resolveAutomaticRetry(global, off); got == nil || got.Enabled || got.IntervalMS != 100 {
		t.Fatal("task override lost")
	}
	if resolveAutomaticRetry(nil, nil) != nil {
		t.Fatal("legacy policy changed")
	}
}

func TestAutomaticRetryReminderMetadata(t *testing.T) {
	s := &Server{}
	r := &taskLLMRuntime{s: s, taskID: "15", agentKey: "planner"}
	r.retryNotice("retrying", 3, 5*time.Second)
	r.retryNotice("exhausted", 4, 0)
	_, events := s.browserNotifyHub().Since(0)
	if len(events) != 2 || events[0].TaskID != "15" || events[1].Kind != "model_retry_exhausted" || !events[1].RequireInteraction {
		t.Fatalf("events=%+v", events)
	}
	if !strings.Contains(events[0].Body, "3") || strings.Contains(events[0].Body, "error") {
		t.Fatal("invalid reminder metadata")
	}
}

func TestAutomaticRetryPolicyAPI(t *testing.T) {
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	task, err := m.CreateTask(t.Name(), "fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer m.DeleteTask(task.ID, DeleteTaskOptions{})
	dir := t.TempDir()
	s := New(t.Context(), m, dir, dir, dir)
	defer shutdownTestServer(t, s)
	token, err := signJWT(s.jwtKey)
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, id, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/api/tasks/"+id+"/retry-policy", bytes.NewBufferString(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		return w
	}
	if w := request(http.MethodPut, task.ID, `{}`); w.Code != 400 {
		t.Fatalf("missing policy: %d", w.Code)
	}
	if w := request(http.MethodGet, "999999999", ""); w.Code != 404 {
		t.Fatalf("missing task: %d", w.Code)
	}
	if w := request(http.MethodPut, task.ID, `{"policy":{"enabled":true,"attempts":7,"interval_ms":1234,"notify":true}}`); w.Code != 200 {
		t.Fatalf("save: %d %s", w.Code, w.Body)
	}
	w := request(http.MethodGet, task.ID, "")
	var result struct{ Policy, Effective *db.AutomaticRetryPolicy }
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Policy == nil || result.Effective == nil || result.Effective.Attempts != 7 || result.Effective.IntervalMS != 1234 || !result.Effective.Notify {
		t.Fatalf("result=%+v", result)
	}
	if w := request(http.MethodPut, task.ID, `{"policy":null}`); w.Code != 200 {
		t.Fatalf("inherit: %d", w.Code)
	}
	if p, err := m.pg.TaskAutomaticRetryPolicy(t.Context(), mustTaskID(t, task.ID)); err != nil || p != nil {
		t.Fatalf("inherit policy=%+v err=%v", p, err)
	}
}

func TestAutomaticRetryRuntimeTaskOverride(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		name := "complete"
		if streaming {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(401)
					w.Write([]byte(`{"error":{"message":"fixture model temporarily unavailable"}}`))
					return
				}
				if streaming {
					w.Header().Set("Content-Type", "text/event-stream")
					w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"fixture ready\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"))
				} else {
					w.Header().Set("Content-Type", "application/json")
					w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"fixture ready"},"finish_reason":"stop"}]}`))
				}
			}))
			defer gateway.Close()
			m, err := NewManager(t.TempDir(), "")
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			dir := t.TempDir()
			s := New(t.Context(), m, dir, dir, dir)
			defer shutdownTestServer(t, s)
			task, err := m.CreateTask(t.Name(), "fixture", nil, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer m.DeleteTask(task.ID, DeleteTaskOptions{})
			if err := m.SetTaskPaused(task.ID, true); err != nil {
				t.Fatal(err)
			}
			profileID, err := m.pg.SaveProfile(&db.LLMProfile{Name: t.Name(), Format: "openai", Model: "fixture", BaseURL: gateway.URL, APIKey: "fixture-key", Streaming: streaming,
				Retry: db.RetryOverride{Connect: db.RetryRule{Attempts: -1}, Empty: db.RetryRule{Attempts: -1}, Stream: db.RetryRule{Attempts: -1}}})
			if err != nil {
				t.Fatal(err)
			}
			defer m.pg.Exec(`DELETE FROM llm_profiles WHERE id=$1`, profileID)
			if err := m.pg.ReplaceTaskLLMProfiles(mustTaskID(t, task.ID), []int64{profileID}, profileID); err != nil {
				t.Fatal(err)
			}
			p := testAutomaticPolicy()
			p.RequestTimeoutMS = 1000
			if err := m.pg.SetTaskAutomaticRetryPolicy(mustTaskID(t, task.ID), p); err != nil {
				t.Fatal(err)
			}
			if streaming {
				// A previously exhausted selected profile must still be probed when
				// automatic recovery is enabled; it must not remain an idle hard stop.
				if _, err := m.pg.MarkTaskLLMProfileQuotaExhausted(mustTaskID(t, task.ID), profileID, "fixture quota exhausted"); err != nil {
					t.Fatal(err)
				}
			}
			runtime := &taskLLMRuntime{s: s, taskID: task.ID, agentKey: "main"}
			req := llm.CompletionRequest{Messages: []llm.Message{llm.UserText("fixture request")}}
			var message llm.Message
			if streaming {
				acc := llm.NewAccumulator()
				for event, streamErr := range runtime.Stream(t.Context(), req) {
					if streamErr != nil {
						t.Fatal(streamErr)
					}
					acc.Add(event)
				}
				message = acc.Message()
			} else {
				message, _, _, err = runtime.Complete(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
			}
			if calls.Load() != 2 || message.Text() != "fixture ready" {
				t.Fatalf("calls=%d text=%q", calls.Load(), message.Text())
			}
			_, notices := s.browserNotifyHub().Since(0)
			if len(notices) < 2 || notices[len(notices)-1].Kind != "model_retry_recovered" {
				t.Fatalf("notices=%+v", notices)
			}
		})
	}
}
