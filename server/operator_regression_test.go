package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/db"
)

func auditOperatorTask(t *testing.T) (*Manager, *Task, *Engine, int64) {
	t.Helper()
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	task, err := m.CreateTask(t.Name(), "local audit fixture", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.DeleteTask(task.ID, DeleteTaskOptions{}) })
	id, err := strconv.ParseInt(task.ID, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return m, task, NewEngine(m), id
}

// A database lock delays the activity INSERT after request creation commits.
// The same test exercises the unfixed and fixed code through real endpoints.
func TestAuditHTMLTaskResolveBeforePause(t *testing.T) {
	m, task, engine, taskID := auditOperatorTask(t)
	// Resume an already-bootstrapped task; no model call is part of this test.
	if _, err := task.Store.CompleteBootstrap([]map[string]any{{"text": "fixture goal"}}); err != nil {
		t.Fatal(err)
	}
	block, err := m.pg.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Rollback()
	if _, err = block.ExecContext(t.Context(), "LOCK TABLE activity IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := engine.operatorRequester(task, 0)(t.Context(), db.OperatorRequest{
			Category: "env_missing", Severity: "blocking_task", Scope: "fixture.example", Title: "Local fixture missing",
		})
		done <- err
	}()
	var requestID int64
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		items, err := m.pg.ListOperatorRequests(t.Context(), taskID)
		if err != nil {
			t.Fatal(err)
		}
		if len(items) > 0 {
			requestID = items[0].ID
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if requestID == 0 {
		t.Fatal("request never committed")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer func() { cancel(); engine.StopTask(task.ID) }()
	s := &Server{ctx: ctx, m: m, engine: engine}
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"values":{}}`))
	r.SetPathValue("id", task.ID)
	r.SetPathValue("reqID", fmt.Sprint(requestID))
	w := httptest.NewRecorder()
	resolved := make(chan struct{})
	go func() { s.resolveOperatorRequest(w, r); close(resolved) }()
	// The old implementation resolves immediately; the fixed one waits for the
	// pause handoff. Release the DB lock in either case, then inspect final state.
	select {
	case <-resolved:
	case <-time.After(100 * time.Millisecond):
	}
	if err := block.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("requester did not return")
	}
	select {
	case <-resolved:
	case <-time.After(5 * time.Second):
		t.Fatal("resolve did not return")
	}
	items, err := m.pg.ListOperatorRequests(t.Context(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	open, err := m.pg.HasBlockingOperatorRequests(t.Context(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("resolve_http=%d request_status=%s open_blockers=%v task_paused=%v pause_reason=%q", w.Code, items[0].Status, open, engine.IsPaused(task.ID), task.lifecycleSnapshot().PauseReason)
	if w.Code != 200 {
		t.Fatalf("HTTP resolve failed: %s", w.Body)
	}
	if engine.IsPaused(task.ID) && !open {
		t.Fatal("resolved task was paused after HTTP resolution, with no open request left")
	}
	if task.lifecycleSnapshot().PauseReason != "" {
		t.Fatal("resumed task retained a stale operator pause reason")
	}
}

func TestAuditHTMLProxySurvivesHistory(t *testing.T) {
	m, task, engine, taskID := auditOperatorTask(t)
	request, _, err := m.pg.CreateOperatorRequest(t.Context(), taskID, db.OperatorRequest{
		Category: "proxy_or_vpn", Severity: "advisory", Scope: "fixture.example", Title: "Fixture proxy",
		RequiredFields: []db.OperatorField{{Name: "proxy", Label: "Proxy", Type: "url", Required: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.pg.ResolveOperatorRequest(t.Context(), taskID, request.ID, map[string]string{"proxy": "http://127.0.0.1:9"}, false)
	if err != nil {
		t.Fatal(err)
	}
	base := context.Background()
	before, err := engine.operatorContext(base, task)
	if err != nil {
		t.Fatal(err)
	}
	if before == base {
		t.Fatal("fixture proxy was not applied initially")
	}
	for i := 0; i < 200; i++ {
		r, _, err := m.pg.CreateOperatorRequest(t.Context(), taskID, db.OperatorRequest{Category: "other", Severity: "advisory", Scope: "fixture.example", Title: fmt.Sprintf("History %d", i)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.pg.ResolveOperatorRequest(t.Context(), taskID, r.ID, nil, false); err != nil {
			t.Fatal(err)
		}
	}
	after, err := engine.operatorContext(base, task)
	if err != nil {
		t.Fatal(err)
	}
	values, err := m.pg.OperatorValues(t.Context(), taskID, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := m.pg.ListOperatorRequests(t.Context(), taskID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("history_added=200 list_count=%d proxy_in_vault=%v proxy_applied_before=%v proxy_applied_after=%v", len(listed), values["proxy"] != "", before != base, after != base)
	if after == base {
		t.Fatal("still-valid proxy configuration disappeared after unrelated history grew")
	}
}

func TestAuditHTMLCredentialRefreshCapacity(t *testing.T) {
	m, task, engine, taskID := auditOperatorTask(t)
	for i := 0; i < 129; i++ {
		r, _, err := m.pg.CreateOperatorRequest(t.Context(), taskID, db.OperatorRequest{
			Category: "auth_required", Severity: "advisory", Scope: "fixture.example", Title: "Refresh fixture session",
			RequiredFields: []db.OperatorField{{Name: "cookie", Label: "Cookie", Type: "cookie", Required: true}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.pg.ResolveOperatorRequest(t.Context(), taskID, r.ID, map[string]string{"cookie": fmt.Sprintf("session=fixture-%d", i)}, false); err != nil {
			t.Fatal(err)
		}
		if i == 127 {
			_, err := engine.operatorContext(t.Context(), task)
			t.Logf("resolved_refreshes=128 context_error=%v", err)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	_, err := engine.operatorContext(t.Context(), task)
	t.Logf("resolved_refreshes=129 context_error=%v", err)
	if err != nil {
		t.Fatalf("credential refresh history prevents worker context creation: %v", err)
	}
}
