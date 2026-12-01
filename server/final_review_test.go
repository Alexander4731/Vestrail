package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/db"
)

func TestFinalReviewTaskResumeFailureReported(t *testing.T) {
	m, task, engine, _ := auditOperatorTask(t)
	if _, err := task.Store.CompleteBootstrap([]map[string]any{{"text": "fixture goal"}}); err != nil {
		t.Fatal(err)
	}
	request, err := engine.operatorRequester(task, 0)(t.Context(), db.OperatorRequest{
		Category: "env_missing", Severity: "blocking_task", Scope: "fixture.example", Title: "Fixture input",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Fail only the resume transition, after the response itself has committed.
	_, err = m.pg.Exec(fmt.Sprintf(`CREATE FUNCTION final_review_resume_failure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF NEW.id=%s AND OLD.paused AND NOT NEW.paused THEN RAISE EXCEPTION 'fixture resume write failure'; END IF; RETURN NEW; END $$;
CREATE TRIGGER final_review_resume_failure BEFORE UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION final_review_resume_failure();`, task.ID))
	if err != nil {
		t.Fatal(err)
	}
	defer m.pg.Exec(`DROP FUNCTION final_review_resume_failure() CASCADE`)
	s := &Server{ctx: t.Context(), m: m, engine: engine}
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"values":{}}`))
	r.SetPathValue("id", task.ID)
	r.SetPathValue("reqID", fmt.Sprint(request.ID))
	w := httptest.NewRecorder()
	s.resolveOperatorRequest(w, r)
	var response struct {
		ResumeWarning string `json:"resume_warning"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	t.Logf("http=%d paused=%v warning=%q", w.Code, engine.IsPaused(task.ID), response.ResumeWarning)
	if w.Code != http.StatusOK || !engine.IsPaused(task.ID) || response.ResumeWarning == "" {
		t.Fatalf("committed response concealed resume failure: %s", w.Body)
	}
}

func TestFinalReviewCredentialRequestRequiresHost(t *testing.T) {
	request := db.OperatorRequest{Category: "auth_required", Severity: "advisory", Title: "Need session",
		RequiredFields: []db.OperatorField{{Name: "cookie", Label: "Cookie", Type: "cookie"}}}
	if err := request.Validate(); err == nil {
		t.Fatal("credential request accepted without a target host")
	}
}

func TestFinalReviewBudgetReadDoesNotHoldStateMutex(t *testing.T) {
	m, _, engine, _ := auditOperatorTask(t)
	tx, err := m.pg.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(t.Context(), "LOCK TABLE agents IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { engine.globalBudgetConfig(); close(done) }()
	blocked := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var waiting int
		err := m.pg.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query ILIKE '%FROM agents%'`).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			blocked = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	available := engine.budgetConfigMu.TryLock()
	if available {
		engine.budgetConfigMu.Unlock()
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("budget read did not finish")
	}
	t.Logf("database_read_blocked=%v state_mutex_available=%v", blocked, available)
	if !blocked || !available {
		t.Fatal("budget refresh holds a state mutex across database I/O")
	}
}

func TestFinalReviewBudgetInvalidationWinsOverInflightRead(t *testing.T) {
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	worker, err := m.pg.GetAgentByKey("worker")
	if err != nil {
		t.Fatal(err)
	}
	defer m.pg.Exec(`UPDATE agents SET max_turns=$1 WHERE key='worker'`, worker.MaxTurns)
	engine := NewEngine(m)
	tx, err := m.pg.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(t.Context(), "LOCK TABLE settings IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan globalBudgetSnapshot, 1)
	go func() { done <- engine.globalBudgetConfig() }()
	blocked := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var waiting int
		if err := m.pg.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query ILIKE '%FROM settings%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			blocked = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !blocked {
		t.Fatal("budget read did not reach settings after reading the agent limit")
	}
	want := worker.MaxTurns + 7
	if _, err := m.pg.Exec(`UPDATE agents SET max_turns=$1 WHERE key='worker'`, want); err != nil {
		t.Fatal(err)
	}
	engine.OnGlobalBudgetUpdated()
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case config := <-done:
		if config.err != nil || config.workerTurns != want {
			t.Fatalf("stale limits published after invalidation: %d, want %d, error=%v", config.workerTurns, want, config.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("invalidated budget read did not finish")
	}
}
