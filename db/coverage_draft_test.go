package db

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestCoverageScopeChanges(t *testing.T) {
	previous := json.RawMessage(`[{"kind":"subdomain","domain":"keep.fixture.invalid","net":null},{"kind":"ip","net":"192.0.2.1/32"}]`)
	current := json.RawMessage(`[{"net":null,"domain":"keep.fixture.invalid","kind":"subdomain"},{"kind":"ip","net":"192.0.2.2/32"}]`)
	changes, err := coverageScopeChanges(previous, current)
	if err != nil || len(changes.Added) != 1 || len(changes.Removed) != 1 {
		t.Fatalf("scope changes: %+v %v", changes, err)
	}
	if changes.Added[0].Net != "192.0.2.2/32" || changes.Removed[0].Net != "192.0.2.1/32" {
		t.Fatal(changes)
	}
	if _, err := coverageScopeChanges(json.RawMessage(`{"bad":true}`), current); err == nil {
		t.Fatal("malformed previous scope treated as empty")
	}
	if _, err := coverageScopeChanges(previous, json.RawMessage(`broken`)); err == nil {
		t.Fatal("malformed current scope treated as empty")
	}
}

func TestCoverageDraftPreservesAllChecksAndHistoricalEvidence(t *testing.T) {
	d, task := reportTestTask(t)
	draft, err := d.CoverageDraft(t.Context(), task.ID)
	if err != nil || draft.Plan != nil || len(draft.Checks) != 0 || len(draft.ScopeRevision) != 64 {
		t.Fatalf("empty draft: %+v %v", draft, err)
	}
	if _, err = d.Exec(`INSERT INTO task_scope(task_id,kind,domain,source) VALUES($1,'subdomain','original.fixture.invalid','manual')`, task.ID); err != nil {
		t.Fatal(err)
	}
	plan := coveragePlanFixture(t, d, task, 125)
	ledger, err := d.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := d.Exploration(task.ExplorationID).AddNode(KindFact, map[string]any{"summary": "local fixture observation"}, 0, "confirmed", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.RecordCoverageReport(t.Context(), task.ID, ledger.Items[0].ID, "human:test", true, CoverageAttemptInput{RequestKey: "history", Outcome: "reported_no_issue", Reason: "local observation", EvidenceNodeID: evidence}); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Exec(`DELETE FROM task_scope WHERE task_id=$1`, task.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Exec(`INSERT INTO task_scope(task_id,kind,domain,source) VALUES($1,'subdomain','new.fixture.invalid','manual')`, task.ID); err != nil {
		t.Fatal(err)
	}
	draft, err = d.CoverageDraft(t.Context(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if draft.Plan.ID != plan.ID || !draft.ScopeStale || len(draft.Checks) != 125 || draft.Checks[124].TestID != "read-124" {
		t.Fatalf("draft lost checks: %+v", draft)
	}
	if len(draft.Changes.Added) != 1 || len(draft.Changes.Removed) != 1 || draft.Changes.Added[0].Domain != "new.fixture.invalid" || draft.Changes.Removed[0].Domain != "original.fixture.invalid" {
		t.Fatal(draft.Changes)
	}
	for _, table := range []string{"coverage_plans", "coverage_attempts"} {
		var count int
		query := `SELECT count(*) FROM coverage_plans WHERE task_id=$1`
		if table == "coverage_attempts" {
			query = `SELECT count(*) FROM coverage_attempts a JOIN coverage_checks c ON c.id=a.check_id JOIN coverage_plans p ON p.id=c.plan_id WHERE p.task_id=$1`
		}
		if err = d.QueryRow(query, task.ID).Scan(&count); err != nil || count != 1 {
			t.Fatalf("draft mutated %s: %d %v", table, count, err)
		}
	}
	in := CoveragePlanInput{RequestKey: "reviewed-draft", PreviousPlanID: plan.ID, ExpectedScopeRevision: draft.ScopeRevision, Checks: draft.Checks}
	next, err := d.CreateCoveragePlan(t.Context(), task.ID, "human:test", in)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := d.CoverageLedger(t.Context(), task.ID, next.ID, 0)
	if err != nil || updated.ScopeStale || updated.Total != 125 || updated.Completed != 0 || updated.Reported != 0 {
		t.Fatalf("new plan incorrectly reused observations: %+v %v", updated, err)
	}
	old, err := d.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil || old.Reported != 1 || old.Items[0].EvidenceNodeID == nil || *old.Items[0].EvidenceNodeID != evidence {
		t.Fatalf("historical evidence lost: %+v %v", old, err)
	}
}

func TestCoverageDraftDetectsEditsDuringReview(t *testing.T) {
	d, task := reportTestTask(t)
	plan := coveragePlanFixture(t, d, task, 1)
	draft, err := d.CoverageDraft(t.Context(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	in := CoveragePlanInput{RequestKey: "reviewed", PreviousPlanID: plan.ID, ExpectedScopeRevision: draft.ScopeRevision, Checks: draft.Checks}
	if _, err = d.Exec(`INSERT INTO task_scope(task_id,kind,domain,source) VALUES($1,'subdomain','changed.fixture.invalid','manual')`, task.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = d.CreateCoveragePlan(t.Context(), task.ID, "human:test", in); !errors.Is(err, ErrCoverageConflict) {
		t.Fatalf("accepted scope changed during editing: %v", err)
	}
	draft, err = d.CoverageDraft(t.Context(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	in.ExpectedScopeRevision = draft.ScopeRevision
	next, err := d.CreateCoveragePlan(t.Context(), task.ID, "human:test", in)
	if err != nil {
		t.Fatal(err)
	}
	// A lost response may be retried after another scope edit: the same request
	// still returns the committed plan instead of creating a second revision.
	if _, err = d.Exec(`DELETE FROM task_scope WHERE task_id=$1`, task.ID); err != nil {
		t.Fatal(err)
	}
	again, err := d.CreateCoveragePlan(t.Context(), task.ID, "human:test", in)
	if err != nil || again.ID != next.ID {
		t.Fatalf("idempotent retry failed: %+v %v", again, err)
	}
	in.RequestKey = "obsolete-plan"
	if _, err = d.CreateCoveragePlan(t.Context(), task.ID, "human:test", in); !errors.Is(err, ErrCoverageConflict) {
		t.Fatalf("accepted obsolete plan: %v", err)
	}
	for i, invalid := range []string{"not-a-digest", strings.Repeat("z", 64), "12"} {
		in.RequestKey, in.ExpectedScopeRevision = fmt.Sprint("invalid-", i), invalid
		if _, err = d.CreateCoveragePlan(t.Context(), task.ID, "human:test", in); !errors.Is(err, ErrCoverageInput) {
			t.Fatalf("accepted invalid revision %q: %v", invalid, err)
		}
	}
	if _, err = d.CoverageDraft(t.Context(), -1); !errors.Is(err, ErrCoverageInput) {
		t.Fatalf("invalid task accepted: %v", err)
	}
	if _, err = d.CoverageDraft(t.Context(), 9223372036854775807); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("missing task accepted: %v", err)
	}
}
