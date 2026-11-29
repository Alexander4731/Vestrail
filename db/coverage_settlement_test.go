package db

import (
	"errors"
	"fmt"
	"testing"

	"github.com/Alexander4731/Vestrail/kernel"
)

func TestCoverageSettlementAtomicIdempotentHistorical(t *testing.T) {
	d, task := reportTestTask(t)
	s := d.Exploration(task.ExplorationID)
	plan := coveragePlanFixture(t, d, task, 2)
	ledger, err := d.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{ledger.Items[0].ID, ledger.Items[1].ID}
	intent, err := s.AddIntent(map[string]any{"summary": "coverage fixture", "coverage_check_ids": ids}, 5, nil, "planner")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := s.ClaimIntent(intent, "worker"); err != nil || !ok {
		t.Fatal(err)
	}
	_, err = d.CreateCoveragePlan(t.Context(), task.ID, "human:test", CoveragePlanInput{RequestKey: "next", PreviousPlanID: plan.ID, Checks: []CoverageCheckSpec{ledger.Items[0].CoverageCheckSpec}})
	if err != nil {
		t.Fatal(err)
	}
	r := kernel.RunReceipt{TaskID: task.ID, ExplorationID: task.ExplorationID, IntentID: intent, SettledState: "done", DeliveryStatus: kernel.DeliveryComplete, CoverageCheckIDs: ids, CoverageResults: []kernel.CoverageResult{{CheckID: ids[0], Outcome: "reported_no_issue", Reason: "tested only first"}}}
	fn := fmt.Sprintf("reject_coverage_%d", intent)
	_, err = d.Exec(fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'coverage unavailable'; END $$; CREATE TRIGGER %s BEFORE INSERT ON coverage_attempts FOR EACH ROW WHEN (NEW.check_id=%d) EXECUTE FUNCTION %s()`, fn, fn, ids[0], fn))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Exec(fmt.Sprintf(`DROP FUNCTION %s() CASCADE`, fn))
	if err = s.SettleIntent(t.Context(), intent, "done", "", r); err == nil {
		t.Fatal("coverage failure did not roll back")
	}
	n, _ := s.GetNode(intent)
	if n.State != "running" {
		t.Fatal("state committed without results")
	}
	d.Exec(fmt.Sprintf(`DROP TRIGGER %s ON coverage_attempts`, fn))
	for range 2 {
		if err = s.SettleIntent(t.Context(), intent, "done", "", r); err != nil {
			t.Fatal(err)
		}
	}
	ledger, err = d.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if ledger.Reported != 1 || ledger.Completed != 0 || ledger.Items[1].State != "needs_review" {
		t.Fatalf("wrong projection %+v", ledger)
	}
	var count int
	d.QueryRow(`SELECT count(*) FROM coverage_attempts WHERE check_id=ANY($1)`, ids).Scan(&count)
	if count != 2 {
		t.Fatalf("duplicate settlement: %d", count)
	}
	for _, checkID := range ids {
		history, err := d.CoverageAttempts(t.Context(), task.ID, checkID, 0)
		if err != nil {
			t.Fatal("read historical self report without machine reference", err)
		}
		if len(history.Items) != 1 || len(history.Items[0].Observation) != 0 {
			t.Fatalf("unexpected self report history: %+v", history)
		}
	}
	if _, err = s.CoverageChecksForIntent(t.Context(), ids, true); !errors.Is(err, ErrCoverageConflict) {
		t.Fatal("new intent accepted old plan", err)
	}
	if _, err = s.CoverageChecksForIntent(t.Context(), ids, false); err != nil {
		t.Fatal("old run lost binding", err)
	}
}

func TestCoverageAcceptedObservationAndInheritance(t *testing.T) {
	d, task := reportTestTask(t)
	plan := coveragePlanFixture(t, d, task, 1)
	ledger, err := d.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	check := ledger.Items[0]
	evidence, err := d.Exploration(task.ExplorationID).AddNode(KindFact, map[string]any{"summary": "saved proof"}, 0, "confirmed", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.RecordMachineCoverageObservation(t.Context(), task.ID, check.ID, "host:test", CoverageAttemptInput{RequestKey: "observed", Outcome: "reported_no_issue", Reason: "fixture", EvidenceNodeID: evidence}); err != nil {
		t.Fatal(err)
	}
	if err = d.RecordCoverageReport(t.Context(), task.ID, check.ID, "agent:test", false, CoverageAttemptInput{RequestKey: "same", Outcome: "reported_no_issue", Reason: "same result"}); err != nil {
		t.Fatal(err)
	}
	ledger, err = d.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil || ledger.Completed != 1 {
		t.Fatal("self report replaced machine observation", err)
	}
	spec := check.CoverageCheckSpec
	spec.InheritedAttemptID = ledger.Items[0].AttemptID
	next, err := d.CreateCoveragePlan(t.Context(), task.ID, "human:test", CoveragePlanInput{RequestKey: "inherit", PreviousPlanID: plan.ID, Checks: []CoverageCheckSpec{spec}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.Exec(`INSERT INTO task_scope(task_id,kind,domain,source) VALUES($1,'subdomain','new.fixture.invalid','manual')`, task.ID); err != nil {
		t.Fatal(err)
	}
	ledger, err = d.CoverageLedger(t.Context(), task.ID, next.ID, 0)
	if err != nil || ledger.Completed != 1 || ledger.Pct != nil || ledger.PlanPct == nil {
		t.Fatalf("scope erased old evidence %+v %v", ledger, err)
	}
	if err = d.RecordCoverageReport(t.Context(), task.ID, check.ID, "agent:test", false, CoverageAttemptInput{RequestKey: "contrary", Outcome: "finding", Reason: "later contrary observation"}); err != nil {
		t.Fatal(err)
	}
	ledger, err = d.CoverageLedger(t.Context(), task.ID, plan.ID, 0)
	if err != nil || ledger.Completed != 0 || ledger.Items[0].State != "needs_review" {
		t.Fatal("contrary report ignored", err)
	}
	// Inherited references must inherit source invalidation, too.
	d.Exec(`UPDATE exploration_nodes SET content_version=content_version+1 WHERE id=$1`, evidence)
	ledger, err = d.CoverageLedger(t.Context(), task.ID, next.ID, 0)
	if err != nil || ledger.Completed != 0 {
		t.Fatal("stale inherited evidence counted", err)
	}
}

func TestCoverageCheckLimitBoundaries(t *testing.T) {
	d, task := reportTestTask(t)
	for _, count := range []int{0, MaxCoverageChecks + 1} {
		_, err := d.CreateCoveragePlan(t.Context(), task.ID, "human:test", CoveragePlanInput{RequestKey: fmt.Sprint(count), Checks: make([]CoverageCheckSpec, count)})
		if !errors.Is(err, ErrCoverageInput) {
			t.Fatal("invalid count accepted", count, err)
		}
	}
	plan := coveragePlanFixture(t, d, task, MaxCoverageChecks)
	draft, err := d.CoverageDraft(t.Context(), task.ID)
	if err != nil || len(draft.Checks) != MaxCoverageChecks || draft.Plan.ID != plan.ID || draft.Limits.MaxChecks != MaxCoverageChecks {
		t.Fatal("full draft truncated", err)
	}
}
