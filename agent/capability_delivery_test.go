package agent

import (
	"encoding/json"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/kernel"
	"github.com/Autumn-27/norma/agentcore"
	"github.com/Autumn-27/norma/llm"
	"github.com/Autumn-27/norma/permission"
	actool "github.com/Autumn-27/norma/tool"
)

// The model is a deterministic stub. It exercises the real session/tool dispatch
// and PostgreSQL-backed task/coverage plan, not a model-quality benchmark.
func TestCapabilityDeliveryAdmission(t *testing.T) {
	_, store, taskID := waveGraph(t)
	_, err := store.CreateTaskCoveragePlan(t.Context(), "fixture", db.CoveragePlanInput{
		RequestKey: "test-delivery-admission",
		Checks: []db.CoverageCheckSpec{
			{TargetRef: "GET /public", PrincipalRef: "anonymous", Category: "fixture", TestID: "test-public", PreconditionVersion: 1},
			{TargetRef: "GET /private", PrincipalRef: "anonymous", Category: "fixture", TestID: "test-private", PreconditionVersion: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := store.TaskCoverageLedger(t.Context(), 0)
	if err != nil || len(ledger.Items) != 2 {
		t.Fatalf("coverage plan: %+v, %v", ledger, err)
	}
	first, second := ledger.Items[0].ID, ledger.Items[1].ID
	factID, err := store.AddNode(db.KindFact, map[string]any{"summary": "test fixture observed one public response"}, 5, "confirmed", "fixture", nil)
	if err != nil {
		t.Fatal(err)
	}
	result := func(id int64, outcome string) kernel.CoverageResult {
		return kernel.CoverageResult{CheckID: id, Outcome: outcome, Reason: "explicit test fixture result", EvidenceNodeID: factID}
	}
	cases := []struct {
		name       string
		status     kernel.DeliveryStatus
		bound      []int64
		results    []kernel.CoverageResult
		batch      bool
		batches    []kernel.EvidenceBatch
		wantAccept bool
	}{
		{name: "complete-omits-all-bound-checks", status: kernel.DeliveryComplete, bound: []int64{first, second}},
		{name: "complete-omits-second-entry", status: kernel.DeliveryComplete, bound: []int64{first, second}, results: []kernel.CoverageResult{result(first, "reported_no_issue")}},
		{name: "complete-reports-both-entries", status: kernel.DeliveryComplete, bound: []int64{first, second}, results: []kernel.CoverageResult{result(first, "reported_no_issue"), result(second, "reported_no_issue")}, wantAccept: true},
		{name: "complete-preserves-explicit-blocker", status: kernel.DeliveryComplete, bound: []int64{first, second}, results: []kernel.CoverageResult{result(first, "reported_no_issue"), result(second, "blocked")}, wantAccept: true},
		{name: "partial-keeps-remaining-entry", status: kernel.DeliveryPartialCheckpoint, bound: []int64{first, second}, results: []kernel.CoverageResult{result(first, "reported_no_issue")}, wantAccept: true},
		{name: "precondition-blocked-without-results", status: kernel.DeliveryPreconditionBlocked, bound: []int64{first, second}, wantAccept: true},
		{name: "fact-only-research-without-plan", status: kernel.DeliveryComplete, wantAccept: true},
		{name: "batch-contract-with-no-execution", status: kernel.DeliveryComplete, batch: true},
		{name: "batch-contract-with-zero-coverage", status: kernel.DeliveryComplete, batch: true, batches: []kernel.EvidenceBatch{{Schema: kernel.BatchSchemaV1, Valid: true, PreconditionOK: true}}},
		{name: "batch-contract-with-valid-observation", status: kernel.DeliveryComplete, batch: true, batches: []kernel.EvidenceBatch{{Schema: kernel.BatchSchemaV1, Scope: "test fixture entry", Target: "example.test", Method: "fixture", Attempted: 1, UniqueCovered: 1, Valid: true, PreconditionOK: true}}, wantAccept: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			tools := NewToolSet(store, "worker")
			tools.taskID = taskID
			contract := kernel.IntentContract{Scope: "test fixture entry", Deliverable: "observed fixture result", CoverageCheckIDs: testCase.bound}
			if testCase.batch {
				contract.Deliverable = kernel.BatchSchemaV1
			}
			tools.SetExecutionContract(t.TempDir(), contract)
			request, err := json.Marshal(map[string]any{"delivery_status": testCase.status, "summary": "test fixture handoff", "evidence_ids": []int64{factID}, "coverage_results": testCase.results})
			if err != nil {
				t.Fatal(err)
			}
			provider := &waveProvider{run: func(llm.CompletionRequest, int) []llm.StreamEvent {
				return []llm.StreamEvent{
					{Type: llm.SEToolUseStart, ToolID: "test-finish", ToolName: "finish_work"},
					{Type: llm.SEToolInputJSON, Text: string(request)},
					{Type: llm.SEMessageDelta, StopReason: "tool_use"},
					{Type: llm.SEMessageStop},
				}
			}}
			ctx := WithRunEvidence(t.Context(), func() []kernel.EvidenceBatch { return testCase.batches }, nil)
			var dispatched, rejected int
			_, _, runErr := captureRun(ctx, agentcore.Options{
				Provider: provider, Tools: []actool.CoreTool{tools.finishWork()},
				PermissionMode: permission.ModeBypass, MaxTurns: 1,
			}, "submit the deterministic local fixture result", func(activity db.Activity) {
				if activity.Kind == "tool_use" {
					dispatched++
				}
				if activity.Kind == "tool_result" && activity.IsError {
					rejected++
				}
			})
			writes := tools.Writes()
			accepted := writes.DeliveryFinalized
			if dispatched != 1 || accepted != testCase.wantAccept || !accepted && rejected != 1 {
				t.Fatalf("stub model admission: dispatched=%d accepted=%v want=%v rejected=%d runErr=%v", dispatched, accepted, testCase.wantAccept, rejected, runErr)
			}
			if accepted && len(writes.CoverageResults) != len(testCase.results) {
				t.Fatal("explicit coverage outcomes were lost or invented")
			}
			t.Logf("LLM_STUB=true dispatched=%d accepted=%v explicit_results=%d bound_checks=%d", dispatched, accepted, len(writes.CoverageResults), len(testCase.bound))
		})
	}
}

func TestCompleteScopeCoveredRejectsInvalidGenericBatches(t *testing.T) {
	for _, batches := range [][]kernel.EvidenceBatch{
		nil,
		{{Schema: kernel.BatchSchemaV1, Valid: true, PreconditionOK: true}},
		{{Schema: kernel.BatchSchemaV1, Valid: false, Attempted: 1, UniqueCovered: 1}},
		{{Schema: kernel.BatchSchemaV1, Valid: true, PreconditionOK: true, Attempted: 1, UniqueCovered: 2}},
	} {
		if CompleteScopeCovered("test fixture entry", batches) {
			t.Fatalf("missing or invalid batch accepted: %+v", batches)
		}
	}
	if CompleteScopeCovered("ports 1-2", []kernel.EvidenceBatch{{Schema: kernel.BatchSchemaV1, RangeStart: 1, RangeEnd: 1, Attempted: 1, UniqueCovered: 1, Valid: true, PreconditionOK: true}}) {
		t.Fatal("partial range was accepted as complete")
	}
}
