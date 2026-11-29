package db

import (
	"encoding/json"
	"fmt"
	"testing"
)

func TestPartialUsageRetainsEstimateUntilComplete(t *testing.T) {
	d, task := reportTestTask(t)
	id := fmt.Sprint(task.ID)
	row := LLMUsage{TaskID: id, CallID: "partial-budget-" + id, AttemptID: 1, Model: "fixture"}
	defer d.Exec(`DELETE FROM llm_usage WHERE task_id=$1`, id)
	if err := d.ReserveLLMAttempt(t.Context(), row, 1000, 2000); err != nil {
		t.Fatal(err)
	}
	row.InputTokens = 100
	row.UsageIncomplete = true
	if err := d.InsertLLMUsage(&row); err != nil {
		t.Fatal(err)
	}
	used, reserved, estimated, err := d.TaskTokenBudgetUsage(id)
	if err != nil || used != 1000 || reserved != 0 || estimated != 900 {
		t.Fatalf("partial settlement: %d %d %d %v", used, reserved, estimated, err)
	}
	row.OutputTokens = 80
	row.UsageKnown = true
	row.UsageIncomplete = false
	if err := d.InsertLLMUsage(&row); err != nil {
		t.Fatal(err)
	}
	if err := d.InsertLLMUsage(&row); err != nil {
		t.Fatal(err)
	}
	used, reserved, estimated, err = d.TaskTokenBudgetUsage(id)
	if err != nil || used != 180 || reserved != 0 || estimated != 0 {
		t.Fatalf("complete reconciliation: %d %d %d %v", used, reserved, estimated, err)
	}
}

func TestVerifiedMethodsExcludeCandidatesAndStaleProof(t *testing.T) {
	d, task := reportTestTask(t)
	store := d.Exploration(task.ExplorationID)
	fid, err := d.AddFinding(task.ID, 0, "access_control", "fixture", "low", "local controlled result", "fixture evidence", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteFinding(fid)
	items, err := store.VerifiedMethods(t.Context(), "")
	if err != nil || len(items) != 0 {
		t.Fatalf("candidate promoted to reusable proof: %v %+v", err, items)
	}
	attempt, _, err := d.BeginVerification(t.Context(), fid, 0, "method-fixture", "controlled_marker", "test", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.FinishVerification(t.Context(), attempt.ID, VerificationDecision{Outcome: "supported", Assurance: "semantic_verified", Reason: "local verifier fixture"}); err != nil {
		t.Fatal(err)
	}
	items, err = store.VerifiedMethods(t.Context(), "access_control")
	if err != nil || len(items) != 1 || items[0].AttemptID != attempt.ID {
		t.Fatalf("verified method missing provenance: %v %+v", err, items)
	}
	if _, err := d.Exec(`UPDATE findings SET evidence='changed evidence' WHERE id=$1`, fid); err != nil {
		t.Fatal(err)
	}
	items, err = store.VerifiedMethods(t.Context(), "")
	if err != nil || len(items) != 0 {
		t.Fatalf("stale proof reused: %v %+v", err, items)
	}
}

func TestLegacyArchiveRestoreLLMUsageWithoutBudgetColumns(t *testing.T) {
	d, task := reportTestTask(t)
	tx, err := d.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	legacyRaw := json.RawMessage(fmt.Sprintf(`[{"id":999999,"ts":"2026-11-28T00:00:00Z","task_id":%q,"exploration_id":%d,"worker":"worker","model":"legacy-model","profile_name":"default","latency_ms":120,"input_tokens":500,"output_tokens":60,"cache_read":100,"cache_write":0,"status":"ok"}]`, fmt.Sprint(task.ID), task.ExplorationID))
	if err := insertArchiveRows(tx, "llm_usage", legacyRaw); err != nil {
		t.Fatalf("restoring pre-upgrade llm_usage archive row failed: %v", err)
	}
}
