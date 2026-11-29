package db

import (
	"bytes"
	"testing"
)

func TestArchiveRestoresCoverageInheritanceAndDuplicateLinks(t *testing.T) {
	d, task := reportTestTask(t)
	s := d.Exploration(task.ExplorationID)
	p := coveragePlanFixture(t, d, task, 1)
	ledger, err := d.CoverageLedger(t.Context(), task.ID, p.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := s.AddNode(KindFact, map[string]any{"summary": "archived proof"}, 0, "confirmed", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.RecordMachineCoverageObservation(t.Context(), task.ID, ledger.Items[0].ID, "host:test", CoverageAttemptInput{RequestKey: "observed", Outcome: "reported_no_issue", Reason: "proof", EvidenceNodeID: evidence}); err != nil {
		t.Fatal(err)
	}
	ledger, err = d.CoverageLedger(t.Context(), task.ID, p.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	spec := ledger.Items[0].CoverageCheckSpec
	spec.InheritedAttemptID = ledger.Items[0].AttemptID
	_, err = d.CreateCoveragePlan(t.Context(), task.ID, "human:test", CoveragePlanInput{RequestKey: "inherit", PreviousPlanID: p.ID, Checks: []CoverageCheckSpec{spec}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := d.AddFinding(task.ID, 0, "fixture", "first", "low", "first", "proof", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := d.AddFinding(task.ID, 0, "fixture", "second", "low", "second", "proof", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Exec(`DELETE FROM notification_events WHERE finding_id=ANY($1)`, []int64{a, b})
	defer d.DeleteFindingsByTask(task.ID)
	if err = d.SetFindingDuplicate(t.Context(), a, b); err != nil {
		t.Fatal(err)
	}
	if err = d.SetPaused(task.ID, true); err != nil {
		t.Fatal(err)
	}
	archive, err := d.QueueTaskArchive(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.ClaimTaskArchiveJob(t.Context()); err != nil {
		t.Fatal(err)
	}
	var records bytes.Buffer
	snapshot, err := d.SnapshotTaskArchiveWithLLMRecords(task.ID, &records)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.CompleteTaskArchive(archive.ID, snapshot, "fixture.tar.zst", "abc", 100, 50); err != nil {
		t.Fatal(err)
	}
	if _, err = d.QueueTaskArchiveRestore(archive.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = d.ClaimTaskArchiveJob(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = d.RestoreTaskArchiveWithLLMRecords(archive.ID, snapshot, 0, bytes.NewReader(records.Bytes())); err != nil {
		t.Fatal(err)
	}
	ledger, err = d.CoverageLedger(t.Context(), task.ID, 0, 0)
	if err != nil || ledger.Completed != 1 || ledger.Items[0].InheritedAttemptID == nil {
		t.Fatal("inheritance lost", err)
	}
	f, err := d.GetFinding(a)
	if err != nil || f.DuplicateOf == nil || *f.DuplicateOf != b {
		t.Fatal("duplicate link lost", err)
	}
}
