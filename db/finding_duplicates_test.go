package db

import (
	"errors"
	"testing"
)

func TestFindingDuplicateLinkIsReversibleAndScoped(t *testing.T) {
	d, task := reportTestTask(t)
	a, err := d.AddFinding(task.ID, 0, "headers", "HSTS", "low", "https://fixture.invalid/ missing HSTS", "proof", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteFinding(a)
	b, err := d.AddFinding(task.ID, 0, "headers", "HSTS", "low", "https://fixture.invalid/ missing HSTS header", "proof", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteFinding(b)
	c, err := d.AddFinding(0, 0, "headers", "HSTS", "low", "same", "proof", "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteFinding(c)
	defer d.Exec(`DELETE FROM notification_events WHERE finding_id=ANY($1)`, []int64{a, b, c})
	d.SetFindingStatus(a, FindingConfirmed)
	for _, target := range []int64{a, c} {
		if err = d.SetFindingDuplicate(t.Context(), a, target); !errors.Is(err, ErrFindingDuplicate) {
			t.Fatal("invalid duplicate", err)
		}
	}
	if err = d.SetFindingDuplicate(t.Context(), a, b); err != nil {
		t.Fatal(err)
	}
	if err = d.SetFindingDuplicate(t.Context(), b, a); !errors.Is(err, ErrFindingDuplicate) {
		t.Fatal("cycle accepted", err)
	}
	counts, err := d.TaskFindingCounts(t.Context(), task.ID)
	if err != nil || counts.Registered != 2 || counts.Duplicates != 1 || counts.Unmarked != 1 {
		t.Fatal(counts, err)
	}
	if err = d.SetFindingDuplicate(t.Context(), a, 0); err != nil {
		t.Fatal(err)
	}
	f, err := d.GetFinding(a)
	if err != nil || f.DuplicateOf != nil || f.Status != FindingConfirmed {
		t.Fatal("unlink lost prior status", err)
	}
	candidates, err := d.FindingDuplicateCandidates(t.Context(), a)
	if err != nil || len(candidates) != 1 || candidates[0].ID != b {
		t.Fatal("candidate matching", candidates, err)
	}
}
