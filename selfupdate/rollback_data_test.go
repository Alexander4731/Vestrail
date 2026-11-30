package selfupdate

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRollbackDataChecksVersionAndUnfinishedJournal(t *testing.T) {
	dir := t.TempDir()
	floor := func() (string, error) { return "1.2.3", nil }
	for _, old := range []string{"1.2.2", ""} {
		if err := CheckRollbackData(dir, old, floor); !errors.Is(err, ErrRollbackData) {
			t.Fatalf("rollback target %q was accepted: %v", old, err)
		}
	}
	if err := CheckRollbackData(dir, "v1.2.3", floor); err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(dir, ".delete-staging", "task-1-fixture")
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "journal.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckRollbackData(dir, "1.2.4", floor); !errors.Is(err, ErrRollbackData) {
		t.Fatalf("unfinished journal did not stop rollback: %v", err)
	}
}
