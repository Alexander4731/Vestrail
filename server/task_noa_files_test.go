package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestTaskArchiveNOAHardDeletion(t *testing.T) {
	root := t.TempDir()
	current := filepath.Join(root, "noa", "exp7-worker-i23")
	neighbor := filepath.Join(root, "noa", "exp73-main")
	for _, path := range []string{current, neighbor} {
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	stage, err := stageTaskFiles(root, "42", 7)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(stage.stageDir, "journal.json"))
	if err != nil {
		t.Fatal(err)
	}
	var journal taskFileDeleteJournal
	if err := json.Unmarshal(raw, &journal); err != nil || !validTaskFileDeleteJournal(root, stage.stageDir, journal) {
		t.Fatalf("NOA journal was rejected: %v", err)
	}
	if _, err := os.Stat(current); !os.IsNotExist(err) {
		t.Fatalf("task's NOA was not staged: %v", err)
	}
	if err := stage.rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(current); err != nil {
		t.Fatal(err)
	}
	stage, err = stageTaskFiles(root, "42", 7)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(current); !os.IsNotExist(err) {
		t.Fatalf("NOA was not removed: %v", err)
	}
	if _, err := os.Stat(neighbor); err != nil {
		t.Fatalf("adjacent exploration was affected: %v", err)
	}
}
