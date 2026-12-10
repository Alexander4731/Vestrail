package agent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Alexander4731/Vestrail/kernel"
	actool "github.com/Autumn-27/norma/tool"
)

func TestCaptureRunScriptOutputPreservesBatchCoverageAndRawArchive(t *testing.T) {
	var raw strings.Builder
	for i := int64(1); i <= 500; i++ {
		batch := kernel.EvidenceBatch{Schema: kernel.BatchSchemaV1, BatchKey: fmt.Sprint(i), Scope: "fixture ports 1-500", Target: "example.test", Method: "tcp", RangeStart: i, RangeEnd: i, Attempted: 1, UniqueCovered: 1, Valid: true, PreconditionOK: true}
		data, err := json.Marshal(batch)
		if err != nil {
			t.Fatal(err)
		}
		raw.Write(data)
		raw.WriteByte('\n')
	}
	dir := t.TempDir()
	path, archiveDir := filepath.Join(dir, "task.log"), filepath.Join(dir, "archive")
	if err := os.WriteFile(path, []byte(raw.String()), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := captureRunScriptOutput(&actool.ToolContext{OutputDir: archiveDir}, path, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) > 32000 || !strings.Contains(got, "<persisted-output>") {
		t.Fatalf("invalid preview: %d bytes", len(got))
	}
	firstLine, _, _ := strings.Cut(got, "\n")
	var summary kernel.EvidenceBatch
	if err := json.Unmarshal([]byte(firstLine), &summary); err != nil {
		t.Fatalf("machine-readable summary lost: %v; output=%q", err, got)
	}
	if summary.RangeStart != 1 || summary.RangeEnd != 500 || summary.UniqueCovered != 500 {
		t.Fatalf("coverage lost: %+v", summary)
	}
	entries, err := os.ReadDir(archiveDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("archives=%v err=%v", entries, err)
	}
	archived, err := os.ReadFile(filepath.Join(archiveDir, entries[0].Name()))
	if err != nil || string(archived) != raw.String() {
		t.Fatalf("raw archive mismatch: %v", err)
	}
	original, err := os.ReadFile(path)
	if err != nil || string(original) != raw.String() {
		t.Fatalf("source changed: %v", err)
	}
}

func TestCaptureRunScriptOutputBoundsOversizedUnterminatedOutput(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(fmt.Sprint(compact), func(t *testing.T) {
			dir := t.TempDir()
			path, archiveDir := filepath.Join(dir, "task.log"), filepath.Join(dir, "archive")
			raw := "start-" + strings.Repeat("x", 4<<20) + "-end"
			if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			got, err := captureRunScriptOutput(&actool.ToolContext{OutputDir: archiveDir}, path, compact)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) > 32000 || !strings.HasPrefix(got, "start-") || !strings.Contains(got, "-end") {
				t.Fatalf("unbounded/missing preview: %d bytes", len(got))
			}
			entries, err := os.ReadDir(archiveDir)
			if err != nil || len(entries) != 1 {
				t.Fatalf("archives=%v err=%v", entries, err)
			}
			archived, err := os.ReadFile(filepath.Join(archiveDir, entries[0].Name()))
			if err != nil || string(archived) != raw {
				t.Fatalf("raw archive mismatch: %v", err)
			}
		})
	}
}
