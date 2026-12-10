package tool

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCaptureFilePreviewArchivesRawNotDisplay(t *testing.T) {
	for _, raw := range []string{"raw\n", strings.Repeat("raw-output\n", 10000)} {
		t.Run(strings.TrimSpace(raw[:min(len(raw), 3)]), func(t *testing.T) {
			dir := t.TempDir()
			source, display := filepath.Join(dir, "raw.txt"), filepath.Join(dir, "display.txt")
			archiveDir := filepath.Join(dir, "archive")
			if err := os.WriteFile(source, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			const summary = "machine-readable summary\n"
			if err := os.WriteFile(display, []byte(summary), 0600); err != nil {
				t.Fatal(err)
			}
			got, err := CaptureFilePreview(&ToolContext{OutputDir: archiveDir}, source, display)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(got, summary) || !strings.Contains(got, "<persisted-output>") {
				t.Fatalf("preview=%q", got)
			}
			files, err := os.ReadDir(archiveDir)
			if err != nil || len(files) != 1 {
				t.Fatalf("archives=%v err=%v", files, err)
			}
			archived, err := os.ReadFile(filepath.Join(archiveDir, files[0].Name()))
			if err != nil || string(archived) != raw {
				t.Fatalf("raw archive mismatch, err=%v", err)
			}
		})
	}
}
func TestCaptureFilePreviewBoundsDisplayWithoutArchive(t *testing.T) {
	dir := t.TempDir()
	source, display := filepath.Join(dir, "raw.txt"), filepath.Join(dir, "display.txt")
	if err := os.WriteFile(source, []byte("raw"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(display, []byte(strings.Repeat("x", maxOut(nil)*4)), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := CaptureFilePreview(nil, source, display)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) > maxOut(nil)+256 || !strings.Contains(got, "truncated") {
		t.Fatalf("unbounded preview: %d bytes", len(got))
	}
}
