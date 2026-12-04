package tool

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCaptureFilePreservesUTF8AndRawArchive(t *testing.T) {
	for _, limit := range []int{1, 2, 5, 100} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			dir := t.TempDir()
			raw := "\x1b[32m" + strings.Repeat("中文🙂", 30) + "\x1b[0m\r\n结束"
			path := filepath.Join(t.TempDir(), "source.txt")
			if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			preview, err := captureFile(&ToolContext{OutputDir: dir, MaxOutputChars: limit}, path)
			if err != nil || !utf8.ValidString(preview) || !strings.Contains(preview, "<persisted-output>") {
				t.Fatalf("UTF-8 preview=%q error=%v", preview, err)
			}
			files, _ := filepath.Glob(filepath.Join(dir, "output-*.txt"))
			if len(files) != 1 {
				t.Fatal(files)
			}
			stored, err := os.ReadFile(files[0])
			if err != nil || string(stored) != raw {
				t.Fatal("raw archive lost bytes", err)
			}
			plain, err := captureFile(&ToolContext{MaxOutputChars: limit}, path)
			if err != nil || plain != Capture(&ToolContext{MaxOutputChars: limit}, raw) {
				t.Fatal("unarchived output changed existing truncation behavior", err)
			}
		})
	}
}

func TestCaptureFileArchiveFailureDoesNotClaimSuccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raw.txt")
	if err := os.WriteFile(path, []byte(strings.Repeat("first\rfinal", 100)), 0600); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(t.TempDir(), "blocking-file")
	if err := os.WriteFile(blocked, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	preview, err := captureFile(&ToolContext{OutputDir: blocked, MaxOutputChars: 50}, path)
	if err == nil || strings.Contains(preview, "<persisted-output>") || !strings.Contains(preview, "\r") {
		t.Fatalf("failed archive pretended to succeed or removed raw bytes: %q %v", preview, err)
	}
}
