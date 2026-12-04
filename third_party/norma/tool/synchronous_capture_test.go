package tool

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func synchronousOutputCommand(size int) string {
	if runtime.GOOS == "windows" {
		return `[Console]::Out.Write('test-head' + ('x' * ` + strconv.Itoa(size) + `) + 'test-tail')`
	}
	return `printf test-head; head -c ` + strconv.Itoa(size) + ` /dev/zero | tr '\0' x; printf test-tail`
}

func TestSynchronousBashPreservesOutputAndExitCode(t *testing.T) {
	for _, code := range []int{0, 7} {
		command := "echo test-output; exit " + strconv.Itoa(code)
		result, err := runBashSync(t.Context(), &ToolContext{WorkingDir: t.TempDir()}, command, 5*time.Second)
		if err != nil || result.IsError != (code != 0) || !strings.Contains(result.Flatten(), "test-output") {
			t.Fatalf("exit %d output=%q error=%v", code, result.Flatten(), err)
		}
		if code != 0 && !strings.Contains(result.Flatten(), "[exit code 7]") {
			t.Fatalf("exit code lost: %q", result.Flatten())
		}
	}
}

func TestSynchronousBashArchivesFullLargeOutput(t *testing.T) {
	dir := t.TempDir()
	result, err := runBashSync(t.Context(), &ToolContext{OutputDir: dir, MaxOutputChars: 1024}, synchronousOutputCommand(65536), 5*time.Second)
	if err != nil || result.IsError || !strings.Contains(result.Flatten(), "test-head") || !strings.Contains(result.Flatten(), "test-tail") || !strings.Contains(result.Flatten(), "<persisted-output>") {
		t.Fatalf("large output preview=%q error=%v", result.Flatten(), err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "output-*.txt"))
	if err != nil || len(files) != 1 {
		t.Fatalf("archive files=%v error=%v", files, err)
	}
	raw, err := os.ReadFile(files[0])
	if err != nil || len(raw) != 65554 || !strings.HasPrefix(string(raw), "test-head") || !strings.HasSuffix(string(raw), "test-tail") {
		t.Fatalf("raw archive incomplete: bytes=%d error=%v", len(raw), err)
	}
}

func TestSynchronousBashTimeoutIsAnError(t *testing.T) {
	command := "sleep 5"
	if runtime.GOOS == "windows" {
		command = "Start-Sleep -Seconds 5"
	}
	result, err := runBashSync(t.Context(), nil, command, 80*time.Millisecond)
	if err != nil || !result.IsError || !strings.Contains(result.Flatten(), "command timed out") {
		t.Fatalf("timeout output=%q error=%v", result.Flatten(), err)
	}
}

func TestSynchronousBashKeepsWorkingDirectoryEnvironmentAndStderr(t *testing.T) {
	directory := t.TempDir()
	command := `printf '%s\n' "$TEST_SYNC_MARKER"; pwd; printf test-stderr >&2`
	if runtime.GOOS == "windows" {
		command = `Write-Output $env:TEST_SYNC_MARKER; Write-Output (Get-Location).Path; [Console]::Error.WriteLine('test-stderr')`
	}
	result, err := runBashSync(t.Context(), &ToolContext{WorkingDir: directory, Env: []string{"TEST_SYNC_MARKER=test-env"}}, command, 5*time.Second)
	if err != nil || result.IsError || !strings.Contains(result.Flatten(), directory) || !strings.Contains(result.Flatten(), "test-env") || !strings.Contains(result.Flatten(), "test-stderr") {
		t.Fatalf("cwd/environment/combined stderr changed: %q error=%v", result.Flatten(), err)
	}
}

func TestSynchronousBashShortArchiveFailureIsAnError(t *testing.T) {
	blockingFile := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blockingFile, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	counter := filepath.Join(t.TempDir(), "execution-count.txt")
	command := `printf 'executed\n' >> '` + strings.ReplaceAll(counter, "'", "'\"'\"'") + `'; printf '\033[32mtest\033[0m'`
	if runtime.GOOS == "windows" {
		command = `[IO.File]::AppendAllText('` + strings.ReplaceAll(counter, "'", "''") + `', "executed` + "`n" + `"); [Console]::Out.Write([string][char]27 + '[32mtest' + [string][char]27 + '[0m')`
	}
	result, err := runBashSync(t.Context(), &ToolContext{OutputDir: blockingFile, MaxOutputChars: 1024}, command, 5*time.Second)
	if err != nil || !result.IsError || !strings.Contains(result.Flatten(), "[output-archive-failed]") || !strings.Contains(result.Flatten(), "command exit code 0") {
		t.Fatalf("short-output archive failure was reported successful: %q error=%v", result.Flatten(), err)
	}
	count, err := os.ReadFile(counter)
	if err != nil || string(count) != "executed\n" {
		t.Fatalf("archive failure retried a command or lost its actual execution: %q %v", count, err)
	}
}

func TestUnconfirmedSyncExitDoesNotPromiseRetention(t *testing.T) {
	notice := fmt.Sprintf(unconfirmedSyncOutputNotice, "test-temporary-output")
	if strings.Contains(notice, "retained at") || !strings.Contains(notice, "temporary") || !strings.Contains(notice, "removed by later cleanup") {
		t.Fatal("unconfirmed exit promised a surviving output archive", notice)
	}
}

func BenchmarkSynchronousBashSmallOutput(b *testing.B) {
	for b.Loop() {
		result, err := runBashSync(context.Background(), nil, "echo test-output", 5*time.Second)
		if err != nil || result.IsError {
			b.Fatal(result.Flatten(), err)
		}
	}
}

func BenchmarkSynchronousBashLargeOutput(b *testing.B) {
	command := synchronousOutputCommand(8 << 20)
	for b.Loop() {
		result, err := runBashSync(context.Background(), nil, command, 10*time.Second)
		if err != nil || result.IsError {
			b.Fatal(result.Flatten(), err)
		}
	}
}
