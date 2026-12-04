//go:build windows

package tool

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

func TestSynchronousBashCancellationStopsOwnedWindowsChild(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	command := fmt.Sprintf(`$child=Start-Process -FilePath (Get-Process -Id $PID).Path -ArgumentList '-NoProfile -Command Start-Sleep -Seconds 30' -WindowStyle Hidden -PassThru; [IO.File]::WriteAllText('%s',[string]$child.Id); Wait-Process -Id $child.Id`, strings.ReplaceAll(pidFile, "'", "''"))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan Result, 1)
	go func() { result, _ := runBashSync(ctx, nil, command, 10*time.Second); done <- result }()
	var pid int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		raw, _ := os.ReadFile(pidFile)
		pid, _ = strconv.Atoi(string(raw))
		if pid > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("controlled child did not start")
	}
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(handle)
	// This pinned handle belongs only to our fixture, never a PID-reused process.
	defer windows.TerminateProcess(handle, 1)
	cancel()
	select {
	case result := <-done:
		if !result.IsError || !strings.Contains(result.Flatten(), "context canceled") {
			t.Fatal("canceled command was reported successful", result.Flatten())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("synchronous cancellation did not finish")
	}
	state, err := windows.WaitForSingleObject(handle, 1000)
	if err != nil || state != windows.WAIT_OBJECT_0 {
		t.Fatalf("owned child survived cancellation: state=%d error=%v", state, err)
	}
}
