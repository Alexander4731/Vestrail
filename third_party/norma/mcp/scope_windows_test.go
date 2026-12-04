//go:build windows

package mcp

import (
	"errors"
	"golang.org/x/sys/windows"
	"os"
	"os/exec"
	"testing"
)

func TestSuspendedStartCleanup(t *testing.T) {
	for _, stage := range []string{"assign", "resume"} {
		t.Run(stage, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestStdioFixture$")
			cmd.Env, _ = pluginEnvironment(map[string]string{"MCP_FIXTURE_MODE": "idle"})
			injected := errors.New("simulated " + stage + " failure")
			var exited func() bool
			var job windows.Handle
			scope, err := startWindowsScoped(cmd, func(h windows.Handle, pid uint32) error {
				exited = observeProcess(t, int(pid))
				job = h
				if stage == "assign" {
					return injected
				}
				return assignToJob(h, pid)
			}, func(uint32) error { return injected })
			if scope != nil || !errors.Is(err, injected) || exited == nil || !exited() {
				t.Fatalf("failure not reported or suspended process still alive: %v", err)
			}
			if _, err := (&processScope{job: job}).empty(); !errors.Is(err, windows.ERROR_INVALID_HANDLE) {
				t.Fatalf("private job handle not closed: %v", err)
			}
		})
	}
}

func observeProcess(t *testing.T, pid int) func() bool {
	t.Helper()
	h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { windows.CloseHandle(h) })
	return func() bool {
		result, err := windows.WaitForSingleObject(h, 0)
		if err != nil {
			t.Fatal(err)
		}
		return result == windows.WAIT_OBJECT_0
	}
}
