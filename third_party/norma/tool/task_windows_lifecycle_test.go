//go:build windows

package tool

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestWindowsTaskFixture(t *testing.T) {
	mode := os.Getenv("NORMA_TASK_FIXTURE")
	if mode == "" {
		return
	}
	marker := os.Getenv("NORMA_TASK_MARKER")
	switch mode {
	case "marker":
		if err := os.WriteFile(marker, []byte("ran"), 0o600); err != nil {
			os.Exit(21)
		}
	case "idle":
		time.Sleep(30 * time.Second)
	case "descendant", "breakaway":
		child := exec.Command(os.Args[0], "-test.run=^TestWindowsTaskFixture$")
		child.Env = append(os.Environ(), "NORMA_TASK_FIXTURE=idle")
		if mode == "breakaway" {
			child.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_BREAKAWAY_FROM_JOB}
		}
		err := child.Start()
		if mode == "breakaway" {
			if !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
				if err == nil {
					_ = child.Process.Kill()
					_ = child.Wait()
				}
				os.Exit(22)
			}
		} else {
			if err != nil {
				os.Exit(23)
			}
			if err := os.WriteFile(marker, []byte(strconv.Itoa(child.Process.Pid)), 0o600); err != nil {
				os.Exit(24)
			}
		}
	}
	os.Exit(0)
}

func taskFixtureCommand(mode, marker string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestWindowsTaskFixture$")
	cmd.Env = append(os.Environ(), "NORMA_TASK_FIXTURE="+mode, "NORMA_TASK_MARKER="+marker)
	return cmd
}

func TestWindowsTaskContainedBeforeFirstInstruction(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "started")
	cmd := taskFixtureCommand("marker", marker)
	assigned, resumed := false, false
	tree, err := startWindowsTaskProcess(cmd, func(job windows.Handle, pid uint32) error {
		if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
			t.Error("fixture ran before job assignment")
		}
		assigned = true
		return assignTaskJob(job, pid)
	}, func(pid uint32) error {
		if !assigned {
			t.Error("resumed before assignment")
		}
		if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
			t.Error("fixture ran while suspended")
		}
		resumed = true
		return resumeTaskThread(pid)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tree.release()
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(marker); err != nil || string(raw) != "ran" || !resumed {
		t.Fatalf("fixture did not run after containment: %q %v", raw, err)
	}
}

func TestWindowsTaskSetupFailureRunsNoInstructions(t *testing.T) {
	for _, stage := range []string{"assign", "resume"} {
		t.Run(stage, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "must-not-exist")
			cmd := taskFixtureCommand("marker", marker)
			injected := errors.New("injected " + stage + " failure")
			var process windows.Handle
			var job windows.Handle
			tree, err := startWindowsTaskProcess(cmd, func(handle windows.Handle, pid uint32) error {
				job = handle
				var err error
				process, err = windows.OpenProcess(windows.SYNCHRONIZE, false, pid)
				if err != nil {
					t.Fatal(err)
				}
				if stage == "assign" {
					return injected
				}
				return assignTaskJob(handle, pid)
			}, func(uint32) error { return injected })
			defer windows.CloseHandle(process)
			if tree != nil || !errors.Is(err, injected) {
				t.Fatalf("setup failure not propagated: %v", err)
			}
			state, err := windows.WaitForSingleObject(process, 0)
			if err != nil || state != windows.WAIT_OBJECT_0 {
				t.Fatalf("suspended fixture survived: %d %v", state, err)
			}
			var limits windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
			err = windows.QueryInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
				uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits)), nil)
			if !errors.Is(err, windows.ERROR_INVALID_HANDLE) {
				t.Fatalf("job handle leaked: %v", err)
			}
			if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("failed launch executed fixture")
			}
		})
	}
}

func TestWindowsTaskJobPreventsBreakaway(t *testing.T) {
	cmd := taskFixtureCommand("breakaway", "")
	tree, err := startTaskProcess(cmd)
	if err != nil {
		t.Fatal(err)
	}
	defer tree.release()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("breakaway was not denied: %v", err)
	}
}

func TestWindowsTaskJobClosesDescendantsAfterParentExit(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "child.pid")
	cmd := taskFixtureCommand("descendant", marker)
	tree, err := startTaskProcess(cmd)
	if err != nil {
		t.Fatal(err)
	}
	defer tree.release()
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	child, err := windows.OpenProcess(windows.SYNCHRONIZE|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(child)
	defer windows.TerminateProcess(child, 1)
	tree.release()
	state, err := windows.WaitForSingleObject(child, 3000)
	if err != nil || state != windows.WAIT_OBJECT_0 {
		t.Fatalf("descendant survived job close: state=%d err=%v", state, err)
	}
}
