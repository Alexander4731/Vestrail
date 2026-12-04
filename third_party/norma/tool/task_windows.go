//go:build windows

package tool

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// A job belongs to this launch, never a PID-indexed registry. Serialize close
// with terminate so an OS-reused handle cannot be operated on.
type taskProcessTree struct {
	mu  sync.Mutex
	job windows.Handle
}

func startTaskProcess(cmd *exec.Cmd) (*taskProcessTree, error) {
	return startWindowsTaskProcess(cmd, assignTaskJob, resumeTaskThread)
}

func startWindowsTaskProcess(cmd *exec.Cmd, assign func(windows.Handle, uint32) error, resume func(uint32) error) (*taskProcessTree, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, fmt.Errorf("create task job: %w", err)
	}
	tree := &taskProcessTree{job: job}
	var limits windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	// Children must inherit this job, including requests to break away.
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	_, err = windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits)))
	if err != nil {
		tree.release()
		return nil, fmt.Errorf("configure task job: %w", err)
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_SUSPENDED | windows.CREATE_NEW_PROCESS_GROUP
	if err = cmd.Start(); err != nil {
		tree.release()
		return nil, err
	}
	pid := uint32(cmd.Process.Pid)
	if err = assign(job, pid); err == nil {
		err = resume(pid)
	}
	if err != nil {
		// Kill through os.Process's retained handle, never through a later PID lookup.
		killErr := cmd.Process.Kill()
		tree.release()
		waitErr := cmd.Wait()
		var exit *exec.ExitError
		if errors.As(waitErr, &exit) {
			waitErr = nil
		}
		return nil, errors.Join(fmt.Errorf("contain task before execution: %w", err), killErr, waitErr)
	}
	return tree, nil
}

func assignTaskJob(job windows.Handle, pid uint32) error {
	process, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, pid)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(process)
	return windows.AssignProcessToJobObject(job, process)
}

func resumeTaskThread(pid uint32) error {
	// os/exec closes the primary thread handle. Before resume this launch has
	// only its initial thread; reopen it through the documented snapshot API.
	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(snapshot)
	entry := windows.ThreadEntry32{Size: uint32(unsafe.Sizeof(windows.ThreadEntry32{}))}
	for err = windows.Thread32First(snapshot, &entry); err == nil; err = windows.Thread32Next(snapshot, &entry) {
		if entry.OwnerProcessID != pid {
			continue
		}
		thread, err := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, entry.ThreadID)
		if err != nil {
			return err
		}
		defer windows.CloseHandle(thread)
		_, err = windows.ResumeThread(thread)
		return err
	}
	return fmt.Errorf("task primary thread %d not found: %w", pid, err)
}

func (p *taskProcessTree) release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.job != 0 {
		_ = windows.CloseHandle(p.job)
		p.job = 0
	}
}

func (p *taskProcessTree) kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.job != 0 {
		_ = windows.TerminateJobObject(p.job, 1)
	}
}

// Windows PTYs are unsupported. Managed tasks always use their private job.
func treeKill(p *os.Process) { _ = p.Kill() }
