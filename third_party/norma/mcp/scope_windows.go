//go:build windows

package mcp

import (
	"errors"
	"fmt"
	"os/exec"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

type processScope struct {
	job     windows.Handle
	members []windows.Handle
}

// Start suspended: no plugin instructions can run or create descendants before
// assignment to the private, non-breakaway job. Fail closed on assignment errors.
func startScoped(cmd *exec.Cmd) (*processScope, error) {
	return startWindowsScoped(cmd, assignToJob, resumePrimaryThread)
}

func startWindowsScoped(cmd *exec.Cmd, assign func(windows.Handle, uint32) error, resume func(uint32) error) (*processScope, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, err
	}
	scope := &processScope{job: job}
	var limits windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	_, err = windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits)))
	if err != nil {
		return nil, errors.Join(err, scope.release())
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_SUSPENDED, HideWindow: true}
	if err = cmd.Start(); err != nil {
		return nil, errors.Join(err, scope.release())
	}
	pid := uint32(cmd.Process.Pid)
	if err = assign(job, pid); err == nil {
		err = resume(pid)
	}
	if err != nil {
		killErr := cmd.Process.Kill()
		releaseErr := scope.release()
		waited := make(chan error, 1)
		go func() { waited <- cmd.Wait() }()
		select {
		case waitErr := <-waited:
			var exit *exec.ExitError
			if errors.As(waitErr, &exit) {
				waitErr = nil
			}
			return nil, errors.Join(err, killErr, releaseErr, waitErr)
		case <-time.After(closeBudget):
			return nil, errors.Join(err, killErr, releaseErr, fmt.Errorf("mcp process %d: exit not confirmed", cmd.Process.Pid))
		}
	}
	return scope, nil
}

func assignToJob(job windows.Handle, pid uint32) error {
	proc, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, pid)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(proc)
	return windows.AssignProcessToJobObject(job, proc)
}

func resumePrimaryThread(pid uint32) error {
	// os/exec closes the primary thread handle. The suspended process has
	// only its initial thread; reopen that thread using documented Win32 APIs.
	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(snapshot)
	var entry windows.ThreadEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	for err = windows.Thread32First(snapshot, &entry); err == nil; err = windows.Thread32Next(snapshot, &entry) {
		if entry.OwnerProcessID == pid {
			thread, err := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, entry.ThreadID)
			if err != nil {
				return err
			}
			defer windows.CloseHandle(thread)
			_, err = windows.ResumeThread(thread)
			return err
		}
	}
	return fmt.Errorf("mcp: primary thread not found: %w", err)
}

const forcedExitCode = 0x4d43

// The active count may reach zero before the last process object is signaled.
// Pin wait-only handles to members already in our private job at shutdown;
// those handles are never used to terminate a process.
func (s *processScope) observeMembers(deadline time.Time) error {
	for capacity := 8; capacity <= 32768 && time.Now().Before(deadline); capacity *= 2 {
		// JOBOBJECT_BASIC_PROCESS_ID_LIST: two DWORDs, then ULONG_PTR ids.
		storage := make([]uintptr, 8/int(unsafe.Sizeof(uintptr(0)))+capacity)
		p := unsafe.Pointer(&storage[0])
		err := windows.QueryInformationJobObject(s.job, windows.JobObjectBasicProcessIdList,
			uintptr(p), uint32(len(storage))*uint32(unsafe.Sizeof(uintptr(0))), nil)
		if errors.Is(err, windows.ERROR_MORE_DATA) {
			continue
		}
		if err != nil {
			return err
		}
		count := *(*uint32)(unsafe.Add(p, 4))
		if uint64(count) > uint64(capacity) {
			return errors.New("mcp: invalid private job member count")
		}
		for _, pid := range unsafe.Slice((*uintptr)(unsafe.Add(p, 8)), count) {
			if time.Now().After(deadline) {
				return errors.New("mcp: job member observation timed out")
			}
			handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
			if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
				continue
			} // already exited
			if err != nil {
				return fmt.Errorf("mcp job member %d: observe: %w", pid, err)
			}
			s.members = append(s.members, handle)
		}
		return nil
	}
	return errors.New("mcp: unable to enumerate private job within shutdown limits")
}

func (s *processScope) terminate() error { return windows.TerminateJobObject(s.job, forcedExitCode) }

func (s *processScope) empty() (bool, error) {
	// JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, as specified by winnt.h.
	var counts struct {
		UserTime, KernelTime, PeriodUserTime, PeriodKernelTime           int64
		PageFaults, TotalProcesses, ActiveProcesses, TerminatedProcesses uint32
	}
	err := windows.QueryInformationJobObject(s.job, windows.JobObjectBasicAccountingInformation,
		uintptr(unsafe.Pointer(&counts)), uint32(unsafe.Sizeof(counts)), nil)
	if err != nil || counts.ActiveProcesses != 0 {
		return false, err
	}
	for _, h := range s.members {
		state, err := windows.WaitForSingleObject(h, 0)
		if err != nil || state != windows.WAIT_OBJECT_0 {
			return false, err
		}
	}
	return true, nil
}

func (s *processScope) release() error {
	err := windows.CloseHandle(s.job)
	for _, h := range s.members {
		err = errors.Join(err, windows.CloseHandle(h))
	}
	return err
}

func expectedForcedExit(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == forcedExitCode
}
