//go:build windows

package tool

import (
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// createNewProcessGroup isolates the child from our console so it survives the
// per-turn context.
const (
	createNewProcessGroup          = 0x00000200 // CREATE_NEW_PROCESS_GROUP
	processTerminate               = 0x0001
	processSetQuota                = 0x0100
	jobObjectExtendedLimitInfo     = 9
	jobObjectLimitKillOnJobClose   = 0x00002000
	jobObjectLimitBreakawayOK      = 0x00000800
)

var (
	modkernel32                  = syscall.NewLazyDLL("kernel32.dll")
	procCreateJobObjectW         = modkernel32.NewProc("CreateJobObjectW")
	procSetInformationJobObject  = modkernel32.NewProc("SetInformationJobObject")
	procAssignProcessToJobObject = modkernel32.NewProc("AssignProcessToJobObject")
	procTerminateJobObject       = modkernel32.NewProc("TerminateJobObject")
	winJobs                      sync.Map // pid(int) -> syscall.Handle
)

type ioCounters struct {
	ReadOperationCount  uint64
	WriteOperationCount uint64
	OtherOperationCount uint64
	ReadTransferCount   uint64
	WriteTransferCount  uint64
	OtherTransferCount  uint64
}

type jobObjectBasicLimitInformation struct {
	PerProcessUserTimeLimit int64
	PerJobUserTimeLimit     int64
	LimitFlags              uint32
	MinimumWorkingSetSize   uintptr
	MaximumWorkingSetSize   uintptr
	ActiveProcessLimit      uint32
	Affinity                uintptr
	PriorityClass           uint32
	SchedulingClass         uint32
}

type jobObjectExtendedLimitInformation struct {
	BasicLimitInformation jobObjectBasicLimitInformation
	IoInfo                ioCounters
	ProcessMemoryLimit    uintptr
	JobMemoryLimit        uintptr
	PeakProcessMemoryUsed uintptr
	PeakJobMemoryUsed     uintptr
}

func setDetached(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= createNewProcessGroup
}

func attachProcessTree(p *os.Process) {
	if p == nil || p.Pid <= 0 {
		return
	}
	jobRaw, _, _ := procCreateJobObjectW.Call(0, 0)
	if jobRaw == 0 {
		return
	}
	job := syscall.Handle(jobRaw)
	var info jobObjectExtendedLimitInformation
	info.BasicLimitInformation.LimitFlags = jobObjectLimitKillOnJobClose | jobObjectLimitBreakawayOK
	ok, _, _ := procSetInformationJobObject.Call(
		uintptr(job),
		jobObjectExtendedLimitInfo,
		uintptr(unsafe.Pointer(&info)),
		unsafe.Sizeof(info),
	)
	if ok == 0 {
		_ = syscall.CloseHandle(job)
		return
	}
	procHandle, err := syscall.OpenProcess(processSetQuota|processTerminate, false, uint32(p.Pid))
	if err != nil {
		_ = syscall.CloseHandle(job)
		return
	}
	defer syscall.CloseHandle(procHandle)
	assigned, _, _ := procAssignProcessToJobObject.Call(uintptr(job), uintptr(procHandle))
	if assigned == 0 {
		_ = syscall.CloseHandle(job)
		return
	}
	winJobs.Store(p.Pid, job)
}

func releaseProcessTree(p *os.Process) {
	if p == nil {
		return
	}
	if v, ok := winJobs.LoadAndDelete(p.Pid); ok {
		job := v.(syscall.Handle)
		_ = syscall.CloseHandle(job)
	}
}

// treeKill terminates the entire Windows Job Object (or process tree via taskkill)
// and waits briefly for kernel handle release on child working directories.
func treeKill(p *os.Process) {
	if p == nil {
		return
	}
	if v, ok := winJobs.LoadAndDelete(p.Pid); ok {
		job := v.(syscall.Handle)
		_, _, _ = procTerminateJobObject.Call(uintptr(job), 1)
		_ = syscall.CloseHandle(job)
	}
	_ = exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(p.Pid)).Run()
	_ = p.Kill()
	time.Sleep(50 * time.Millisecond)
}
