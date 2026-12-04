//go:build !windows

package mcp

import (
	"errors"
	"os/exec"
	"syscall"
	"time"
)

type processScope struct{ pgid int }

func startScoped(cmd *exec.Cmd) (*processScope, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &processScope{pgid: cmd.Process.Pid}, nil
}

func (s *processScope) terminate() error {
	err := syscall.Kill(-s.pgid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func (s *processScope) empty() (bool, error) {
	err := syscall.Kill(-s.pgid, 0)
	if errors.Is(err, syscall.ESRCH) {
		return true, nil
	}
	return false, err
}

func (*processScope) release() error { return nil }

// Group disappearance covers every member; no per-process handle is needed.
func (*processScope) observeMembers(time.Time) error { return nil }

func expectedForcedExit(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL
}
