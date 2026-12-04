//go:build !windows

package mcp

import (
	"errors"
	"syscall"
	"testing"
)

func observeProcess(t *testing.T, pid int) func() bool {
	t.Helper()
	return func() bool {
		err := syscall.Kill(pid, 0)
		if err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Fatal(err)
		}
		return errors.Is(err, syscall.ESRCH)
	}
}
