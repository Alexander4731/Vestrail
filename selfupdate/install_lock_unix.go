//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package selfupdate

import (
	"errors"
	"os"
	"syscall"
)

func lockInstallFile(file *os.File) error {
	err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return ErrInstallLockHeld
	}
	return err
}
