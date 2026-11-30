package selfupdate

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

func lockInstallFile(file *os.File) error {
	var at windows.Overlapped
	err := windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &at)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return ErrInstallLockHeld
	}
	return err
}
