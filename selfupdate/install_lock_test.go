package selfupdate

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestInstallLock(t *testing.T) {
	const fixture = "VESTRAIL_TEST_INSTALL_LOCK"
	if dir := os.Getenv(fixture); dir != "" {
		lock, err := AcquireInstallLock(dir)
		if errors.Is(err, ErrInstallLockHeld) {
			os.Exit(78)
		}
		if err != nil {
			t.Fatal(err)
		}
		lock.Close()
		return
	}
	dir := t.TempDir()
	lock, err := AcquireInstallLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.Close() })
	try := func() error {
		child := exec.Command(os.Args[0], "-test.run=^TestInstallLock$")
		child.Env = append(os.Environ(), fixture+"="+dir)
		return child.Run()
	}
	var rejected *exec.ExitError
	if err := try(); !errors.As(err, &rejected) || rejected.ExitCode() != 78 {
		t.Fatalf("second process was not excluded: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	if err := try(); err != nil {
		t.Fatalf("lock was not released: %v", err)
	}
}

func TestRollbackRecoveryRestoresMissingLaunchPath(t *testing.T) {
	p := pathsForExecutable(filepath.Join(t.TempDir(), "vestrail"))
	if err := os.WriteFile(p.Old, []byte("old"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeMarker(p.Marker, marker{RollbackPending: true}); err != nil {
		t.Fatal(err)
	}
	if err := RecoverLaunchPath(p.Current); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(p.Current); err != nil || string(data) != "old" {
		t.Fatalf("restored executable: %q %v", data, err)
	}
	if err := RecoverLaunchPath(p.Current); err != nil {
		t.Fatal(err)
	}
}
