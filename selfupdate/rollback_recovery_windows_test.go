package selfupdate

import (
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

func TestRollbackRetainsCurrentWhileBackupIsBusy(t *testing.T) {
	p := testPaths(t)
	for path, data := range map[string]string{p.Current: "new", p.Old: "old"} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	m := marker{From: "1.2.3", To: "1.2.4", Attempts: maxAttempts}
	name, err := windows.UTF16PtrFromString(p.Old)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if handle != 0 {
			windows.CloseHandle(handle)
		}
	})
	if action, state := confirmOrRollback(p, m); action != Continue || state.Detail == "" {
		t.Fatalf("unexpected rollback state: %v %+v", action, state)
	}
	if got := readAll(t, p.Current); got != "new" {
		t.Fatalf("current executable: %q", got)
	}
	confirmBoot(p, nil)
	m, ok := readMarker(p.Marker)
	if !ok || !m.RollbackPending {
		t.Fatal("lost pending rollback marker")
	}
	if err := windows.CloseHandle(handle); err != nil {
		t.Fatal(err)
	}
	handle = 0
	if action, state := confirmOrRollback(p, m); action != Restart || !state.RolledBack {
		t.Fatalf("retry did not roll back: %v %+v", action, state)
	}
	if got := readAll(t, p.Current); got != "old" {
		t.Fatalf("retry installed %q", got)
	}
	if state := readBootResult(p); !state.RolledBack || state.Target != "1.2.4" {
		t.Fatalf("rollback outcome lost across restart: %+v", state)
	}
}
