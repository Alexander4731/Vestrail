package agent

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestOperatorCredentialCannotCreateUnscopedSession(t *testing.T) {
	dir := t.TempDir()
	if err := ImportOperatorCredential(dir, 42, 1, "", map[string]string{"cookie": "fixture"}); err == nil {
		t.Fatal("unscoped operator credential accepted")
	}
	if _, err := os.Stat(taskCredentialPath(dir, 42)); !os.IsNotExist(err) {
		t.Fatal("unscoped credential wrote vault state")
	}
}

func TestOperatorCredentialRefreshMigratesFullVault(t *testing.T) {
	dir := t.TempDir()
	const taskID int64 = 42
	path := taskCredentialPath(dir, taskID)
	manual := CredentialSession{Role: "user_a", Host: "fixture.example", Cookies: "session=manual", Source: "operator:42:1"}
	if _, err := saveVaultEntry(path, manual); err != nil {
		t.Fatal(err)
	}
	for id := int64(1); id <= 127; id++ {
		entry := CredentialSession{Role: fmt.Sprintf("operator_%d", id), Host: "fixture.example", Source: fmt.Sprintf("operator:%d:%d", taskID, id), Cookies: "session=old"}
		if _, err := saveVaultEntry(path, entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := ImportOperatorCredential(dir, taskID, 128, "fixture.example", map[string]string{"cookie": "session=current"}); err != nil {
		t.Fatal(err)
	}
	for id := int64(129); id <= 260; id++ {
		if err := ImportOperatorCredential(dir, taskID, id, "fixture.example", map[string]string{"cookie": "session=latest"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ImportOperatorCredential(dir, taskID, 261, "other.example", map[string]string{"token": "fixture-other"}); err != nil {
		t.Fatal(err)
	}
	items, err := loadVaultEntries(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 {
		t.Fatalf("roles=%d want manual + two hosts", len(items))
	}
	for _, item := range items {
		switch {
		case item.Role == "user_a":
			if item.Cookies != manual.Cookies {
				t.Fatal("manual session was replaced")
			}
		case item.Host == "fixture.example":
			if item.Cookies != "session=latest" || !strings.HasSuffix(item.Source, ":260") {
				t.Fatal("latest operator session was lost")
			}
		case item.Host == "other.example":
			if item.Headers["Authorization"] != "Bearer fixture-other" {
				t.Fatal("other host session was lost")
			}
		default:
			t.Fatal("unexpected vault entry")
		}
	}
}
