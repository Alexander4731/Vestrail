package agent

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestBooleanPairRejectsAlternatingServerNoise(t *testing.T) {
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if count.Add(1)%2 == 0 {
			fmt.Fprint(w, "response alpha")
		} else {
			fmt.Fprint(w, "unrelated beta")
		}
	}))
	defer server.Close()
	input := json.RawMessage(fmt.Sprintf(`{"mode":"boolean_pair","url_a":%q,"url_b":%q}`, server.URL, server.URL))
	result, err := NewToolSet(nil, "worker").httpDiffVerifyTool(nil).Call(t.Context(), input, nil)
	if err != nil || result.IsError || !strings.Contains(result.Flatten(), `"repeatable_difference":false`) {
		t.Fatalf("alternating noise false positive: %s %v", result.Flatten(), err)
	}
}

func TestVaultMigratesLegacyAndSharesAcrossLanes(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, "task_9_session_vault.json")
	if err := os.WriteFile(legacy, []byte(`[{"role":"admin","cookies":"fixture-secret"}]`), 0600); err != nil {
		t.Fatal(err)
	}
	first := NewToolSet(nil, "worker")
	first.SetTaskID(9)
	first.SetTaskDirectory(dir)
	first.artifactDir = filepath.Join(dir, "i1")
	items, err := loadVaultEntries(first.vaultPath())
	if err != nil || len(items) != 1 {
		t.Fatalf("migration: %v %+v", err, items)
	}
	if _, err := os.Stat(legacy); !os.IsNotExist(err) {
		t.Fatalf("legacy plaintext remains: %v", err)
	}
	next := NewToolSet(nil, "worker")
	next.SetTaskID(9)
	next.SetTaskDirectory(dir)
	next.artifactDir = filepath.Join(dir, "lane", "i2")
	items, err = loadVaultEntries(next.vaultPath())
	if err != nil || len(items) != 1 || items[0].Cookies != "fixture-secret" {
		t.Fatalf("lane resume lost vault: %v %+v", err, items)
	}
}
