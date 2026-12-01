package db

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestAuditHTMLLLMKeyWithoutMasterKey(t *testing.T) {
	// Initialize with the suite key first; use a separate connection without a
	// cipher to verify the public write path, independent of previous fixtures.
	setup, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	setup.Close()
	t.Setenv(ConfigMasterKeyEnv, "")
	d, err := connect(t.Context(), testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	const fixture = "audit-only-fake-api-key"
	id, err := d.SaveProfile(&LLMProfile{Name: t.Name(), Format: "openai", Model: "fixture", APIKey: fixture})
	if err != nil {
		if !strings.Contains(err.Error(), ConfigMasterKeyEnv) {
			t.Fatalf("unexpected write failure: %v", err)
		}
		t.Logf("missing master key rejected persistence: %v", err)
		return
	}
	defer d.DeleteProfile(id)
	var stored string
	if err := d.QueryRow("SELECT api_key FROM llm_profiles WHERE id=$1", id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	t.Logf("master_key_set=false save_succeeded=true stored_equals_plaintext=%v encrypted_prefix=%v", stored == fixture, strings.HasPrefix(stored, secretPrefix))
	if stored == fixture {
		t.Fatal("LLM API key is stored as plaintext when the master key is absent")
	}
}

func TestConfigWritesWithoutKeyRejectMCPAndNotificationSecrets(t *testing.T) {
	d, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.configCipher = nil
	_, err = d.SaveMCP(&MCPServer{Name: t.Name(), Transport: "stdio", Command: "fixture", Env: json.RawMessage(`{"TOKEN":"fixture-secret"}`)})
	if err == nil || !strings.Contains(err.Error(), ConfigMasterKeyEnv) {
		t.Fatalf("MCP missing-key result: %v", err)
	}
	_, err = d.SaveNotificationChannel(t.Context(), &NotificationChannel{Name: t.Name(), Kind: "telegram", Config: json.RawMessage(`{"token":"fixture-secret","chat_id":"fixture"}`)})
	if err == nil || !strings.Contains(err.Error(), ConfigMasterKeyEnv) {
		t.Fatalf("notification missing-key result: %v", err)
	}
	for _, table := range []string{"mcp_servers", "notification_channels"} {
		var count int
		if err := d.QueryRow("SELECT count(*) FROM "+table+" WHERE name=$1", t.Name()).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatalf("failed %s write left a row", table)
		}
	}
	if _, err := d.sealConfigJSON("mcp_servers.env", "{}"); err != nil {
		t.Fatal("empty setup configuration should remain available")
	}
}

func TestOperatorConfigsUseResolutionOrderAndTaskScope(t *testing.T) {
	d, task, _, _, _ := operatorFixture(t)
	request := func(scope string) *OperatorRequest {
		r, _, err := d.CreateOperatorRequest(t.Context(), task.ID, OperatorRequest{Category: "proxy_or_vpn", Severity: "advisory", Scope: scope, Title: "Fixture proxy", RequiredFields: []OperatorField{{Name: "proxy", Label: "Proxy", Type: "url"}}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	first, second := request("first.example"), request("second.example")
	for _, r := range []*OperatorRequest{second, first} {
		if _, err := d.ResolveOperatorRequest(t.Context(), task.ID, r.ID, map[string]string{"proxy": "http://127.0.0.1:9"}, false); err != nil {
			t.Fatal(err)
		}
	}
	configs, err := d.ResolvedOperatorConfigs(t.Context(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 2 || configs[0].RequestID != first.ID {
		t.Fatal("creation order incorrectly replaced resolution order")
	}
	other, err := d.ResolvedOperatorConfigs(t.Context(), task.ID+1000000)
	if err != nil || len(other) != 0 {
		t.Fatalf("cross-task values: count=%d err=%v", len(other), err)
	}
}
