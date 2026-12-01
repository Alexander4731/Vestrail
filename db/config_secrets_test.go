package db

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/Alexander4731/Vestrail/selfupdate"
)

func TestConfigSecretsAuthenticateAndRetainLegacyReads(t *testing.T) {
	t.Setenv(ConfigMasterKeyEnv, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32)))
	aead, err := loadConfigCipher()
	if err != nil {
		t.Fatal(err)
	}
	d := &DB{configCipher: aead}
	const source = "llm_profiles.api_key"
	const secret = "key-fixture"
	legacy, err := d.openConfigText(source, secret)
	if err != nil || legacy != secret {
		t.Fatalf("legacy = %q, %v", legacy, err)
	}
	first, err := d.sealConfigText(source, secret)
	if err != nil || strings.Contains(first, secret) {
		t.Fatalf("seal failed or exposed plaintext: %v", err)
	}
	second, err := d.sealConfigText(source, secret)
	if err != nil || first == second {
		t.Fatalf("seals must use fresh nonces: %v", err)
	}
	plain, err := d.openConfigText(source, first)
	if err != nil || plain != secret {
		t.Fatalf("round trip failed: %v", err)
	}
	if _, err := (&DB{}).openConfigText(source, first); err == nil {
		t.Fatal("encrypted config accepted without its key")
	}
	if _, err := d.openConfigText("settings", first); err == nil {
		t.Fatal("ciphertext accepted for a different field")
	}
	data := `{"secret":"notification-fixture"}`
	stored, err := d.sealConfigJSON("notification_channels.config", data)
	if err != nil || strings.Contains(stored, "notification-fixture") {
		t.Fatalf("JSON seal failed or exposed plaintext: %v", err)
	}
	raw, err := d.openConfigJSON("notification_channels.config", []byte(stored))
	if err != nil || string(raw) != data {
		t.Fatalf("JSON round trip failed: %v", err)
	}
}

func TestStricterRollbackFloor(t *testing.T) {
	for _, tc := range []struct{ archive, cipher, want string }{
		{"", "", ""},
		{"v0.3.32", "", "v0.3.32"},
		{"", "0.3.35", "0.3.35"},
		{"v0.3.34", "0.3.35", "0.3.35"},
		{"v0.3.36", "0.3.35", "v0.3.36"},
	} {
		if got, err := stricterRollbackFloor(tc.archive, tc.cipher); err != nil || got != tc.want {
			t.Fatalf("floors %q and %q: got %q, want %q, err=%v", tc.archive, tc.cipher, got, tc.want, err)
		}
	}
	if _, err := stricterRollbackFloor("v0.3.35", unversionedConfigCipher); err == nil {
		t.Fatal("unversioned protected configuration must block rollback")
	}
}

func TestConfigSecretMigrationProtectsLegacyRollback(t *testing.T) {
	t.Setenv(ConfigMasterKeyEnv, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
	d, err := connect(t.Context(), testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	conn, err := d.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := t.Context()
	_, err = conn.ExecContext(ctx, `CREATE TEMP TABLE llm_profiles (id BIGINT PRIMARY KEY, api_key TEXT);
CREATE TEMP TABLE mcp_servers (id BIGINT PRIMARY KEY, env JSONB);
CREATE TEMP TABLE notification_channels (id BIGINT PRIMARY KEY, config JSONB);
CREATE TEMP TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
INSERT INTO llm_profiles (id, api_key) VALUES (1, 'migration-fixture')`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO settings (key,value) VALUES ($1,'invalid-floor')", selfupdate.RollbackFloorSetting); err != nil {
		t.Fatal(err)
	}
	if err := d.migrateConfigSecrets(ctx, conn, "0.4.2"); err == nil {
		t.Fatal("migration committed despite invalid compatibility state")
	}
	var stored, floor string
	if err := conn.QueryRowContext(ctx, "SELECT api_key FROM llm_profiles WHERE id=1").Scan(&stored); err != nil || stored != "migration-fixture" {
		t.Fatalf("partial migration: plaintext unchanged=%v, err=%v", stored == "migration-fixture", err)
	}
	var entries int
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM settings WHERE key=$1", configCipherRollbackSetting).Scan(&entries); err != nil || entries != 0 {
		t.Fatalf("partial rollback metadata: %d entries, err=%v", entries, err)
	}
	if _, err := conn.ExecContext(ctx, "UPDATE settings SET value='0.4.1' WHERE key=$1", selfupdate.RollbackFloorSetting); err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"0.4.2", "0.4.3"} {
		if err := d.migrateConfigSecrets(ctx, conn, version); err != nil {
			t.Fatal(err)
		}
		if err := conn.QueryRowContext(ctx, "SELECT value FROM settings WHERE key=$1", selfupdate.RollbackFloorSetting).Scan(&floor); err != nil || floor != "0.4.2" {
			t.Fatalf("legacy rollback floor = %q, err=%v", floor, err)
		}
	}
	if err := conn.QueryRowContext(ctx, "SELECT api_key FROM llm_profiles WHERE id=1").Scan(&stored); err != nil || !strings.HasPrefix(stored, secretPrefix) {
		t.Fatalf("configuration was not sealed, err=%v", err)
	}
	if plain, err := d.openConfigText("llm_profiles.api_key", stored); err != nil || plain != "migration-fixture" {
		t.Fatalf("migrated configuration was not readable, err=%v", err)
	}
}

func TestDSLBoundsAndLiteralPatterns(t *testing.T) {
	node, err := ParseDSL(`domain="name_%\value"`)
	if err != nil {
		t.Fatal(err)
	}
	_, args, err := buildDSLWhere(node)
	if err != nil || len(args) != 1 || args[0] != `%name\_\%\\value%` {
		t.Fatalf("unexpected ILIKE arguments: %v %v", args, err)
	}
	if err := ValidateDSL("task_id>1"); err == nil {
		t.Fatal("accepted an unsupported comparison")
	}
	if _, err := ParseDSL(strings.Repeat("(", 33) + "word" + strings.Repeat(")", 33)); err == nil {
		t.Fatal("accepted excessive nesting")
	}
}
