package db

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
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
