package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPortableConfigPreservesLegacyDatabase(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "config.json")
	raw := []byte(`{"database":{"host":"127.0.0.1","port":5433,"user":"testexisting","password":"existing","dbname":"testexisting"},"skill_dir":"skills"}`)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfiguration(root)
	if err != nil || cfg.Database.User != "testexisting" || cfg.Database.DBName != "testexisting" || cfg.Database.Password != "existing" {
		t.Fatalf("legacy database configuration was not preserved: %v", err)
	}
	if after, err := os.ReadFile(path); err != nil || string(after) != string(raw) {
		t.Fatal("existing config.json was modified")
	}
}

func TestPortableDatabaseConfigSwitchKeepsCustomFields(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "config.json")
	const original = `{"database":{"host":"127.0.0.1","port":5433,"user":"testexisting","password":"test","dbname":"testexisting","other":"kept"},"skill_dir":"custom","custom_value":true}`
	if err := os.WriteFile(path, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "data"), 0700); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfiguration(root)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := prepareDatabaseRole(root, cfg.Database, false, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending.AppPassword) < 26 || strings.Trim(pending.AppPassword, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") != "" {
		t.Fatal("application password must use the crypto/rand.Text base32 format with at least 128 random bits")
	}
	resumed, err := prepareDatabaseRole(root, cfg.Database, false, false)
	if err != nil || resumed.AppPassword != pending.AppPassword || string(resumed.Original) != original {
		t.Fatalf("portable migration checkpoint was not retained: %v", err)
	}
	if err := switchPortableDatabaseConfig(root, "testexisting", pending.AppPassword); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var after struct {
		Database map[string]any `json:"database"`
		SkillDir string         `json:"skill_dir"`
		Custom   bool           `json:"custom_value"`
	}
	if err := json.Unmarshal(raw, &after); err != nil {
		t.Fatal(err)
	}
	if after.Database["user"] != portableAppRole || after.Database["dbname"] != "testexisting" ||
		after.Database["other"] != "kept" || after.SkillDir != "custom" || !after.Custom {
		t.Fatal("switch did not preserve user-supplied portable configuration")
	}
}

func TestPortableNewInstallation(t *testing.T) {
	cfg, err := loadConfiguration(t.TempDir())
	if err != nil || cfg.Database.User != "vestrail" || cfg.Database.DBName != "vestrail" || len(cfg.Database.Password) < 32 {
		t.Fatalf("new installation configuration failed: %v", err)
	}
}
