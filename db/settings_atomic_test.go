package db

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSettingsTransactionIncludesAgentLimits(t *testing.T) {
	d, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })

	const key = "test.settings.atomic"
	t.Cleanup(func() {
		if _, err := d.Exec("DELETE FROM settings WHERE key=$1", key); err != nil {
			t.Error(err)
		}
	})
	if err := d.SetSetting(key, "previous"); err != nil {
		t.Fatal(err)
	}

	var before int
	if err := d.QueryRow("SELECT max_turns FROM agents WHERE key='planner'").Scan(&before); err != nil {
		t.Fatal(err)
	}
	updated := before + 1
	err = d.SetSettingsAndAgentLimits(map[string]string{key: "new"}, []AgentLimitsUpdate{
		{Key: "planner", MaxTurns: &updated},
		{Key: "test-agent-does-not-exist", MaxTurns: &updated},
	})
	if err == nil {
		t.Fatal("transaction accepted a missing agent")
	}
	value, _, err := d.GetSetting(key)
	if err != nil || value != "previous" {
		t.Fatalf("setting was not rolled back: got %q, %v", value, err)
	}
	var after int
	if err := d.QueryRow("SELECT max_turns FROM agents WHERE key='planner'").Scan(&after); err != nil || after != before {
		t.Fatalf("agent column was not rolled back: got %d, %v", after, err)
	}
}

func TestSettingsTestDSNRequiresExplicitIsolation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"database":{"dsn":"postgres://dummy@config.invalid/source"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VESTRAIL_CONFIG", path)
	t.Setenv("ARTEX_PG_DSN", "postgres://dummy@legacy.invalid/source")
	t.Setenv("VESTRAIL_PG_DSN", "postgres://dummy@regular.invalid/source")
	t.Setenv("CI", "false")
	t.Setenv("VESTRAIL_TEST_PG_DSN", "")
	if dsn, _, err := DSN(); dsn != "" || err == nil {
		t.Fatalf("test reused the application database: %q, %v", dsn, err)
	}

	t.Setenv("CI", "true")
	if dsn, _, err := DSN(); dsn != "postgres://dummy@regular.invalid/source" || err != nil {
		t.Fatalf("explicit CI DSN = %q, %v", dsn, err)
	}

	const explicit = "postgres://dummy@fixture.invalid/scratch"
	t.Setenv("VESTRAIL_TEST_PG_DSN", explicit)
	if dsn, _, err := DSN(); dsn != explicit || err != nil {
		t.Fatalf("explicit test DSN = %q, %v", dsn, err)
	}
}
