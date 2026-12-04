package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func configFixture(t *testing.T, raw string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VESTRAIL_CONFIG", path)
	t.Setenv("VESTRAIL_PG_DSN", "")
	return path
}

func TestPostgresDSNRejectsMalformedConfigurationWithoutLeakingValues(t *testing.T) {
	for _, raw := range []string{
		`{"database":{"host":"test.invalid","port":"bad","password":"test-secret-value","dbname":"testdb"}}`,
		`{"database":{"dsn":"postgres://testuser:test-secret-value@test.invalid/testdb","port":"bad"}}`,
		`{"database":{"host":"test.invalid","password":"test-secret-value"`,
	} {
		t.Run(raw[:20], func(t *testing.T) {
			path := configFixture(t, raw)
			dsn, _, err := PostgresDSN()
			if err == nil || dsn != "" || !strings.Contains(err.Error(), path) {
				t.Fatalf("malformed file was accepted: dsn-empty=%t err=%v", dsn == "", err)
			}
			if strings.Contains(err.Error(), "test-secret-value") {
				t.Fatal("configuration error exposed a password or raw file")
			}
		})
	}
}

func TestPostgresDSNComponentsSupportIPv6AndPortBounds(t *testing.T) {
	for _, host := range []string{"::1", "[::1]", "127.0.0.1", "test.invalid"} {
		t.Run(host, func(t *testing.T) {
			configFixture(t, `{"database":{"host":"`+host+`","port":55432,"user":"testuser","dbname":"testdb"}}`)
			dsn, _, err := PostgresDSN()
			if err != nil {
				t.Fatal(err)
			}
			parsed, err := pgx.ParseConfig(dsn)
			if err != nil || parsed.Port != 55432 || parsed.Host != strings.Trim(host, "[]") {
				t.Fatalf("component DSN not parseable: %v", err)
			}
		})
	}
	for _, port := range []string{"-1", "65536"} {
		t.Run("port-"+port, func(t *testing.T) {
			configFixture(t, `{"database":{"host":"test.invalid","port":`+port+`,"dbname":"testdb"}}`)
			if _, _, err := PostgresDSN(); err == nil || !strings.Contains(err.Error(), "database.port") {
				t.Fatalf("invalid component port was accepted: %v", err)
			}
		})
	}
}

func TestExplicitDSNStillWinsOverMalformedOptionalFile(t *testing.T) {
	configFixture(t, `{"database":{"port":"bad"}}`)
	t.Setenv("VESTRAIL_PG_DSN", "postgres://testuser@test.invalid/testdb")
	if dsn, source, err := PostgresDSN(); err != nil || dsn != "postgres://testuser@test.invalid/testdb" || source != "环境变量 VESTRAIL_PG_DSN" {
		t.Fatalf("explicit environment DSN precedence changed: %q %q %v", dsn, source, err)
	}
}
