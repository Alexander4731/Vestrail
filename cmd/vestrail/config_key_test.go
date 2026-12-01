package main

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
)

func TestConfigMasterKeyPersistsAcrossRestart(t *testing.T) {
	t.Setenv(db.ConfigMasterKeyEnv, "")
	dir := t.TempDir()
	if err := prepareConfigMasterKey(dir); err != nil {
		t.Fatal(err)
	}
	first := os.Getenv(db.ConfigMasterKeyEnv)
	if err := validateConfigMasterKey(first); err != nil {
		t.Fatal(err)
	}
	t.Setenv(db.ConfigMasterKeyEnv, "")
	if err := prepareConfigMasterKey(dir); err != nil {
		t.Fatal(err)
	}
	if first != os.Getenv(db.ConfigMasterKeyEnv) {
		t.Fatal("restart replaced the key")
	}
}

func TestConfigMasterKeyHonorsDeploymentKey(t *testing.T) {
	value := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	t.Setenv(db.ConfigMasterKeyEnv, value)
	dir := t.TempDir()
	if err := prepareConfigMasterKey(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, ".private")); !os.IsNotExist(err) {
		t.Fatal("explicit key unexpectedly persisted to disk")
	}
	t.Setenv(db.ConfigMasterKeyEnv, "invalid-fixture-key")
	if err := prepareConfigMasterKey(dir); err == nil {
		t.Fatal("invalid explicit key silently replaced")
	}
}

func TestConfigMasterKeyKeepsInvalidExistingFile(t *testing.T) {
	t.Setenv(db.ConfigMasterKeyEnv, "")
	dir := t.TempDir()
	private := filepath.Join(dir, ".private")
	if err := os.Mkdir(private, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(private, "config-master.key")
	for _, value := range [][]byte{nil, []byte("invalid existing key")} {
		if err := os.WriteFile(path, value, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := prepareConfigMasterKey(dir); err == nil {
			t.Fatal("damaged key accepted or regenerated")
		}
		raw, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(raw, value) {
			t.Fatal("damaged key was overwritten")
		}
	}
}

func TestConfigMasterKeyRejectsLinkedPrivateDirectory(t *testing.T) {
	t.Setenv(db.ConfigMasterKeyEnv, "")
	dir, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dir, ".private")); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	if err := prepareConfigMasterKey(dir); err == nil {
		t.Fatal("linked private directory accepted")
	}
	if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
		t.Fatal("key escaped the data directory")
	}
}
