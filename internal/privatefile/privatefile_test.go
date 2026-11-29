package privatefile

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestEncryptedStateRejectsMissingKeyAndCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vault.state")
	secret := []byte("fixture-secret-credential")
	if err := Write(path, secret); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || bytes.Contains(raw, secret) {
		t.Fatalf("state not encrypted: %v", err)
	}
	plain, err := Read(path)
	if err != nil || !bytes.Equal(plain, secret) {
		t.Fatalf("roundtrip: %v", err)
	}
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(path); err == nil {
		t.Fatal("corrupted ciphertext accepted")
	}
	if err := os.Remove(path + ".key"); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(path); err == nil || os.IsNotExist(err) {
		t.Fatalf("missing key mistaken for missing state: %v", err)
	}
}
