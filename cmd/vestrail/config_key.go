package main

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"os"
	"strings"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/internal/rootio"
)

// prepareConfigMasterKey runs under the installation lock, before opening the
// database. Explicit deployment keys take precedence. Portable installations
// retain their generated key with the data directory across updates/restarts.
func prepareConfigMasterKey(dataDir string) error {
	if value := strings.TrimSpace(os.Getenv(db.ConfigMasterKeyEnv)); value != "" {
		return validateConfigMasterKey(value)
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := root.Mkdir(".private", 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	private, err := rootio.OpenDir(root, ".private")
	if err != nil {
		return err
	}
	defer private.Close()
	const name = "config-master.key"
	raw, err := rootio.ReadFile(private, name, 256)
	if os.IsNotExist(err) {
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return err
		}
		raw = []byte(base64.StdEncoding.EncodeToString(key))
		file, err := private.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		_, writeErr := file.Write(raw)
		if writeErr == nil {
			writeErr = file.Sync()
		}
		closeErr := file.Close()
		if writeErr != nil {
			return writeErr
		}
		if closeErr != nil {
			return closeErr
		}
	} else if err != nil {
		return err
	}
	value := strings.TrimSpace(string(raw))
	if err := validateConfigMasterKey(value); err != nil {
		return fmt.Errorf("data/.private/config-master.key is invalid; restore the original key: %w", err)
	}
	return os.Setenv(db.ConfigMasterKeyEnv, value)
}

func validateConfigMasterKey(value string) error {
	key, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(key) != 32 {
		return fmt.Errorf("%s must be a base64-encoded 32-byte key", db.ConfigMasterKeyEnv)
	}
	return nil
}
