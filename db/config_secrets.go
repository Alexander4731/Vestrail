package db

import (
	"context"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/Alexander4731/Vestrail/internal/privatefile"
	"github.com/Alexander4731/Vestrail/selfupdate"
)

const ConfigMasterKeyEnv = "VESTRAIL_CONFIG_MASTER_KEY"
const secretPrefix = "vestrail:aes256gcm:v1:"

func loadConfigCipher() (cipher.AEAD, error) {
	value := strings.TrimSpace(os.Getenv(ConfigMasterKeyEnv))
	if value == "" {
		return nil, nil
	}
	key, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(key) != 32 {
		return nil, fmt.Errorf("%s must be a base64-encoded 32-byte key", ConfigMasterKeyEnv)
	}
	return privatefile.NewAEAD(key)
}

func (d *DB) sealConfigText(field, value string) (string, error) {
	if value == "" {
		return value, nil
	}
	if d.configCipher == nil {
		return "", fmt.Errorf("saving protected configuration requires %s", ConfigMasterKeyEnv)
	}
	nonce := make([]byte, d.configCipher.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	ciphertext := d.configCipher.Seal(nonce, nonce, []byte(value), []byte(secretPrefix+field))
	return secretPrefix + base64.StdEncoding.EncodeToString(ciphertext), nil
}

func (d *DB) openConfigText(field, value string) (string, error) {
	encoded, sealed := strings.CutPrefix(value, secretPrefix)
	if !sealed {
		return value, nil
	}
	if d.configCipher == nil {
		return "", fmt.Errorf("encrypted configuration requires %s", ConfigMasterKeyEnv)
	}
	ciphertext, err := base64.StdEncoding.DecodeString(encoded)
	nonceSize := d.configCipher.NonceSize()
	if err != nil || len(ciphertext) < nonceSize+d.configCipher.Overhead() {
		return "", errors.New("invalid encrypted configuration")
	}
	plaintext, err := d.configCipher.Open(nil, ciphertext[:nonceSize], ciphertext[nonceSize:], []byte(secretPrefix+field))
	if err != nil {
		return "", errors.New("failed to authenticate encrypted configuration")
	}
	return string(plaintext), nil
}

func (d *DB) sealConfigJSON(field, value string) (string, error) {
	if !json.Valid([]byte(value)) {
		return "", errors.New("invalid JSON configuration")
	}
	// Empty containers contain no secrets and are needed for initial setup.
	var object map[string]json.RawMessage
	if json.Unmarshal([]byte(value), &object) == nil && len(object) == 0 {
		return value, nil
	}
	sealed, err := d.sealConfigText(field, value)
	if err != nil {
		return "", err
	}
	envelope, err := json.Marshal(sealed)
	return string(envelope), err
}

func (d *DB) openConfigJSON(field string, value []byte) ([]byte, error) {
	var encoded string
	if len(value) == 0 || value[0] != '"' || json.Unmarshal(value, &encoded) != nil || !strings.HasPrefix(encoded, secretPrefix) {
		return value, nil
	}
	plain, err := d.openConfigText(field, encoded)
	if err == nil && !json.Valid([]byte(plain)) {
		err = errors.New("invalid encrypted JSON configuration")
	}
	return []byte(plain), err
}

func secretSetting(key string) bool {
	return key == "brave_search_api_key" || key == "tavily_search_api_key"
}

func (d *DB) migrateConfigSecrets(ctx context.Context, conn *sql.Conn, appVersion string) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, source := range []struct {
		field, selectSQL, updateSQL string
		json                        bool
	}{
		{"llm_profiles.api_key", `SELECT id::text, api_key FROM llm_profiles WHERE COALESCE(api_key,'')<>'' ORDER BY id FOR UPDATE`, `UPDATE llm_profiles SET api_key=$2 WHERE id=($1::text)::bigint`, false},
		{"mcp_servers.env", `SELECT id::text, env::text FROM mcp_servers WHERE env <> '{}'::jsonb ORDER BY id FOR UPDATE`, `UPDATE mcp_servers SET env=$2::jsonb WHERE id=($1::text)::bigint`, true},
		{"notification_channels.config", `SELECT id::text, config::text FROM notification_channels ORDER BY id FOR UPDATE`, `UPDATE notification_channels SET config=$2::jsonb WHERE id=($1::text)::bigint`, true},
		{"settings", `SELECT key, value FROM settings WHERE key IN ('brave_search_api_key','tavily_search_api_key') ORDER BY key FOR UPDATE`, `UPDATE settings SET value=$2 WHERE key=$1`, false},
	} {
		rows, err := tx.QueryContext(ctx, source.selectSQL)
		if err != nil {
			return err
		}
		type configValue struct{ id, value string }
		var updates []configValue
		for rows.Next() {
			var id, value string
			if err := rows.Scan(&id, &value); err != nil {
				rows.Close()
				return err
			}
			field := source.field
			if field == "settings" {
				field += "." + id
			}
			var plain, sealed string
			if source.json {
				var raw []byte
				raw, err = d.openConfigJSON(field, []byte(value))
				plain = string(raw)
				if err == nil && plain == value {
					sealed, err = d.sealConfigJSON(field, plain)
				}
			} else {
				plain, err = d.openConfigText(field, value)
				if err == nil && plain == value {
					sealed, err = d.sealConfigText(field, plain)
				}
			}
			if err != nil {
				rows.Close()
				return fmt.Errorf("%s: %w", field, err)
			}
			if sealed != "" && sealed != value {
				updates = append(updates, configValue{id, sealed})
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for _, change := range updates {
			if _, err := tx.ExecContext(ctx, source.updateSQL, change.id, change.value); err != nil {
				return err
			}
		}
	}
	if d.configCipher != nil {
		if _, valid := selfupdate.CompareVersions(appVersion, appVersion); !valid {
			appVersion = unversionedConfigCipher
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES($1,$2)
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()
WHERE settings.value=$3 AND EXCLUDED.value<>$3`, configCipherRollbackSetting, appVersion, unversionedConfigCipher); err != nil {
			return err
		}
		var floor string
		if err := tx.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=$1`, configCipherRollbackSetting).Scan(&floor); err != nil {
			return err
		}
		if floor != unversionedConfigCipher {
			if err := raiseRollbackFloor(ctx, tx, floor); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}
