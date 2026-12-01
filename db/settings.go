package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/Alexander4731/Vestrail/selfupdate"
)

const configCipherRollbackSetting = "schema.config_cipher_min_app_version"
const unversionedConfigCipher = "unversioned"

// raiseRollbackFloor keeps the shared key understood by older builds monotonic.
// Inserting first also serializes concurrent initial writers on the unique key.
func raiseRollbackFloor(ctx context.Context, tx *sql.Tx, version string) error {
	if _, valid := selfupdate.CompareVersions(version, version); !valid {
		return errors.New("invalid database compatibility version")
	}
	key := selfupdate.RollbackFloorSetting
	if _, err := tx.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES($1,$2) ON CONFLICT(key) DO NOTHING`, key, version); err != nil {
		return err
	}
	var floor string
	if err := tx.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=$1 FOR UPDATE`, key).Scan(&floor); err != nil {
		return err
	}
	if floor != "" {
		order, valid := selfupdate.CompareVersions(version, floor)
		if !valid {
			return errors.New("invalid database compatibility version")
		}
		if order <= 0 {
			return nil
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE settings SET value=$2,updated_at=now() WHERE key=$1`, key, version)
	return err
}

// ReadRollbackFloor returns the strongest persisted archive and configuration requirement.
func ReadRollbackFloor(ctx context.Context, conn *sql.DB) (string, error) {
	var archive, cipher string
	err := conn.QueryRowContext(ctx, `SELECT
COALESCE(MAX(value) FILTER (WHERE key=$1),''),
COALESCE(MAX(value) FILTER (WHERE key=$2),'')
FROM settings WHERE key IN ($1,$2)`, selfupdate.RollbackFloorSetting, configCipherRollbackSetting).Scan(&archive, &cipher)
	if err != nil {
		return "", errors.New("database compatibility metadata unavailable")
	}
	return stricterRollbackFloor(archive, cipher)
}

func stricterRollbackFloor(archive, cipher string) (string, error) {
	if cipher == unversionedConfigCipher {
		return "", errors.New("configuration encryption was enabled by an unversioned build")
	}
	if archive == "" {
		return cipher, nil
	}
	if cipher == "" {
		return archive, nil
	}
	order, valid := selfupdate.CompareVersions(archive, cipher)
	if !valid {
		return "", errors.New("invalid database compatibility version")
	}
	if order < 0 {
		return cipher, nil
	}
	return archive, nil
}

func (d *DB) CompareAndSetPassword(ctx context.Context, passwordKey, epochKey, oldHash, newHash, epoch string) (bool, error) {
	tx, err := d.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, "UPDATE settings SET value=$1, updated_at=now() WHERE key=$2 AND value=$3", newHash, passwordKey, oldHash)
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	if err != nil || rows == 0 {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES($1,$2)
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=now()`, epochKey, epoch); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// GetSettings reads a group of settings from a single database snapshot.
func (d *DB) GetSettings(keys []string) (map[string]string, error) {
	rows, err := d.Query(`SELECT key, value FROM settings WHERE key = ANY($1)`, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make(map[string]string, len(keys))
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		if secretSetting(key) {
			value, err = d.openConfigText("settings."+key, value)
			if err != nil {
				return nil, err
			}
		}
		values[key] = value
	}
	return values, rows.Err()
}

// SetSettings atomically replaces related settings. Stable lock order also
// prevents concurrent updates of overlapping groups from deadlocking.
func (d *DB) SetSettings(values map[string]string) error {
	return d.SetSettingsAndAgentLimits(values, nil)
}

// AgentLimitsUpdate contains the optional agent columns in a settings update.
type AgentLimitsUpdate struct {
	Key        string
	MaxTurns   *int
	RunSeconds *int
}

// SetSettingsAndAgentLimits applies the settings and agent columns in one transaction.
func (d *DB) SetSettingsAndAgentLimits(values map[string]string, limits []AgentLimitsUpdate) error {
	if len(values) == 0 && len(limits) == 0 {
		return nil
	}
	tx, err := d.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := values[key]
		if secretSetting(key) {
			value, err = d.sealConfigText("settings."+key, value)
			if err != nil {
				return err
			}
		}
		if _, err := tx.Exec(`INSERT INTO settings(key,value) VALUES($1,$2)
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=now()`, key, value); err != nil {
			return err
		}
	}
	for _, limit := range limits {
		result, err := tx.Exec(`UPDATE agents
SET max_turns=COALESCE($2::integer, max_turns), run_seconds=COALESCE($3::integer, run_seconds)
WHERE key=$1`, limit.Key, limit.MaxTurns, limit.RunSeconds)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return fmt.Errorf("agent %s 不存在", limit.Key)
		}
	}
	return tx.Commit()
}

// Settings is a tiny key-value store for global app config the UI toggles at
// runtime (e.g. traffic_capture). Missing keys fall back to caller defaults.

// GetSetting returns the stored value and ok=false when the key is unset.
func (d *DB) GetSetting(key string) (value string, ok bool, err error) {
	return d.GetSettingContext(context.Background(), key)
}

func (d *DB) GetSettingContext(ctx context.Context, key string) (value string, ok bool, err error) {
	err = d.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=$1`, key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if secretSetting(key) {
		value, err = d.openConfigText("settings."+key, value)
		if err != nil {
			return "", false, err
		}
	}
	return value, true, nil
}

// SetSetting upserts a setting value.
func (d *DB) SetSetting(key, value string) error {
	var err error
	if secretSetting(key) {
		value, err = d.sealConfigText("settings."+key, value)
		if err != nil {
			return err
		}
	}
	_, err = d.Exec(`
INSERT INTO settings(key, value) VALUES ($1, $2)
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`, key, value)
	return err
}

// InsertSettingIfAbsent 只在 key 尚未存在时写入，已存在则原样保留并返回 inserted=false。
// 给 auth.password_hash 这类"只允许首次设置"的键用：判定落在数据库的主键约束上，
// 调用方先 GetSetting 再写的那种检查就只是快速失败路径——读出错或并发撞车时，
// 已有的值也不会被 ON CONFLICT DO UPDATE 顺手覆盖掉。
func (d *DB) InsertSettingIfAbsent(key, value string) (inserted bool, err error) {
	res, err := d.Exec(`
INSERT INTO settings(key, value) VALUES ($1, $2)
ON CONFLICT (key) DO NOTHING`, key, value)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// GetBool returns the boolean setting, or def when unset/unparseable.
func (d *DB) GetBool(key string, def bool) bool {
	v, ok, err := d.GetSetting(key)
	if err != nil || !ok {
		return def
	}
	return v == "true" || v == "1"
}

// SetBool stores a boolean setting as "true"/"false".
func (d *DB) SetBool(key string, val bool) error {
	if val {
		return d.SetSetting(key, "true")
	}
	return d.SetSetting(key, "false")
}
