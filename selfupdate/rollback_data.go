package selfupdate

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const RollbackFloorSetting = "schema.min_app_version"

var ErrRollbackData = errors.New("rollback requires a compatible data checkpoint")

type RollbackGuard func(targetVersion string) error

func CheckRollbackData(dataDir, target string, readFloor func() (string, error)) error {
	for _, location := range []struct{ dir, journal string }{
		{filepath.Join(dataDir, ".delete-staging"), "journal.json"},
		{filepath.Join(dataDir, "archives", "tasks", ".restore"), "traffic-restore-journal.json"},
	} {
		entries, err := os.ReadDir(location.dir)
		if err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("%w: check recovery journal: %w", ErrRollbackData, err)
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			path := filepath.Join(location.dir, entry.Name(), location.journal)
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				return fmt.Errorf("%w: pending recovery journal %s", ErrRollbackData, path)
			}
		}
	}
	floor, err := readFloor()
	if err != nil {
		return fmt.Errorf("%w: read database compatibility version: %w", ErrRollbackData, err)
	}
	if floor != "" {
		order, comparable := CompareVersions(target, floor)
		if !comparable || order < 0 {
			return fmt.Errorf("%w: target %s, minimum %s", ErrRollbackData, orUnknown(target), floor)
		}
	}
	return nil
}

func backupVersion(p Paths) string {
	raw, err := os.ReadFile(p.Old + ".version")
	if err == nil {
		return strings.TrimSpace(string(raw))
	}
	if m, ok := readMarker(p.Marker); ok {
		return m.From
	}
	return ""
}

func removeBackupVersion(p Paths) error {
	if err := os.Remove(p.Old + ".version"); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
