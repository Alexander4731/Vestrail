package server

import (
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
)

func replaceSkillDirectory(prepared, live string, overwrite bool) error {
	if _, err := os.Lstat(live); os.IsNotExist(err) {
		return os.Rename(prepared, live)
	} else if err != nil {
		return err
	}
	if !overwrite {
		return os.ErrExist
	}
	backup := filepath.Join(filepath.Dir(live), ".backup-"+filepath.Base(live))
	if _, err := os.Lstat(backup); !os.IsNotExist(err) {
		if err == nil {
			return errors.New("skill backup already exists")
		}
		return err
	}
	if err := os.Rename(live, backup); err != nil {
		return err
	}
	if err := os.Rename(prepared, live); err != nil {
		return errors.Join(err, os.Rename(backup, live))
	}
	if err := os.RemoveAll(backup); err != nil {
		log.Printf("[skills] clean backup %s: %v", backup, err)
	}
	return nil
}

func recoverSkillBackups(root string) {
	entries, err := os.ReadDir(root)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[skills] list backups: %v", err)
		}
		return
	}
	for _, entry := range entries {
		name, ok := strings.CutPrefix(entry.Name(), ".backup-")
		if !ok || !entry.IsDir() || !validSkillName(name) {
			continue
		}
		backup := filepath.Join(root, entry.Name())
		live := filepath.Join(root, name)
		if _, err = os.Lstat(live); os.IsNotExist(err) {
			err = os.Rename(backup, live)
		} else if err == nil {
			err = os.RemoveAll(backup)
		}
		if err != nil {
			log.Printf("[skills] recover backup %s: %v", backup, err)
		}
	}
}
