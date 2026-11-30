package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func isTaskNOADir(name string, explorationID int64) bool {
	prefix := fmt.Sprintf("exp%d-", explorationID)
	return explorationID > 0 && workspacePlainName(name) && strings.HasPrefix(name, prefix) && len(name) > len(prefix)
}

func taskNOADirs(dataDir string, explorationID int64) ([]string, error) {
	dir := filepath.Join(dataDir, "noa")
	info, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&(os.ModeIrregular|os.ModeSymlink) != 0 {
		return nil, fmt.Errorf("unexpected NOA storage path: %s", dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var matches []string
	for _, entry := range entries {
		if !isTaskNOADir(entry.Name(), explorationID) {
			continue
		}
		if !entry.IsDir() || entry.Type()&(os.ModeIrregular|os.ModeSymlink) != 0 {
			return nil, fmt.Errorf("invalid NOA session directory: %s", entry.Name())
		}
		matches = append(matches, filepath.Join(dir, entry.Name()))
	}
	return matches, nil
}
