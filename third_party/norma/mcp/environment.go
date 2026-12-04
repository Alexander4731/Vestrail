package mcp

import (
	"errors"
	"os"
	"runtime"
	"sort"
	"strings"
)

func pluginEnvironment(config map[string]string) ([]string, error) {
	base := []string{"PATH", "TMPDIR"}
	keyOf := func(key string) string { return key }
	if runtime.GOOS == "windows" {
		base = []string{"PATH", "SystemRoot", "WINDIR", "ComSpec", "PATHEXT", "TEMP", "TMP"}
		keyOf = strings.ToUpper
	}
	env := make(map[string]string)
	for _, key := range base {
		if value, ok := os.LookupEnv(key); ok {
			env[keyOf(key)] = value
		}
	}
	seen := make(map[string]bool)
	for key, value := range config {
		if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
			return nil, errors.New("mcp: invalid explicit environment entry")
		}
		key = keyOf(key)
		if seen[key] {
			return nil, errors.New("mcp: duplicate explicit environment key")
		}
		seen[key] = true
		env[key] = value
	}
	result := make([]string, 0, len(env)) // even an empty environment must be non-nil
	for key, value := range env {
		result = append(result, key+"="+value)
	}
	sort.Strings(result)
	return result, nil
}
