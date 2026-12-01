package agent

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func taskCredentialPath(workDir string, taskID int64) string {
	id := strconv.FormatInt(taskID, 10)
	return filepath.Join(workDir, "tasks", id, ".private", id, "credentials.state")
}

// ImportOperatorCredential exposes a role handle to tools; the values stay in
// the encrypted task vault and are attached by the host during HTTP replay.
func ImportOperatorCredential(workDir string, taskID, requestID int64, host string, values map[string]string) error {
	if values["cookie"] == "" && values["token"] == "" && values["username"] == "" && values["password"] == "" {
		return nil
	}
	host = strings.ToLower(strings.TrimSpace(host))
	if host == "" {
		return fmt.Errorf("操作员凭据必须绑定目标主机")
	}
	// One current operator session per host. Explicit user-managed vault roles
	// remain separate; the source still records which request supplied the values.
	entry := CredentialSession{Role: fmt.Sprintf("operator_host_%x", sha256.Sum256([]byte(host))), Host: host, Source: fmt.Sprintf("operator:%d:%d", taskID, requestID), Headers: map[string]string{}}
	entry.Cookies = values["cookie"]
	if token := values["token"]; token != "" {
		if !strings.Contains(token, " ") {
			token = "Bearer " + token
		}
		entry.Headers["Authorization"] = token
	} else if values["username"] != "" || values["password"] != "" {
		entry.Headers["Authorization"] = "Basic " + base64.StdEncoding.EncodeToString([]byte(values["username"]+":"+values["password"]))
	}
	_, err := saveVaultEntry(taskCredentialPath(workDir, taskID), entry)
	return err
}

func HasTaskCredential(workDir string, taskID int64, host string) bool {
	entries, err := loadVaultEntries(taskCredentialPath(workDir, taskID))
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.Host != "" && !strings.EqualFold(entry.Host, host) {
			continue
		}
		if entry.Cookies == "" && len(entry.Headers) == 0 {
			continue
		}
		if entry.ExpiresAt != "" {
			expiry, err := time.Parse(time.RFC3339, entry.ExpiresAt)
			if err != nil || !time.Now().Before(expiry) {
				continue
			}
		}
		return true
	}
	return false
}

type operatorProxyKey struct{}

func WithOperatorProxy(ctx context.Context, proxy string) context.Context {
	return context.WithValue(ctx, operatorProxyKey{}, proxy)
}
func operatorProxy(ctx context.Context, fallback string) string {
	if proxy, ok := ctx.Value(operatorProxyKey{}).(string); ok {
		return proxy
	}
	return fallback
}
