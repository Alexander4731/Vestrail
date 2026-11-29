package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Alexander4731/Vestrail/internal/privatefile"
	actool "github.com/Autumn-27/norma/tool"
)

type OASTConfig struct {
	Enabled   bool
	ServerURL string
}

var OASTConfigResolver func() OASTConfig
var oastLocks [64]sync.Mutex

type oastEntry struct {
	Token         string            `json:"token"`
	Label         string            `json:"label"`
	Domain        string            `json:"domain"`
	Server        string            `json:"server"`
	CorrelationID string            `json:"correlation_id"`
	Secret        string            `json:"secret"`
	PrivateKey    []byte            `json:"private_key"`
	CreatedAt     time.Time         `json:"created_at"`
	ExpiresAt     time.Time         `json:"expires_at"`
	IntentID      int64             `json:"intent_id"`
	Interactions  []json.RawMessage `json:"interactions,omitempty"`
}

func resolveOASTConfig() OASTConfig {
	if OASTConfigResolver != nil {
		return OASTConfigResolver()
	}
	return OASTConfig{Enabled: true}
}

func (t *ToolSet) oastStatePath() (string, error) {
	dir, err := t.taskStateDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "oast.state"), nil
}

func readOASTEntries(path string) ([]oastEntry, error) {
	data, err := privatefile.Read(path)
	if os.IsNotExist(err) {
		return []oastEntry{}, nil
	}
	if err != nil {
		return nil, err
	}
	var entries []oastEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, err
	}
	return entries, nil
}

func saveOASTEntries(path string, entries []oastEntry) error {
	data, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	return privatefile.Write(path, data)
}

func (t *ToolSet) oastGenerateTool() actool.CoreTool {
	return writeTool("oast_generate", "在 Interactsh 注册并持久保存当前任务的带外回连关联标识；注册成功后才返回地址。", obj(map[string]any{"label": str("用途标签")}, "label"),
		func(ctx context.Context, raw json.RawMessage) (actool.Result, error) {
			cfg := resolveOASTConfig()
			if !cfg.Enabled {
				return actool.Errorf("原生 OAST 已关闭"), nil
			}
			path, err := t.oastStatePath()
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			var in struct {
				Label string `json:"label"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf(err.Error()), nil
			}
			lock := &oastLocks[uint64(t.taskID)%uint64(len(oastLocks))]
			lock.Lock()
			defer lock.Unlock()
			entries, err := readOASTEntries(path)
			if err != nil {
				return actool.Errorf("读取 OAST 状态失败: " + err.Error()), nil
			}
			kept := entries[:0]
			for _, entry := range entries {
				if time.Now().Before(entry.ExpiresAt) {
					kept = append(kept, entry)
				}
			}
			entries = kept
			if len(entries) >= 128 {
				return actool.Errorf("本任务已达到 128 条有效 OAST 注册上限，等待旧注册过期"), nil
			}
			entry, err := registerOAST(ctx, cfg.ServerURL, in.Label, t.workerIntentID)
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			if err := saveOASTEntries(path, append(entries, entry)); err != nil {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				var ignored map[string]any
				_ = oastJSON(cleanup, "POST", entry.Server+"/deregister", map[string]string{"correlation-id": entry.CorrelationID, "secret-key": entry.Secret}, &ignored)
				cancel()
				return actool.Errorf("保存 OAST 注册失败: " + err.Error()), nil
			}
			return jsonResult(map[string]any{"token": entry.Token, "label": entry.Label, "dns_domain": entry.Domain, "http_url": "http://" + entry.Domain, "https_url": "https://" + entry.Domain, "registered": true, "expires_at": entry.ExpiresAt})
		})
}

func (t *ToolSet) oastPollTool() actool.CoreTool {
	return readTool("oast_poll", "轮询当前任务已注册的 Interactsh token；空 token 仅列本任务注册，轮询记录持久去重。", obj(map[string]any{"token": str("oast_generate 返回的 token；空则列出本任务注册")}),
		func(ctx context.Context, raw json.RawMessage) (actool.Result, error) {
			if !resolveOASTConfig().Enabled {
				return actool.Errorf("原生 OAST 已关闭"), nil
			}
			path, err := t.oastStatePath()
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			var in struct {
				Token string `json:"token"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return actool.Errorf(err.Error()), nil
			}
			lock := &oastLocks[uint64(t.taskID)%uint64(len(oastLocks))]
			lock.Lock()
			defer lock.Unlock()
			entries, err := readOASTEntries(path)
			if err != nil {
				return actool.Errorf("读取 OAST 状态失败: " + err.Error()), nil
			}
			if strings.TrimSpace(in.Token) == "" {
				list := make([]map[string]any, 0, len(entries))
				for _, entry := range entries {
					list = append(list, map[string]any{"token": entry.Token, "label": entry.Label, "domain": entry.Domain, "expires_at": entry.ExpiresAt})
				}
				return jsonResult(map[string]any{"registered_tokens": list})
			}
			index := -1
			for i := range entries {
				if entries[i].Token == strings.TrimSpace(in.Token) {
					index = i
					break
				}
			}
			if index < 0 {
				return actool.Errorf("当前任务不存在该 OAST token"), nil
			}
			entry := &entries[index]
			if time.Now().After(entry.ExpiresAt) {
				return actool.Errorf("OAST 注册已过期，请重新生成"), nil
			}
			truncated, err := pollOAST(ctx, entry)
			if err != nil {
				return actool.Errorf(err.Error()), nil
			}
			if err := saveOASTEntries(path, entries); err != nil {
				return actool.Errorf("保存 OAST 记录失败: " + err.Error()), nil
			}
			return jsonResult(map[string]any{"token": entry.Token, "interactions": entry.Interactions, "truncated": truncated, "note": "回连仅证明相关事件发生；需结合原请求和目标归属判断漏洞。"})
		})
}
