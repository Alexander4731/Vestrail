package server

import (
	"strings"

	"github.com/Alexander4731/Vestrail/agent"
	"github.com/Alexander4731/Vestrail/db"
)

const savedCredentialTargetChanged = "凭据的目标或代理已更改，请重新输入 API Key"

func mustMatchSavedTarget(incoming, saved agent.Config) bool {
	return incoming.Provider() == saved.Provider() &&
		incoming.BaseURL == saved.BaseURL &&
		strings.TrimSpace(incoming.Proxy) == strings.TrimSpace(saved.Proxy)
}

func savedProfileTarget(p *db.LLMProfile) agent.Config {
	return agent.ConfigFrom(p.Format, "", p.BaseURL, "", p.Proxy)
}
