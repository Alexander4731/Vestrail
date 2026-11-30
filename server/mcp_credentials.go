package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/notify"
)

var errMCPCredentials = errors.New("MCP 目标已变更或凭据占位符已失效，请重新输入凭据")

func maskedMCPEnvironment(raw json.RawMessage) json.RawMessage {
	env := map[string]string{}
	if json.Unmarshal(raw, &env) != nil || env == nil {
		return json.RawMessage(`{}`)
	}
	for name, value := range env {
		if value != "" {
			env[name] = notify.MaskedPrefix
		}
	}
	masked, _ := json.Marshal(env)
	return masked
}

func (s *Server) saveMCP(m *db.MCPServer) (int64, error) {
	return s.m.pg.SaveMCPPrepared(m, func(previous *db.MCPServer) error {
		return resolveMCPCredentials(m, previous)
	})
}

func resolveMCPCredentials(m, previous *db.MCPServer) error {
	var incoming, stored map[string]string
	if len(m.Env) != 0 {
		if err := json.Unmarshal(m.Env, &incoming); err != nil {
			return fmt.Errorf("%w: MCP 环境变量必须为文本键值对象", errMCPCredentials)
		}
	}
	if previous != nil && json.Unmarshal(previous.Env, &stored) != nil {
		return errMCPCredentials
	}
	if incoming == nil {
		incoming = make(map[string]string, len(stored))
		for name := range stored {
			incoming[name] = notify.MaskedPrefix
		}
	}
	sameDestination := previous != nil && m.Transport == previous.Transport &&
		m.Command == previous.Command && m.URL == previous.URL && m.Insecure == previous.Insecure
	if sameDestination && m.Transport == "stdio" {
		var oldArgs, newArgs []string
		oldErr := json.Unmarshal(previous.Args, &oldArgs)
		var newErr error
		if len(m.Args) != 0 {
			newErr = json.Unmarshal(m.Args, &newArgs)
		}
		sameDestination = oldErr == nil && newErr == nil && slices.Equal(oldArgs, newArgs)
	}
	for name, value := range incoming {
		if notify.IsMasked(value) {
			if _, exists := stored[name]; !sameDestination || !exists {
				return errMCPCredentials
			}
			incoming[name] = stored[name]
		}
	}
	m.Env, _ = json.Marshal(incoming)
	return nil
}
