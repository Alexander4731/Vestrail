package server

import (
	"context"
	"fmt"
	"net/url"
	"strconv"

	"github.com/Alexander4731/Vestrail/agent"
)

func (e *Engine) operatorContext(ctx context.Context, t *Task) (context.Context, error) {
	// Do not let a stale configuration snapshot overwrite a more recent resolve.
	finish, err := t.operatorIO.enter(ctx)
	if err != nil {
		return ctx, err
	}
	defer finish()
	taskID, _ := strconv.ParseInt(t.ID, 10, 64)
	configs, err := e.m.pg.ResolvedOperatorConfigs(ctx, taskID)
	if err != nil {
		return ctx, err
	}
	// Resolution time, not creation time, determines the current selection.
	proxySet := false
	credentialSet := map[string]bool{}
	for _, config := range configs {
		values := config.Values
		if !credentialSet[config.Scope] && (values["cookie"] != "" || values["token"] != "" || values["username"] != "" || values["password"] != "") {
			if err = agent.ImportOperatorCredential(e.m.dir, taskID, config.RequestID, config.Scope, values); err != nil {
				return ctx, fmt.Errorf("求助 #%d 的凭据导入失败", config.RequestID)
			}
			credentialSet[config.Scope] = true
		}
		if proxy := values["proxy"]; proxy != "" && !proxySet {
			u, err := url.Parse(proxy)
			if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "socks5" && u.Scheme != "socks5h") {
				return ctx, fmt.Errorf("求助 #%d 的代理地址无效", config.RequestID)
			}
			ctx = agent.WithOperatorProxy(ctx, proxy)
			ctx = agent.WithExtraBashEnv(ctx, []string{"HTTP_PROXY=" + proxy, "HTTPS_PROXY=" + proxy, "ALL_PROXY=" + proxy, "http_proxy=" + proxy, "https_proxy=" + proxy, "all_proxy=" + proxy})
			proxySet = true
		}
	}
	return ctx, nil
}
