package notify

import (
	"net/http"
	"strings"
	"testing"
)

func TestNotificationHTTPErrorKeepsStatusWithoutResponseBody(t *testing.T) {
	t.Setenv(AllowLocalTargetsEnv, "1")
	const fixture = "private-response-fixture"
	srv := replyServer(t, http.StatusBadRequest, fixture)
	_, err := doJSON(t.Context(), http.MethodGet, srv.URL, nil, nil)
	if err == nil || !IsPermanent(err) || !strings.Contains(err.Error(), "HTTP 400") || strings.Contains(err.Error(), fixture) {
		t.Fatalf("want a permanent, status-only error; got %v", err)
	}
}

func TestNotificationChannelErrorDoesNotEchoUpstreamText(t *testing.T) {
	t.Setenv(AllowLocalTargetsEnv, "1")
	for _, tt := range []struct {
		name, response, code string
		channel              Channel
		permanent            bool
	}{
		{"dingtalk", `{"errcode":310000,"errmsg":"private fixture"}`, "310000", dingTalkChannel{}, true},
		{"feishu", `{"StatusCode":19021,"StatusMessage":"private fixture"}`, "19021", feishuChannel{}, true},
		{"wecom", `{"errcode":45009,"errmsg":"private fixture"}`, "45009", weComChannel{}, false},
		{"telegram", `{"ok":false,"error_code":429,"description":"private fixture"}`, "429", telegramChannel{}, false},
		{"malformed", `{"errmsg":"private fixture"`, "解析", dingTalkChannel{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := replyServer(t, http.StatusOK, tt.response)
			cfg := map[string]any{"webhook": srv.URL, "base_url": srv.URL, "bot_token": "123:a-fixture", "chat_id": "42"}
			_, err := tt.channel.Send(t.Context(), cfg, singleMsg())
			if err == nil || IsPermanent(err) != tt.permanent || !strings.Contains(err.Error(), tt.code) || strings.Contains(err.Error(), "private fixture") {
				t.Fatalf("unexpected delivery error: %v", err)
			}
		})
	}
}
