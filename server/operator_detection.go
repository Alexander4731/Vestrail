package server

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/Alexander4731/Vestrail/db"
)

var toolURL = regexp.MustCompile(`https?://[^\s"'<>\\]+`)
var unauthorizedStatus = regexp.MustCompile(`(?im)(?:HTTP/[\d.]+\s+|["']?status(?:_code)?["']?\s*[:=]\s*)401\b`)
var loginRedirectStatus = regexp.MustCompile(`(?im)HTTP/[\d.]+\s+30[12378]\b`)
var loginLocation = regexp.MustCompile(`(?im)^location:\s*\S*(?:login|signin|sign-in|authenticate)`)

func operatorFailure(input, result []byte) (category, host string) {
	text := strings.ToLower(string(result))
	for _, part := range []string{"connection refused", "no such host", "i/o timeout", "proxyconnect", "network is unreachable"} {
		if strings.Contains(text, part) {
			category = "network_unreachable"
			break
		}
	}
	if category == "" && (unauthorizedStatus.MatchString(text) || (loginRedirectStatus.MatchString(text) && loginLocation.MatchString(text))) {
		category = "auth_required"
	}
	if category == "" {
		return "", ""
	}
	if match := toolURL.Find(input); match != nil {
		if parsed, err := url.Parse(string(match)); err == nil {
			host = strings.ToLower(parsed.Hostname())
		}
	}
	if host == "" {
		return "", ""
	} // do not merge unrelated hosts or shell error strings
	return category, host
}

func automaticOperatorRequest(category, host string) db.OperatorRequest {
	r := db.OperatorRequest{Category: category, Severity: "blocking_intent", Scope: host,
		Title: "访问 " + host + " 连续失败", Detail: "同一主机连续三次出现相同类别的阻塞，请检查网络、代理或有效会话后恢复。"}
	if category == "auth_required" {
		r.RequiredFields = []db.OperatorField{{Name: "cookie", Label: "Cookie", Type: "cookie"}, {Name: "token", Label: "Authorization Token", Type: "token"}}
	} else {
		r.RequiredFields = []db.OperatorField{{Name: "proxy", Label: "代理地址（可选）", Type: "url"}}
	}
	return r
}
