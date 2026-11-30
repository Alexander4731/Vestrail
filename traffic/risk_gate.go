package traffic

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"

	mproxy "github.com/lqqyt2423/go-mitmproxy/proxy"
)

// HTTPGate inspects an outbound HTTP request inside the proxy BEFORE it is
// forwarded to the target server. Returning allowed=false aborts the request
// locally with statusCode (default 403) and reason, without ever dialing the
// target or triggering MITM passthrough fallback.
type HTTPGate func(ctx context.Context, method, rawURL string, resolvedIPs ...string) (allowed bool, statusCode int, reason string)

// flowTargetURL retains the virtual host in gate decisions and recorded traffic;
// the proxy's actual request URL still pins the upstream connection to its IP.
func flowTargetURL(request *mproxy.Request) *url.URL {
	target := *request.URL
	if raw := request.Raw(); raw != nil && raw.Host != "" && net.ParseIP(target.Hostname()) != nil {
		target.Host = raw.Host
	}
	return &target
}

// SetHTTPGate installs or clears the live outbound HTTP risk gate.
func (t *Traffic) SetHTTPGate(gate HTTPGate) {
	if gate == nil {
		t.httpGate.Store(nil)
		return
	}
	t.httpGate.Store(&gate)
}

func (t *Traffic) checkHTTPGate(f *mproxy.Flow) bool {
	if f == nil || f.Request == nil || f.Request.URL == nil {
		return true
	}
	gp := t.httpGate.Load()
	if gp == nil || *gp == nil {
		return true
	}
	ctx := context.Background()
	if raw := f.Request.Raw(); raw != nil && raw.Context() != nil {
		ctx = raw.Context()
	}
	target := flowTargetURL(f.Request)
	var resolvedIPs []string
	if ip := net.ParseIP(f.Request.URL.Hostname()); ip != nil {
		resolvedIPs = []string{ip.String()}
	} else if f.ConnContext != nil {
		// HTTPS retains the virtual host inside an IP-pinned CONNECT tunnel.
		if host, _, err := net.SplitHostPort(f.ConnContext.ConnectAuthority); err == nil {
			if ip := net.ParseIP(host); ip != nil {
				resolvedIPs = []string{ip.String()}
			}
		}
	}
	if f.Request.Method == http.MethodConnect {
		target.Scheme = "https"
		if f.ConnContext != nil && f.ConnContext.ConnectAuthority != "" {
			target.Host = f.ConnContext.ConnectAuthority
		}
	}
	allowed, code, reason := (*gp)(ctx, f.Request.Method, target.String(), resolvedIPs...)
	if allowed && f.Request.Method == http.MethodConnect && (f.ConnContext == nil || !f.ConnContext.Intercept) {
		allowed, code, reason = false, http.StatusForbidden, "透明隧道无法检查隧道内请求"
	}
	if allowed {
		return true
	}
	if code < 400 || code > 599 {
		code = http.StatusForbidden
	}
	body, _ := json.Marshal(map[string]any{
		"error":   "Blocked by Vestrail Risk Gate",
		"reason":  reason,
		"method":  f.Request.Method,
		"url":     f.Request.URL.String(),
		"blocked": true,
	})
	f.Response = &mproxy.Response{
		StatusCode: code,
		Header: http.Header{
			"Content-Type":       []string{"application/json; charset=utf-8"},
			"X-Vestrail-Blocked": []string{"true"},
		},
		Body: body,
	}
	return false
}
