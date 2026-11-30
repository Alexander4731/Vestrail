package traffic

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	mproxy "github.com/lqqyt2423/go-mitmproxy/proxy"
)

func TestConnectGateRejectsOpaqueTunnel(t *testing.T) {
	proxy := &Traffic{}
	proxy.SetHTTPGate(func(_ context.Context, method, target string, _ ...string) (bool, int, string) {
		if method != http.MethodConnect || target != "https://fixture.example:443" {
			t.Errorf("gate received %s %s", method, target)
		}
		return true, 0, ""
	})
	flow := &mproxy.Flow{
		Request:     &mproxy.Request{Method: http.MethodConnect, URL: &url.URL{Host: "fixture.example:443"}},
		ConnContext: &mproxy.ConnContext{ConnectAuthority: "fixture.example:443"},
	}
	if proxy.checkHTTPGate(flow) || flow.Response == nil || flow.Response.StatusCode != http.StatusForbidden {
		t.Fatal("opaque tunnel passed the installed gate")
	}
	flow.ConnContext.Intercept = true
	flow.Response = nil
	if !proxy.checkHTTPGate(flow) {
		t.Fatal("checked CONNECT with TLS inspection was blocked")
	}
}
