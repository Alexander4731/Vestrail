package intercept

import "testing"

func TestProxyGateDeniesWhenScopeRulesUnavailable(t *testing.T) {
	gate := New(nil)
	allowed, status, _ := gate.EvaluateHTTPRequest(t.Context(), "GET", "https://fixture.example/")
	if allowed || status != 403 {
		t.Fatalf("gate allowed request without scope rules: allowed=%v status=%d", allowed, status)
	}
}
