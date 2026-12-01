package selfupdate

import (
	"net/http"
	"testing"
)

func TestUpdateOnlyAllowsStandardHTTPSReleaseRoutes(t *testing.T) {
	for _, raw := range []string{
		"https://github.com/releases",
		"https://api.github.com:443/releases",
		"https://objects.githubusercontent.com/archive",
	} {
		req, err := http.NewRequest(http.MethodGet, raw, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := NewClient("").CheckRedirect(req, nil); err != nil {
			t.Fatalf("standard HTTPS route %s rejected: %v", raw, err)
		}
	}
	for _, raw := range []string{
		"https://github.com:8443/releases",
		"https://fixture@api.github.com/releases",
		"http://github.com/releases",
		"https://example.invalid/releases",
	} {
		req, err := http.NewRequest(http.MethodGet, raw, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := NewClient("").CheckRedirect(req, nil); err == nil {
			t.Fatalf("nonstandard HTTPS route accepted: %s", raw)
		}
	}
}
