package notify

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
)

type unusualTransport struct{}

func (unusualTransport) RoundTrip(*http.Request) (*http.Response, error) { panic("unused") }

func TestNotificationRouteDialGuards(t *testing.T) {
	t.Setenv(AllowLocalTargetsEnv, "")
	for _, base := range []http.RoundTripper{http.DefaultTransport, unusualTransport{}} {
		for _, environment := range []bool{false, true} {
			transport := newNotifyTransport(base, environment)
			defer transport.CloseIdleConnections()
			if (transport.Proxy != nil) != environment {
				t.Fatal("unexpected proxy selection")
			}
			conn, err := transport.DialContext(context.Background(), "tcp", "127.0.0.1:9")
			if conn != nil {
				conn.Close()
			}
			if err == nil {
				t.Fatal("loopback dial must be blocked")
			}
		}
	}
}

func TestNotificationDirectAndInvalidRoute(t *testing.T) {
	t.Setenv(AllowLocalTargetsEnv, "1")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	received := 0
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { received++; w.Write([]byte(`{"ok":true}`)) }))
	defer target.Close()
	if _, err := doJSON(WithHTTPRoute(t.Context(), "direct"), "POST", target.URL, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := doJSON(WithHTTPRoute(t.Context(), "invalid"), "POST", target.URL, nil, nil); err == nil {
		t.Fatal("unknown route accepted")
	}
	if received != 1 {
		t.Fatalf("received %d requests", received)
	}
	if directHTTPClient.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("direct client inherited proxy")
	}
	for _, client := range []*http.Client{directHTTPClient, environmentHTTPClient} {
		old, _ := http.NewRequest("POST", "https://example.com/send", nil)
		for _, address := range []string{"http://example.com/send", "https://other.example/send"} {
			next, _ := http.NewRequest("GET", address, nil)
			if client.CheckRedirect(next, []*http.Request{old}) == nil {
				t.Fatal("unsafe redirect accepted")
			}
		}
	}
}

func TestNotificationHTTPSProxyPinsDestination(t *testing.T) {
	t.Setenv(AllowLocalTargetsEnv, "")
	var connects atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != "192.0.2.10:443" {
			t.Errorf("unexpected proxy request: %s %s", r.Method, r.Host)
		}
		connects.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	base := newNotifyTransport(http.DefaultTransport, true)
	// The fixture proxy listens locally. The destination policy remains enabled.
	base.DialContext = (&net.Dialer{}).DialContext
	transport := &environmentNotifyTransport{
		Transport: base,
		proxy:     func(*http.Request) (*url.URL, error) { return proxyURL, nil },
		lookup: func(context.Context, string, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("192.0.2.10")}, nil
		},
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://notify.example/hook", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transport.RoundTrip(request); err == nil || connects.Load() != 1 {
		t.Fatalf("expected a single pinned request to the fixture proxy: connects=%d, err=%v", connects.Load(), err)
	}
	transport.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	if _, err := transport.RoundTrip(request); err == nil || connects.Load() != 1 {
		t.Fatalf("a protected destination must be rejected before proxying: connects=%d, err=%v", connects.Load(), err)
	}
}

func TestNotificationEnvironmentProxyDelivery(t *testing.T) {
	if os.Getenv("VESTRAIL_NOTIFY_PROXY_CHILD") == "1" {
		if _, err := doJSON(WithHTTPRoute(t.Context(), "legacy_environment"), "POST", "http://notification.invalid/hook", nil, map[string]string{"text": "fixture"}); err != nil {
			t.Fatal(err)
		}
		return
	}
	var received atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Host != "notification.invalid" || r.URL.Path != "/hook" {
			t.Errorf("unexpected proxy target: %s", r.URL)
		}
		received.Add(1)
		w.Write([]byte(`{"ok":true}`))
	}))
	defer proxy.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestNotificationEnvironmentProxyDelivery$")
	cmd.Env = append(os.Environ(), "VESTRAIL_NOTIFY_PROXY_CHILD=1", AllowLocalTargetsEnv+"=1", "HTTP_PROXY="+proxy.URL, "http_proxy="+proxy.URL, "NO_PROXY=", "no_proxy=")
	if raw, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("proxy delivery: %v %s", err, raw)
	}
	if received.Load() != 1 {
		t.Fatal("environment route bypassed proxy")
	}
}
