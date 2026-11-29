package agent

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"encoding/json"
	"github.com/Alexander4731/Vestrail/traffic"
	mproxy "github.com/lqqyt2423/go-mitmproxy/proxy"
)

func startDiagnosticProxy(t *testing.T) *traffic.Traffic {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	proxy, err := traffic.Open(t.TempDir(), address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { proxy.Close() })
	go func() { _ = proxy.Start() }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		connection, err := net.DialTimeout("tcp", address, 50*time.Millisecond)
		if err == nil {
			connection.Close()
			return proxy
		}
		if time.Now().After(deadline) {
			t.Fatal("capture proxy did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDiagnosticTransportPreservesVirtualHostAndCapture(t *testing.T) {
	for _, secure := range []bool{false, true} {
		for _, capture := range []bool{false, true} {
			name := "http"
			if secure {
				name = "https"
			}
			if capture {
				name += "/capture"
			} else {
				name += "/direct"
			}
			t.Run(name, func(t *testing.T) {
				var gotHost, gotPath, gotSNI, metadata string
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					gotHost, gotPath, metadata = r.Host, r.RequestURI, r.Header.Get(mproxy.OriginalHostHeader)
					if r.TLS != nil {
						gotSNI = r.TLS.ServerName
					}
					_, _ = io.WriteString(w, "local fixture")
				})
				var target *httptest.Server
				if secure {
					target = httptest.NewTLSServer(handler)
				} else {
					target = httptest.NewServer(handler)
				}
				defer target.Close()
				rawURL := strings.Replace(target.URL, "127.0.0.1", "localhost", 1) + "/path%2Fpart?q=a%2Bb"
				u, _ := url.Parse(rawURL)
				proxyAddress := ""
				var proxy *traffic.Traffic
				var gateHost, gateIP string
				if capture {
					proxy = startDiagnosticProxy(t)
					proxyAddress = proxy.ProxyAddr()
					proxy.SetHTTPGate(func(ctx context.Context, method, target string, ips ...string) (bool, int, string) {
						gateURL, _ := url.Parse(target)
						gateHost = gateURL.Hostname()
						if len(ips) > 0 {
							gateIP = ips[0]
						}
						return true, 0, ""
					})
				}
				client, err := NewToolSet(nil, "worker").newDiagHTTPClient(proxyAddress, 5*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer client.CloseIdleConnections()
				response, err := client.Get(rawURL)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(response.Body)
				response.Body.Close()
				if err != nil || string(body) != "local fixture" {
					t.Fatalf("response: %s %v", body, err)
				}
				if gotHost != u.Host || gotPath != u.RequestURI() || metadata != "" || secure && gotSNI != "localhost" {
					t.Fatalf("virtual host changed: host=%q path=%q sni=%q metadata=%q", gotHost, gotPath, gotSNI, metadata)
				}
				if proxy != nil {
					if gateHost != "localhost" || gateIP != "127.0.0.1" {
						t.Fatalf("gate host=%q ip=%q", gateHost, gateIP)
					}
					var host, recordedURL string
					if err := proxy.DB().QueryRow(`SELECT host,url FROM exchanges ORDER BY ts DESC LIMIT 1`).Scan(&host, &recordedURL); err != nil {
						t.Fatal(err)
					}
					if host != "localhost" || recordedURL != rawURL {
						t.Fatalf("capture target changed: %q %q", host, recordedURL)
					}
				}
			})
		}
	}
}

func TestDiagnosticTransportRechecksRulesOnReusedConnections(t *testing.T) {
	d, store, id := waveGraph(t)
	ts := NewToolSet(store, "worker")
	ts.SetAssetStore(d.Assets(), d.Assets().Companies())
	ts.taskID = id
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); io.WriteString(w, "fixture") }))
	defer target.Close()
	client, err := ts.newDiagHTTPClient("", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	response, err := client.Get(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, response.Body)
	response.Body.Close()
	rule, err := d.CreateAssetInterceptRule("cidr", "127.0.0.0/8", "fixture", true)
	if err != nil {
		t.Fatal(err)
	}
	defer d.DeleteAssetInterceptRule(rule.ID)
	if response, err = client.Get(target.URL); err == nil {
		response.Body.Close()
		t.Fatal("new rule did not block reused connection")
	}
	if hits.Load() != 1 {
		t.Fatalf("blocked request reached target: %d", hits.Load())
	}
}

func TestDiagnosticTransportFailsOnTaskRuleReadError(t *testing.T) {
	d, store, id := waveGraph(t)
	ts := NewToolSet(store, "worker")
	ts.SetAssetStore(d.Assets(), d.Assets().Companies())
	ts.taskID = id
	// This test runs against the disposable test database. Global rules stay
	// readable while the task-rule query fails; restore the table before cleanup.
	if _, err := d.Exec(`ALTER TABLE task_intercept_rules RENAME TO review_unavailable_task_rules`); err != nil {
		t.Fatal(err)
	}
	defer d.Exec(`ALTER TABLE review_unavailable_task_rules RENAME TO task_intercept_rules`)
	if err := ts.checkTargetURLAllowed(t.Context(), "http://127.0.0.1/"); err == nil || !strings.Contains(err.Error(), "任务禁测规则") {
		t.Fatalf("task rule query did not fail closed: %v", err)
	}
}

func TestDiagnosticToolsBlockResolvedCIDRWithCapture(t *testing.T) {
	d, store, taskID := waveGraph(t)
	ts := NewToolSet(store, "worker")
	ts.SetAssetStore(d.Assets(), d.Assets().Companies())
	ts.taskID = taskID
	ts.artifactDir = t.TempDir()
	if _, err := d.Assets().CreateTaskInterceptRule(taskID, "block", "cidr", "127.0.0.0/8", "fixture", true); err != nil {
		t.Fatal(err)
	}
	var targetHits, proxyHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetHits.Add(1) }))
	defer target.Close()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { proxyHits.Add(1) }))
	defer proxy.Close()
	hostnameURL := strings.Replace(target.URL, "127.0.0.1", "localhost", 1)
	proxyFn := func() string { return proxy.URL }
	authInput, _ := json.Marshal(map[string]any{"url": hostnameURL, "baseline_role": "anonymous", "compare_roles": []string{"anonymous"}})
	result, err := ts.authMatrixReplayTool(proxyFn).Call(t.Context(), authInput, nil)
	if err != nil || !result.IsError || !strings.Contains(result.Flatten(), "资产禁测边界拦截") {
		t.Fatalf("auth: %v %s", err, result.Flatten())
	}
	diffInput, _ := json.Marshal(map[string]any{"mode": "boolean_pair", "url_a": hostnameURL, "url_b": hostnameURL})
	result, err = ts.httpDiffVerifyTool(proxyFn).Call(t.Context(), diffInput, nil)
	if err != nil || !result.IsError || !strings.Contains(result.Flatten(), "资产禁测边界拦截") {
		t.Fatalf("diff: %v %s", err, result.Flatten())
	}
	if targetHits.Load() != 0 || proxyHits.Load() != 0 {
		t.Fatalf("blocked call escaped: target=%d proxy=%d", targetHits.Load(), proxyHits.Load())
	}
}
