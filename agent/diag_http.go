package agent

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Alexander4731/Vestrail/db"
	mproxy "github.com/lqqyt2423/go-mitmproxy/proxy"
)

// Diagnostic requests are checked at the transport boundary, including requests
// on reused connections. The checked IP is also the transport/proxy destination;
// Host and TLS SNI retain the original virtual host.
type diagnosticTransport struct {
	assets       *db.AssetStore
	taskID       int64
	base         *http.Transport
	forwardProxy bool
	mu           sync.Mutex
	transports   map[string]*http.Transport
}

func (t *ToolSet) allowedTargetIPs(ctx context.Context, target *url.URL) ([]net.IPAddr, error) {
	if t == nil {
		return allowedAssetTargetIPs(ctx, target, nil, 0)
	}
	return allowedAssetTargetIPs(ctx, target, t.as, t.taskID)
}

func allowedAssetTargetIPs(ctx context.Context, target *url.URL, assets *db.AssetStore, taskID int64) ([]net.IPAddr, error) {
	if target == nil || target.Hostname() == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return nil, fmt.Errorf("目标 URL 必须是合法的 http:// 或 https:// 地址")
	}
	host := strings.TrimSuffix(strings.ToLower(target.Hostname()), ".")
	var blocks, allows []db.AssetInterceptRule
	if assets != nil {
		var err error
		blocks, err = assets.ListAssetInterceptRules()
		if err != nil {
			return nil, fmt.Errorf("读取全局禁测规则失败: %w", err)
		}
		if taskID > 0 {
			taskBlocks, taskAllows, err := assets.TaskInterceptRulesSplit(taskID)
			if err != nil {
				return nil, fmt.Errorf("读取任务禁测规则失败: %w", err)
			}
			blocks = append(blocks, taskBlocks...)
			allows = taskAllows
		}
	}
	var domains []string
	if net.ParseIP(host) == nil {
		domains = []string{host}
	}
	urls := []string{target.String()}
	if decision := db.EvaluateAssetGate(blocks, nil, domains, nil, urls); !decision.Allowed {
		return nil, fmt.Errorf("[资产禁测边界拦截] %s (%s)", decision.Reason, host)
	}
	addresses, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("解析目标地址失败: %w", err)
	}
	if len(addresses) == 0 {
		return nil, fmt.Errorf("目标没有可连接的 IP 地址: %s", host)
	}
	for _, address := range addresses {
		pinnedURL := *target
		pinnedURL.Host = address.IP.String()
		if strings.Contains(pinnedURL.Host, ":") {
			pinnedURL.Host = "[" + pinnedURL.Host + "]"
		}
		if target.Port() != "" {
			pinnedURL.Host = net.JoinHostPort(address.IP.String(), target.Port())
		}
		candidates := append([]string{pinnedURL.String()}, urls...)
		if decision := db.EvaluateAssetGate(blocks, allows, domains, []string{address.IP.String()}, candidates); !decision.Allowed {
			return nil, fmt.Errorf("[资产禁测边界拦截] %s (%s → %s)", decision.Reason, host, address.IP)
		}
	}
	return addresses, nil
}

func (t *ToolSet) checkTargetURLAllowed(ctx context.Context, rawURL string) error {
	target, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return fmt.Errorf("目标 URL 无效: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	_, err = t.allowedTargetIPs(ctx, target)
	return err
}

// NewAssetGatedHTTPTransport applies the global and task deny rules before
// sending an HTTP request and binds the selected address to that decision.
func NewAssetGatedHTTPTransport(base *http.Transport, assets *db.AssetStore, taskID int64, forwardProxy bool) *diagnosticTransport {
	return &diagnosticTransport{
		assets: assets, taskID: taskID, base: base, forwardProxy: forwardProxy,
		transports: make(map[string]*http.Transport),
	}
}

func (d *diagnosticTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	addresses, err := allowedAssetTargetIPs(request.Context(), request.URL, d.assets, d.taskID)
	if err != nil {
		return nil, err
	}
	// Use a per-origin transport so SNI stays correct without mutating a shared
	// TLS config. Each tool call has a bounded number of target origins.
	key := request.URL.Scheme + "://" + request.URL.Host
	d.mu.Lock()
	transport := d.transports[key]
	if transport == nil {
		transport = d.base.Clone()
		if transport.TLSClientConfig == nil {
			transport.TLSClientConfig = &tls.Config{}
		}
		transport.TLSClientConfig.ServerName = request.URL.Hostname()
		d.transports[key] = transport
	}
	d.mu.Unlock()
	port := request.URL.Port()
	if port == "" {
		port = "80"
		if request.URL.Scheme == "https" {
			port = "443"
		}
	}
	// Prefer IPv4 when present. Do not replay a request against another address
	// after a transport error: a state-changing request might have reached it.
	address := addresses[0]
	for _, candidate := range addresses {
		if candidate.IP.To4() != nil {
			address = candidate
			break
		}
	}
	pinned := request.Clone(request.Context())
	pinned.URL.Host = net.JoinHostPort(address.String(), port)
	pinned.Host = request.Host
	if pinned.Host == "" {
		pinned.Host = request.URL.Host
	}
	if request.URL.Scheme == "http" && d.forwardProxy {
		// WriteProxy normally substitutes Request.Host into the absolute URI.
		// An opaque absolute URI keeps the checked destination independent of the
		// HTTP Host header, using standard forward-proxy request syntax.
		path := pinned.URL.EscapedPath()
		if path == "" {
			path = "/"
		}
		pinned.URL.Opaque = "http://" + pinned.URL.Host + path
		// net/http parses absolute proxy URIs using their authority as Host.
		// The capture proxy consumes this metadata before forwarding upstream.
		pinned.Header.Set(mproxy.OriginalHostHeader, pinned.Host)
	}
	return transport.RoundTrip(pinned)
}

func (d *diagnosticTransport) CloseIdleConnections() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, transport := range d.transports {
		transport.CloseIdleConnections()
	}
}

func (t *ToolSet) newDiagHTTPClient(proxyAddr string, timeout time.Duration) (*http.Client, error) {
	base := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	forwardProxy := false
	if strings.TrimSpace(proxyAddr) != "" {
		proxy, err := url.Parse(proxyAddr)
		if err != nil || proxy.Hostname() == "" || (proxy.Scheme != "http" && proxy.Scheme != "https" && proxy.Scheme != "socks5" && proxy.Scheme != "socks5h") {
			return nil, fmt.Errorf("HTTP 诊断代理地址无效")
		}
		base.Proxy = http.ProxyURL(proxy)
		forwardProxy = proxy.Scheme == "http" || proxy.Scheme == "https"
	}
	var assets *db.AssetStore
	var taskID int64
	if t != nil {
		assets, taskID = t.as, t.taskID
	}
	return &http.Client{
		Transport:     NewAssetGatedHTTPTransport(base, assets, taskID, forwardProxy),
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}
