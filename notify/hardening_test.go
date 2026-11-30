package notify

import (
	"errors"
	"net/url"
	"strings"
	"testing"
)

func TestNotificationMetadataDeniedWithLocalRelayEnabled(t *testing.T) {
	t.Setenv(AllowLocalTargetsEnv, "1")
	for _, address := range []string{"100.100.100.200:80", "[fd00:ec2::254]:80", "[64:ff9b::c000:201]:80", "169.254.169.254:80"} {
		if err := blockInternalDial("tcp", address, nil); err == nil {
			t.Fatalf("reserved address accepted: %s", address)
		}
	}
	if err := blockInternalDial("tcp", "127.0.0.1:25", nil); err != nil {
		t.Fatalf("configured local relay blocked: %v", err)
	}
}

func TestNestedNotificationTransportErrorRedactsCredentials(t *testing.T) {
	err := &url.Error{Op: "Post", URL: "https://notify.example/hook?key=fixture-outer",
		Err: &url.Error{Op: "Proxy", URL: "socks5://user:fixture-proxy@proxy.example:1080",
			Err: errors.New("upstream https://target.example/hook/fixture-inner denied")}}
	got := redactTransportError(err)
	if strings.Contains(got, "fixture-") || !strings.Contains(got, "target.example") {
		t.Fatalf("unexpected transport error: %s", got)
	}
}
