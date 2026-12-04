package server

import (
	"context"
	"errors"
	actool "github.com/Autumn-27/norma/tool"
	"strings"
	"testing"
)

type discoveryCleanupFixture struct {
	listErr, closeErr error
	closed            bool
}

func (f *discoveryCleanupFixture) Tools(context.Context) ([]actool.CoreTool, error) {
	return nil, f.listErr
}
func (f *discoveryCleanupFixture) Close() error { f.closed = true; return f.closeErr }

func TestMCPDiscoveryCleanupErrors(t *testing.T) {
	for _, transport := range []string{"stdio", "http", "sse"} {
		t.Run(transport, func(t *testing.T) {
			f := &discoveryCleanupFixture{listErr: errors.New("private-fixture-response"), closeErr: errors.New("local cleanup incomplete")}
			tools, err := listAndCloseMCP(context.Background(), transport, f)
			if tools != nil || !f.closed || !errors.Is(err, f.listErr) || !errors.Is(err, f.closeErr) || strings.Contains(err.Error(), "private-fixture-response") {
				t.Fatalf("incorrect listing or cleanup outcome: %v", err)
			}
			if transport != "stdio" && (!strings.Contains(err.Error(), "客户端连接") || strings.Contains(err.Error(), f.closeErr.Error())) {
				t.Fatalf("incorrect remote close diagnostic: %v", err)
			}
			f = &discoveryCleanupFixture{closeErr: errors.New("local cleanup incomplete")}
			if _, err = listAndCloseMCP(context.Background(), transport, f); !errors.Is(err, f.closeErr) {
				t.Fatal("successful list concealed cleanup failure")
			}
		})
	}
}
