package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The fixture never dials a network, runs tools, or prints environment values.
func TestStdioFixture(t *testing.T) {
	mode := os.Getenv("MCP_FIXTURE_MODE")
	if mode == "" {
		t.Skip("subprocess only")
	}
	if mode == "early-exit" {
		os.Exit(9)
	}
	if mode == "idle" {
		time.Sleep(15 * time.Second)
		os.Exit(0)
	}
	if _, ok := os.LookupEnv("MCP_UNREQUESTED_MARKER"); ok || os.Getenv("MCP_EXPLICIT_MARKER") != "fixture" {
		os.Exit(22)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestStdioFixture$")
	child.Env, _ = pluginEnvironment(map[string]string{"MCP_FIXTURE_MODE": "idle"})
	if child.Start() != nil {
		os.Exit(23)
	}
	// A non-empty complete file announces both processes to the test.
	if err := os.WriteFile(os.Getenv("MCP_PID_FILE"), []byte(fmt.Sprintf("%d %d", os.Getpid(), child.Process.Pid)), 0600); err != nil {
		os.Exit(24)
	}
	dec := json.NewDecoder(bufio.NewReader(os.Stdin))
	for {
		var req rpcRequest
		if err := dec.Decode(&req); err != nil {
			break
		}
		if req.ID == 0 {
			continue
		}
		if mode == "no-handshake" {
			time.Sleep(15 * time.Second)
			os.Exit(25)
		}
		fmt.Fprintf(os.Stdout, "{\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{}}\n", req.ID)
	}
	if mode == "nonzero" {
		child.Process.Kill()
		child.Wait()
		os.Exit(7)
	}
	if mode == "graceful" {
		child.Process.Kill()
		child.Wait()
		os.Exit(0)
	}
	time.Sleep(15 * time.Second)
	os.Exit(0)
}

func fixture(t *testing.T, mode string) (map[string]string, string) {
	t.Helper()
	t.Setenv("MCP_UNREQUESTED_MARKER", "must-not-propagate")
	path := filepath.Join(t.TempDir(), "pids")
	return map[string]string{"MCP_FIXTURE_MODE": mode, "MCP_EXPLICIT_MARKER": "fixture", "MCP_PID_FILE": path}, path
}

func observeFixture(t *testing.T, path string) []func() bool {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if ids := strings.Fields(string(data)); err == nil && len(ids) == 2 {
			var exited []func() bool
			for _, id := range ids {
				pid, err := strconv.Atoi(id)
				if err != nil || pid <= 0 {
					t.Fatalf("invalid fixture pid: %q", id)
				}
				exited = append(exited, observeProcess(t, pid))
			}
			return exited
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("fixture did not start")
	return nil
}

func TestStdioScopedClose(t *testing.T) {
	start := func(mode string) (*Client, []func() bool) {
		env, path := fixture(t, mode)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := NewStdioClient(ctx, "fixture", os.Args[0], env, "-test.run=^TestStdioFixture$")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c, observeFixture(t, path)
	}
	a, aExited := start("force")
	b, bExited := start("graceful")
	done := make(chan error, 2)
	started := time.Now()
	go func() { done <- a.Close() }()
	go func() { done <- a.Close() }()
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(closeBudget + 2*time.Second):
			t.Fatal("Close exceeded budget")
		}
	}
	if time.Since(started) > closeBudget+time.Second {
		t.Fatal("slow successful close")
	}
	for _, exited := range aExited {
		if !exited() {
			t.Fatal("owned process still alive")
		}
	}
	for _, exited := range bExited {
		if exited() {
			t.Fatal("unrelated fixture exited")
		}
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	for _, exited := range bExited {
		if !exited() {
			t.Fatal("graceful exit not observed")
		}
	}
}

func TestStdioHandshakeCancellation(t *testing.T) {
	env, path := fixture(t, "no-handshake")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := NewStdioClient(ctx, "fixture", os.Args[0], env, "-test.run=^TestStdioFixture$")
		done <- err
	}()
	exited := observeFixture(t, path)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handshake error: %v", err)
		}
	case <-time.After(closeBudget + 2*time.Second):
		t.Fatal("handshake cleanup exceeded budget")
	}
	for _, gone := range exited {
		if !gone() {
			t.Fatal("handshake failure leaked process")
		}
	}
}

func TestStdioPreservesUnexpectedExit(t *testing.T) {
	env, _ := fixture(t, "nonzero")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := NewStdioClient(ctx, "fixture", os.Args[0], env, "-test.run=^TestStdioFixture$")
	if err != nil {
		t.Fatal(err)
	}
	err = c.Close()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 7 {
		t.Fatalf("unexpected exit lost: %v", err)
	}
	if c.Close() != err {
		t.Fatal("repeated close changed failure")
	}
}

func TestExplicitEnvironmentKeys(t *testing.T) {
	env, err := pluginEnvironment(map[string]string{"Marker": "a", "marker": "b"})
	if runtime.GOOS == "windows" {
		if err == nil {
			t.Fatal("ambiguous case-insensitive overrides accepted")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(env, "\n")
	if !strings.Contains(got, "Marker=a") || !strings.Contains(got, "marker=b") {
		t.Fatal("case-sensitive keys merged")
	}
}

func TestStdioEarlyExit(t *testing.T) {
	env, _ := fixture(t, "early-exit")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := NewStdioClient(ctx, "fixture", os.Args[0], env, "-test.run=^TestStdioFixture$")
	var exit *exec.ExitError
	if c != nil || !errors.As(err, &exit) || exit.ExitCode() != 9 {
		t.Fatalf("startup exit lost: %v", err)
	}
}
