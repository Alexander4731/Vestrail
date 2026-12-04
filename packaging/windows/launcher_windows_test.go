package main

import (
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestPortableRuntimeMissingFileNamesTheProblem(t *testing.T) {
	root := t.TempDir()
	if err := validatePortableRuntime(root); err == nil || !strings.Contains(err.Error(), "runtime/pgsql/bin/initdb.exe") {
		t.Fatalf("missing runtime was not explained: %v", err)
	}
	for _, relative := range []string{
		"runtime/pgsql/bin/initdb.exe", "runtime/pgsql/bin/postgres.exe", "runtime/pgsql/bin/pg_ctl.exe",
		"runtime/node/node.exe", "runtime/python/python3.exe", "runtime/chrome/chrome.exe",
	} {
		path := filepath.Join(root, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := validatePortableRuntime(root); err != nil {
		t.Fatal(err)
	}
}

func TestPortablePortConflictIsReportedBeforeStartup(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	address := listener.Addr().String()
	if err := validatePortablePorts(address, ""); err == nil || !strings.Contains(err.Error(), address) {
		t.Fatalf("occupied port was not explained: %v", err)
	}
	if err := validatePortablePorts(address, address); err == nil || !strings.Contains(err.Error(), "different ports") {
		t.Fatalf("shared web/proxy port was not explained: %v", err)
	}
	if err := validatePortablePorts("127.0.0.1:0", ""); err != nil {
		t.Fatalf("available port rejected: %v", err)
	}
}

func TestPortableEngineStopsAfterRepeatedStartupFailure(t *testing.T) {
	root := t.TempDir()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.ReadFile(executable)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "vestrail.exe"), binary, 0700); err != nil {
		t.Fatal(err)
	}
	counter := filepath.Join(root, "starts.txt")
	t.Setenv("VESTRAIL_TEST_ENGINE_COUNTER", counter)
	if err := runEngine(root, "-test.run=^TestPortableEngineChild$"); err == nil || !strings.Contains(err.Error(), "three times") {
		t.Fatalf("startup failures must terminate with a useful error: %v", err)
	}
	starts, err := os.ReadFile(counter)
	if err != nil || string(starts) != "3" {
		t.Fatalf("expected exactly three starts, got %q: %v", starts, err)
	}
}

func TestPortableEngineChild(t *testing.T) {
	counter := os.Getenv("VESTRAIL_TEST_ENGINE_COUNTER")
	if counter == "" {
		return
	}
	previous, _ := os.ReadFile(counter)
	starts, _ := strconv.Atoi(string(previous))
	if err := os.WriteFile(counter, []byte(strconv.Itoa(starts+1)), 0600); err != nil {
		os.Exit(2)
	}
	os.Exit(1)
}
