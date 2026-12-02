package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/systemservice"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

func TestSystemServiceHelpAndFlags(t *testing.T) {
	runHelp := func(args ...string) string {
		t.Helper()
		var out bytes.Buffer
		cmd := command(&node{home: t.TempDir()})
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		if err := cmd.Execute(); err != nil {
			t.Fatalf("bcn %v failed: %v\n%s", args, err, out.String())
		}
		return out.String()
	}

	rootHelp := runHelp("--help")
	if !strings.Contains(rootHelp, "system-service") {
		t.Fatalf("root --help missing system-service:\n%s", rootHelp)
	}

	groupHelp := runHelp("system-service", "--help")
	for _, sub := range []string{"install", "start", "stop", "restart", "uninstall", "status"} {
		if !strings.Contains(groupHelp, sub) {
			t.Fatalf("system-service --help missing %q:\n%s", sub, groupHelp)
		}
	}

	installHelp := runHelp("system-service", "install", "--help")
	for _, flag := range []string{"--env-file", "--force"} {
		if !strings.Contains(installHelp, flag) {
			t.Fatalf("system-service install --help missing %q:\n%s", flag, installHelp)
		}
	}
}

func TestForegroundRunReadinessAndRestartOverIPC(t *testing.T) {
	// Keep the Unix socket path short so macOS stays well below the 104-byte sun_path limit.
	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	home, err := os.MkdirTemp(base, "bcn-svc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	home = filepath.Clean(home)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if got := systemservice.Health(ctx, home); got != "unreachable" {
		t.Fatalf("health before start = %q, want unreachable", got)
	}

	runErr := make(chan error, 1)
	go func() {
		runErr <- run(ctx, &node{home: home})
	}()

	waitCtx, cancelWait := context.WithTimeout(ctx, 15*time.Second)
	defer cancelWait()
	if got := systemservice.WaitUntilReady(waitCtx, home); got != "ready" {
		cancel()
		t.Fatalf("health after start = %q, want ready (runErr=%v)", got, <-runErr)
	}

	// Unknown method on system-service must return LookupError without stopping the node.
	_, err = ipc.Call(ctx, ipc.Endpoint(home), ipc.Request{Service: "system-service", Method: "nope"})
	var re *ipc.RemoteError
	if !errors.As(err, &re) || re.Type != "LookupError" {
		cancel()
		t.Fatalf("unknown system-service method err = %v, want LookupError", err)
	}

	// Unexpected arguments to restart must return TypeError without stopping the node.
	_, err = ipc.Call(ctx, ipc.Endpoint(home), ipc.Request{Service: "system-service", Method: "restart", Args: []any{"extra"}})
	if !errors.As(err, &re) || re.Type != "TypeError" {
		cancel()
		t.Fatalf("restart with args err = %v, want TypeError", err)
	}

	// system-service.restart ends foreground bcn run cleanly just like Ctrl+C.
	if _, err := ipc.Call(ctx, ipc.Endpoint(home), ipc.Request{Service: "system-service", Method: "restart"}); err != nil {
		cancel()
		t.Fatalf("system-service.restart call failed: %v", err)
	}

	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run returned error after system-service.restart: %v", err)
		}
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatal("foreground bcn run did not exit after system-service.restart")
	}

	if got := systemservice.Health(ctx, home); got != "unreachable" {
		t.Fatalf("health after exit = %q, want unreachable", got)
	}
}
