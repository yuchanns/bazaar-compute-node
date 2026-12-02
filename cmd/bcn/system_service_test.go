package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/systemservice"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

func TestSystemServiceCLIAndForegroundRestart(t *testing.T) {
	var out bytes.Buffer
	cmd := command(&node{home: t.TempDir()})
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"system-service", "--help"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"install", "start", "stop", "restart", "uninstall", "status"} {
		if !strings.Contains(out.String(), sub) {
			t.Fatalf("system-service --help missing %q", sub)
		}
	}

	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	home, err := os.MkdirTemp(base, "bcn-svc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if got := systemservice.Health(ctx, home); got != "unreachable" {
		t.Fatalf("health before start = %q, want unreachable", got)
	}

	runErr := make(chan error, 1)
	go func() { runErr <- run(ctx, &node{home: home}) }()

	waitCtx, cancelWait := context.WithTimeout(ctx, 15*time.Second)
	defer cancelWait()
	if got := systemservice.WaitUntilReady(waitCtx, home); got != "ready" {
		cancel()
		t.Fatalf("health after start = %q, want ready (runErr=%v)", got, <-runErr)
	}

	var re *ipc.RemoteError
	if gotVer, err := ipc.Call(ctx, ipc.Endpoint(home), ipc.Request{Service: "node", Method: "version"}); err != nil || gotVer != version {
		cancel()
		t.Fatalf("node.version = %v err=%v, want %q", gotVer, err, version)
	}
	if _, err := ipc.Call(ctx, ipc.Endpoint(home), ipc.Request{Service: "system-service", Method: "nope"}); !errors.As(err, &re) || re.Type != "LookupError" {
		cancel()
		t.Fatalf("unknown method err = %v, want LookupError", err)
	}
	if _, err := ipc.Call(ctx, ipc.Endpoint(home), ipc.Request{Service: "system-service", Method: "restart"}); err != nil {
		cancel()
		t.Fatalf("system-service.restart failed: %v", err)
	}
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run returned error after restart: %v", err)
		}
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatal("foreground bcn run did not exit after system-service.restart")
	}
}
