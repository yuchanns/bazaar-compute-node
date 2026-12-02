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

func TestSystemServiceCLIAndManagedRestart(t *testing.T) {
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

	out.Reset()
	cmd = command(&node{home: t.TempDir()})
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"upgrade", "--help"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"--check", "--version", "--prerelease", "--no-restart"} {
		if !strings.Contains(out.String(), flag) {
			t.Fatalf("upgrade --help missing %q", flag)
		}
	}

	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}

	// Foreground run (BCN_SYSTEM_SERVICE unset) must not expose system-service.restart
	// so `bcn upgrade` never kills an unmanaged process.
	t.Setenv("BCN_SYSTEM_SERVICE", "")
	fgHome, err := os.MkdirTemp(base, "bcn-fg-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(fgHome) })
	fgCtx, cancelFG := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelFG()
	fgDone := make(chan error, 1)
	go func() { fgDone <- run(fgCtx, &node{home: fgHome}) }()
	if got := systemservice.WaitUntilReady(fgCtx, fgHome); got != "ready" {
		cancelFG()
		t.Fatalf("foreground health = %q, want ready (runErr=%v)", got, <-fgDone)
	}
	var re *ipc.RemoteError
	if _, err := ipc.Call(fgCtx, ipc.Endpoint(fgHome), ipc.Request{Service: "system-service", Method: "restart"}); !errors.As(err, &re) || re.Type != "LookupError" {
		cancelFG()
		t.Fatalf("foreground system-service.restart err = %v, want LookupError", err)
	}
	if requestSystemServiceRestart(fgCtx, fgHome) {
		cancelFG()
		t.Fatal("requestSystemServiceRestart unexpectedly succeeded on foreground node")
	}
	if got := systemservice.Health(fgCtx, fgHome); got != "ready" {
		cancelFG()
		t.Fatalf("foreground health after restart attempt = %q, want ready", got)
	}
	cancelFG()
	if err := <-fgDone; err != nil {
		t.Fatalf("foreground run returned error: %v", err)
	}

	// Managed run (BCN_SYSTEM_SERVICE=1) exposes system-service.restart and exits cleanly.
	t.Setenv("BCN_SYSTEM_SERVICE", "1")
	svcHome, err := os.MkdirTemp(base, "bcn-svc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(svcHome) })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if got := systemservice.Health(ctx, svcHome); got != "unreachable" {
		t.Fatalf("health before start = %q, want unreachable", got)
	}

	runErr := make(chan error, 1)
	go func() { runErr <- run(ctx, &node{home: svcHome}) }()

	waitCtx, cancelWait := context.WithTimeout(ctx, 15*time.Second)
	defer cancelWait()
	if got := systemservice.WaitUntilReady(waitCtx, svcHome); got != "ready" {
		cancel()
		t.Fatalf("health after start = %q, want ready (runErr=%v)", got, <-runErr)
	}

	if _, err := ipc.Call(ctx, ipc.Endpoint(svcHome), ipc.Request{Service: "system-service", Method: "nope"}); !errors.As(err, &re) || re.Type != "LookupError" {
		cancel()
		t.Fatalf("unknown method err = %v, want LookupError", err)
	}
	if !requestSystemServiceRestart(ctx, svcHome) {
		cancel()
		t.Fatal("requestSystemServiceRestart failed on managed node")
	}
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run returned error after restart: %v", err)
		}
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatal("managed bcn run did not exit after system-service.restart")
	}
}
