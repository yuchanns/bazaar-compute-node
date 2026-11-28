package ipc_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

func TestCallAdminPreservesPostConnectTimeoutError(t *testing.T) {
	home := t.TempDir()
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	var handlerExecuted atomic.Bool
	release := make(chan struct{})
	defer close(release)

	srv.Register("control.call", func(ctx context.Context, _ ipc.SessionClaims, _ json.RawMessage) (any, error) {
		handlerExecuted.Store(true)
		select {
		case <-release:
			return map[string]any{"ok": true}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	tok := srv.IssueToken(ipc.SessionClaims{IsAdmin: true})
	if err := ipc.WriteAdminEndpoint(home, srv.Endpoint(), tok); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	srv.Start(ctx)

	// Call with a short client timeout while the reachable server handler is already running.
	// CallAdmin MUST report online=true with a non-nil error (NOT online=false, err=nil).
	reqCtx, reqCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer reqCancel()
	online, callErr := ipc.CallAdmin(reqCtx, home, "config.save", map[string]any{}, nil)
	if !handlerExecuted.Load() {
		t.Fatal("expected server control.call handler to have received the request")
	}
	if !online || callErr == nil {
		t.Fatalf("expected (online=true, err!=nil) after request reached running node and timed out, got online=%v err=%v", online, callErr)
	}
}

func TestCallAdminTreatsStaleUnreachableEndpointAsOffline(t *testing.T) {
	home := t.TempDir()
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	tok := srv.IssueToken(ipc.SessionClaims{IsAdmin: true})
	if err := ipc.WriteAdminEndpoint(home, srv.Endpoint(), tok); err != nil {
		t.Fatal(err)
	}
	// Close the listener while leaving admin-ipc.json behind (simulating a crashed node).
	_ = srv.Close()

	online, callErr := ipc.CallAdmin(context.Background(), home, "config.get", nil, nil)
	if online || callErr != nil {
		t.Fatalf("expected (online=false, err=nil) for unreachable stale endpoint, got online=%v err=%v", online, callErr)
	}
}

func TestCallCancelsPromptlyAfterConnecting(t *testing.T) {
	home := t.TempDir()
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)

	srv.Register("slow.op", func(ctx context.Context, _ ipc.SessionClaims, _ json.RawMessage) (any, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return map[string]any{"ok": true}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	tok := srv.IssueToken(ipc.SessionClaims{AgentID: "a1"})
	srv.Start(t.Context())

	callCtx, callCancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		var out map[string]any
		done <- ipc.Call(callCtx, srv.Endpoint(), tok, "slow.op", map[string]any{}, &out)
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server handler to start")
	}

	start := time.Now()
	callCancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Call took %v to unblock after cancellation", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ipc.Call remained blocked after caller context was canceled")
	}
}
