package ipc

import (
	"context"
	"testing"
	"time"
)

func TestServerCloseInterruptsIncompleteRequest(t *testing.T) {
	home := t.TempDir()
	srv, err := NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	srv.Start(t.Context())

	// Open a raw local connection and send a partial (non-newline-terminated) request.
	dialCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	conn, err := dialLocal(dialCtx, srv.Endpoint())
	if err != nil {
		_ = srv.Close()
		t.Fatalf("dialLocal failed: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte(`{"method":"incomplete"`)); err != nil {
		_ = srv.Close()
		t.Fatalf("write partial request failed: %v", err)
	}

	// Give the server accept loop a brief moment to accept and block in scanner.Scan().
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	closed := make(chan error, 1)
	go func() {
		closed <- srv.Close()
	}()

	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Server.Close returned error: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("Server.Close stalled for %v on incomplete request", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Server.Close blocked waiting on incomplete client request")
	}
}
