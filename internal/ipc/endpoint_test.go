//go:build !windows

package ipc

import (
	"net"
	"os"
	"strings"
	"sync"
	"testing"
)

func TestPipeName(t *testing.T) {
	// Deterministic UUIDv5 of the resolved, case-folded home path.
	want := `\\.\pipe\bcn-` + "a36a89ce6b4f5501a1bfaa3f8b22314b"
	if got := pipeName("/no/such/home/.bcn"); got != want {
		t.Fatalf("pipe %s, want %s", got, want)
	}
	if pipeName("/No/Such/Home/.BCN") != pipeName("/no/such/home/.bcn") {
		t.Fatal("pipe name depends on case")
	}
}

func TestConcurrentUnixListenAllowsExactlyOneOwner(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-lock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	endpoint := Endpoint(home)

	const racers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var listeners []net.Listener
	var errs []error

	for range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			l, err := listen(endpoint)
			mu.Lock()
			if err != nil {
				errs = append(errs, err)
			} else {
				listeners = append(listeners, l)
			}
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()

	for _, l := range listeners {
		defer l.Close()
	}
	if len(listeners) != 1 {
		t.Fatalf("winners = %d, want 1 (errs=%v)", len(listeners), errs)
	}
	if len(errs) != racers-1 {
		t.Fatalf("rejections = %d, want %d", len(errs), racers-1)
	}
	for _, err := range errs {
		if !strings.Contains(err.Error(), "served by another node") {
			t.Fatalf("unexpected rejection error: %v", err)
		}
	}

	// The winning listener must still own the live socket.
	conn, err := net.Dial("unix", endpoint)
	if err != nil {
		t.Fatalf("winning socket is not dialable: %v", err)
	}
	conn.Close()

	// After the winner closes, a new owner can bind the endpoint cleanly.
	if err := listeners[0].Close(); err != nil {
		t.Fatal(err)
	}
	next, err := listen(endpoint)
	if err != nil {
		t.Fatalf("listen after close failed: %v", err)
	}
	next.Close()
}

func TestClaimExclusiveAndHandoff(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-claim-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	endpoint := Endpoint(home)

	release, err := Claim(endpoint)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := Claim(endpoint); err == nil || !strings.Contains(err.Error(), "served by another node") {
		t.Fatalf("second Claim while held = %v, want served by another node", err)
	}
	// Early release frees the endpoint cleanly (simulating startup failure before server Init).
	release()
	release()

	release2, err := Claim(endpoint)
	if err != nil {
		t.Fatalf("Claim after release: %v", err)
	}
	l, err := takeOrListen(endpoint)
	if err != nil {
		release2()
		t.Fatalf("takeOrListen: %v", err)
	}
	// Once handed off, release2 must not close the active listener.
	release2()
	if _, err := Claim(endpoint); err == nil || !strings.Contains(err.Error(), "served by another node") {
		l.Close()
		t.Fatalf("Claim while handed-off listener active = %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	release3, err := Claim(endpoint)
	if err != nil {
		t.Fatalf("Claim after listener close: %v", err)
	}
	release3()
}
