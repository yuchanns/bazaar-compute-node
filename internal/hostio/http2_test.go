package hostio

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func http2TestClient(t *testing.T, server *httptest.Server) *http.Client {
	t.Helper()
	s := &service{clients: make(map[uint32]*ownerClient), owners: map[uint32]map[int64]func(){1: {}}}
	oc := s.client(caller{source: 1})
	t.Cleanup(oc.close)
	if oc.transport.HTTP2 == nil || oc.transport.HTTP2.SendPingTimeout <= 0 || oc.transport.HTTP2.PingTimeout <= 0 {
		t.Fatal("HTTP/2 health checks are disabled")
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	oc.transport.TLSClientConfig = &tls.Config{RootCAs: roots, NextProtos: []string{"h2", "http/1.1"}}
	oc.transport.HTTP2.SendPingTimeout = 100 * time.Millisecond
	oc.transport.HTTP2.PingTimeout = 100 * time.Millisecond
	oc.http.Timeout = 5 * time.Second
	return oc.http
}

func http2Response(client *http.Client, req *http.Request) error {
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 2 {
		return errors.New("HTTP/2 was not negotiated")
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func TestHTTP2HealthCheckRecoversBlackholedConnection(t *testing.T) {
	var drop atomic.Bool
	var writes atomic.Int32
	received := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			_, _ = io.Copy(io.Discard, r.Body)
			writes.Add(1)
			// The operation completed, but its response will be lost in the relay.
			drop.Store(true)
			close(received)
		}
		_, _ = io.WriteString(w, "ok")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var sockets sync.Map
	var accepted atomic.Int32
	var wg sync.WaitGroup
	acceptDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(acceptDone)
		for {
			downstream, err := listener.Accept()
			if err != nil {
				return
			}
			n := accepted.Add(1)
			upstream, err := net.Dial("tcp", server.Listener.Addr().String())
			if err != nil {
				downstream.Close()
				return
			}
			sockets.Store(downstream, true)
			sockets.Store(upstream, true)
			relay := func(dst, src net.Conn) {
				defer wg.Done()
				defer dst.Close()
				defer src.Close()
				buf := make([]byte, 32768)
				for {
					count, err := src.Read(buf)
					if count > 0 && !(n == 1 && drop.Load()) {
						if _, e := dst.Write(buf[:count]); e != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}
			wg.Add(2)
			go relay(upstream, downstream)
			go relay(downstream, upstream)
		}
	}()
	t.Cleanup(func() {
		listener.Close()
		<-acceptDone
		sockets.Range(func(k, v any) bool { k.(net.Conn).Close(); return true })
		wg.Wait()
	})
	client := http2TestClient(t, server)
	tr := client.Transport.(*http.Transport)
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, listener.Addr().String())
	}
	warmup, _ := http.NewRequestWithContext(t.Context(), "GET", server.URL, nil)
	if err := http2Response(client, warmup); err != nil {
		t.Fatal(err)
	}
	request, _ := http.NewRequestWithContext(t.Context(), "POST", server.URL, strings.NewReader("message"))
	start := time.Now()
	if err := http2Response(client, request); err == nil {
		t.Fatal("lost response unexpectedly succeeded")
	}
	select {
	case <-received:
	default:
		t.Fatal("server did not receive POST")
	}
	if elapsed := time.Since(start); elapsed >= 4*time.Second {
		t.Fatalf("health check recovery took %v", elapsed)
	}
	if writes.Load() != 1 || accepted.Load() != 1 {
		t.Fatalf("unknown POST was replayed: writes=%d connections=%d", writes.Load(), accepted.Load())
	}
	next, _ := http.NewRequestWithContext(t.Context(), "GET", server.URL, nil)
	if err := http2Response(client, next); err != nil {
		t.Fatal(err)
	}
	if accepted.Load() != 2 {
		t.Fatalf("connections=%d, want 2", accepted.Load())
	}
}

func TestHTTP2CancellationPreservesHealthyConnection(t *testing.T) {
	started := make(chan string, 2)
	release := make(chan struct{})
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			started <- r.URL.Path
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = io.WriteString(w, "ok")
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	client := http2TestClient(t, server)
	warmup, _ := http.NewRequestWithContext(t.Context(), "GET", server.URL, nil)
	if err := http2Response(client, warmup); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	canceled := make(chan error, 1)
	survivor := make(chan error, 1)
	a, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/cancel", nil)
	b, _ := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/survive", nil)
	go func() { canceled <- http2Response(client, a) }()
	go func() { survivor <- http2Response(client, b) }()
	for range 2 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("requests did not start")
		}
	}
	cancel()
	if err := <-canceled; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel result: %v", err)
	}
	// Leave the other stream idle across multiple health checks; PING ACKs keep it alive.
	time.Sleep(500 * time.Millisecond)
	unblock()
	if err := <-survivor; err != nil {
		t.Fatal(err)
	}
	next, _ := http.NewRequestWithContext(t.Context(), "GET", server.URL, nil)
	if err := http2Response(client, next); err != nil {
		t.Fatal(err)
	}
	if connections.Load() != 1 {
		t.Fatalf("healthy connection was replaced: %d", connections.Load())
	}
}
