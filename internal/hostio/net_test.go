package hostio

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestWebSocketDialPreservesRFC6455HeaderCasing(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	rawHeadersCh := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		r := bufio.NewReader(conn)
		var lines []string
		var wsKey string
		var sawExactKey, sawExactVersion bool
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				break
			}
			lines = append(lines, trimmed)
			if strings.HasPrefix(trimmed, "Sec-WebSocket-Key:") {
				sawExactKey = true
				wsKey = strings.TrimSpace(strings.TrimPrefix(trimmed, "Sec-WebSocket-Key:"))
			}
			if strings.HasPrefix(trimmed, "Sec-WebSocket-Version:") {
				sawExactVersion = true
			}
		}
		rawHeadersCh <- strings.Join(lines, "\n")
		if !sawExactKey || !sawExactVersion || wsKey == "" {
			_, _ = conn.Write([]byte("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"))
			return
		}
		h := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		accept := base64.StdEncoding.EncodeToString(h[:])
		resp := fmt.Sprintf(
			"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
			accept,
		)
		_, _ = conn.Write([]byte(resp))
		// Keep connection open briefly until the client closes it.
		buf := make([]byte, 16)
		_, _ = conn.Read(buf)
	}()

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	oc := &ownerClient{http: &http.Client{Transport: tr}, transport: tr}
	defer oc.close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	wsConn, resp, err := websocket.Dial(ctx, "ws://"+ln.Addr().String(), &websocket.DialOptions{
		HTTPClient: wsClient(oc),
		HTTPHeader: http.Header{"Sec-WebSocket-Protocol": {"chat"}},
	})
	if err != nil {
		t.Fatalf("websocket.Dial failed: %v", err)
	}
	defer wsConn.CloseNow()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	raw := <-rawHeadersCh
	if strings.Contains(raw, "Sec-Websocket-") {
		t.Fatalf("expected RFC 6455 Sec-WebSocket-* casing, got:\n%s", raw)
	}
	for _, want := range []string{"Sec-WebSocket-Key:", "Sec-WebSocket-Version: 13", "Sec-WebSocket-Protocol: chat"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("missing %q in raw headers:\n%s", want, raw)
		}
	}
}
