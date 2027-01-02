package hostio

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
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

func TestWebSocketHTTPStatusSubprotocolsMaxBytesAndGracefulClose(t *testing.T) {
	const script = `
local bcn = require "bcn"
local websocket = require "bcn.websocket"

bcn.start({
	dial_err = function(url, opts)
		local ok, err = pcall(websocket.connect, url, opts)
		if ok then
			err:close()
			return true, "", 0
		end
		return false, type(err) == "table" and err.code or "", type(err) == "table" and err.status or 0, tostring(err)
	end,
	roundtrip_close = function(url, subproto, code, reason)
		local ws = websocket.connect(url, { subprotocols = { subproto }, max_message_bytes = 64 })
		ws:send("ping", false)
		local msg, bin = ws:receive()
		ws:close(code, reason)
		return msg, bin
	end,
	recv_oversize = function(url)
		local ws = websocket.connect(url, { max_message_bytes = 32 })
		local msg, reason = ws:receive()
		ws:close()
		return msg == nil, reason
	end,
	to_be_closed_on_err = function(url)
		local ok = pcall(function()
			local ws <close> = websocket.connect(url)
			ws:send("hi", false)
			error("boom")
		end)
		return ok
	end,
	invalid_close_then_valid_close = function(url)
		local ws = websocket.connect(url)
		ws:send("hi", false)
		local ok_bad, bad_err = pcall(ws.close, ws, "not-a-code")
		ws:close(1000, "recovered")
		return ok_bad, type(bad_err) == "table" and bad_err.code or tostring(bad_err)
	end,
})
`
	closeCh := make(chan websocket.CloseError, 4)
	subprotoCh := make(chan string, 2)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/unauth":
			http.Error(w, "denied", http.StatusUnauthorized)
		case "/ratelimit":
			http.Error(w, "slow down", http.StatusTooManyRequests)
		case "/echo":
			c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
				Subprotocols: []string{"starlink.v2"},
			})
			if err != nil {
				return
			}
			defer c.CloseNow()
			subprotoCh <- c.Subprotocol()
			mt, data, err := c.Read(r.Context())
			if err != nil {
				return
			}
			_ = c.Write(r.Context(), mt, append([]byte("ack:"), data...))
			// Wait for client's RFC 6455 Close frame.
			_, _, rerr := c.Read(r.Context())
			var ce websocket.CloseError
			if errorsAsCloseError(rerr, &ce) {
				closeCh <- ce
			} else {
				closeCh <- websocket.CloseError{Code: websocket.StatusAbnormalClosure, Reason: fmt.Sprint(rerr)}
			}
		case "/oversize":
			c, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer c.CloseNow()
			_ = c.Write(r.Context(), websocket.MessageText, []byte(strings.Repeat("x", 128)))
			_, _, rerr := c.Read(r.Context())
			var ce websocket.CloseError
			if errorsAsCloseError(rerr, &ce) {
				closeCh <- ce
			}
		case "/tbc":
			c, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer c.CloseNow()
			_, _, _ = c.Read(r.Context())
			_, _, rerr := c.Read(r.Context())
			var ce websocket.CloseError
			if errorsAsCloseError(rerr, &ce) {
				closeCh <- ce
			}
		}
	}))
	defer srv.Close()

	_, addr, call := startHostIOTestPlugin(t, script)
	wsBase := "ws" + strings.TrimPrefix(srv.URL, "http")

	// 1. Non-101 401 and 429 return CodeHTTPStatus + {status}
	res401, err := call(addr, "dial_err", wsBase+"/unauth")
	if err != nil || res401[0] != false || res401[1] != CodeHTTPStatus || res401[2] != int64(401) {
		t.Fatalf("401 dial = %v %v, want false/http_status/401", res401, err)
	}
	res429, err := call(addr, "dial_err", wsBase+"/ratelimit")
	if err != nil || res429[0] != false || res429[1] != CodeHTTPStatus || res429[2] != int64(429) {
		t.Fatalf("429 dial = %v %v, want false/http_status/429", res429, err)
	}

	// 2. Invalid max_message_bytes and subprotocols rejected cleanly
	resBadMax, err := call(addr, "dial_err", wsBase+"/echo", map[string]any{"max_message_bytes": int64(0)})
	if err != nil || resBadMax[0] != false || resBadMax[1] != CodeInvalidArgument {
		t.Fatalf("bad max_message_bytes = %v %v, want invalid_argument", resBadMax, err)
	}

	// 3. Subprotocol negotiation + graceful RFC 6455 close(1000, "bye")
	resEcho, err := call(addr, "roundtrip_close", wsBase+"/echo", "starlink.v2", int64(1000), "bye")
	if err != nil || resEcho[0] != "ack:ping" || resEcho[1] != false {
		t.Fatalf("roundtrip = %v %v", resEcho, err)
	}
	if sp := <-subprotoCh; sp != "starlink.v2" {
		t.Fatalf("negotiated subprotocol = %q, want starlink.v2", sp)
	}
	select {
	case ce := <-closeCh:
		if ce.Code != websocket.StatusNormalClosure || ce.Reason != "bye" {
			t.Fatalf("server observed close = (%d, %q), want (1000, \"bye\")", ce.Code, ce.Reason)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for graceful close frame")
	}

	// 4. max_message_bytes enforces read limit and closes with 1009
	resOver, err := call(addr, "recv_oversize", wsBase+"/oversize")
	if err != nil || resOver[0] != true {
		t.Fatalf("oversize recv = %v %v", resOver, err)
	}
	select {
	case ce := <-closeCh:
		if ce.Code != websocket.StatusMessageTooBig {
			t.Fatalf("oversize close code = %d, want 1009", ce.Code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for 1009 close frame")
	}

	// 5. Lua <close> on error unwind still sends clean 1000 close without erroring in __close
	resTBC, err := call(addr, "to_be_closed_on_err", wsBase+"/tbc")
	if err != nil || resTBC[0] != false {
		t.Fatalf("to_be_closed_on_err = %v %v", resTBC, err)
	}
	select {
	case ce := <-closeCh:
		if ce.Code != websocket.StatusNormalClosure {
			t.Fatalf("to-be-closed close code = %d, want 1000", ce.Code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for <close> close frame")
	}

	// 6. Invalid close arguments must not mark socket closed, so subsequent valid close still succeeds
	resBadClose, err := call(addr, "invalid_close_then_valid_close", wsBase+"/tbc")
	if err != nil || resBadClose[0] != false || resBadClose[1] != CodeInvalidArgument {
		t.Fatalf("invalid_close_then_valid_close = %v %v", resBadClose, err)
	}
	select {
	case ce := <-closeCh:
		if ce.Code != websocket.StatusNormalClosure || ce.Reason != "recovered" {
			t.Fatalf("recovered close = (%d, %q), want (1000, \"recovered\")", ce.Code, ce.Reason)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recovered close frame after invalid close args")
	}
}

func errorsAsCloseError(err error, target *websocket.CloseError) bool {
	if err == nil {
		return false
	}
	if status := websocket.CloseStatus(err); status != -1 {
		for e := err; e != nil; {
			if ce, ok := e.(websocket.CloseError); ok {
				*target = ce
				return true
			}
			u, ok := e.(interface{ Unwrap() error })
			if !ok {
				break
			}
			e = u.Unwrap()
		}
		target.Code = status
		return true
	}
	return false
}
