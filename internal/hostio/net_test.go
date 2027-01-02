package hostio

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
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
		local ok_1006, err_1006 = pcall(ws.close, ws, 1006, "bad")
		local ok_long, err_long = pcall(ws.close, ws, 4002, string.rep("x", 124))
		ws:close(1000, "recovered")
		return ok_bad, type(bad_err) == "table" and bad_err.code or tostring(bad_err),
			ok_1006, type(err_1006) == "table" and err_1006.code or tostring(err_1006),
			ok_long, type(err_long) == "table" and err_long.code or tostring(err_long)
	end,
	close_max_reason = function(url)
		local ws = websocket.connect(url)
		ws:close(4002, string.rep("r", 123))
		return true
	end,
	stalled_close = function(url)
		local ws = websocket.connect(url)
		ws:close(1000, "bye")
		return true
	end,
	tick_sleep = function()
		bcn.sleep(80)
		return 1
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
			if errors.As(rerr, &ce) {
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
			if errors.As(rerr, &ce) {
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
			if errors.As(rerr, &ce) {
				closeCh <- ce
			}
		case "/close-only":
			c, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer c.CloseNow()
			_, _, rerr := c.Read(r.Context())
			var ce websocket.CloseError
			if errors.As(rerr, &ce) {
				closeCh <- ce
			}
		case "/late-stall":
			c, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer c.CloseNow()
			time.Sleep(150 * time.Millisecond)
			_ = c.Write(r.Context(), websocket.MessageText, []byte("late-frame"))
			select {
			case <-r.Context().Done():
			case <-time.After(5500 * time.Millisecond):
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

	// 6. Invalid close arguments (bad type, unsendable wire code 1006, >123B reason)
	// must fail with CodeInvalidArgument without closing the handle, so valid close succeeds.
	resBadClose, err := call(addr, "invalid_close_then_valid_close", wsBase+"/tbc")
	if err != nil || len(resBadClose) != 6 ||
		resBadClose[0] != false || resBadClose[1] != CodeInvalidArgument ||
		resBadClose[2] != false || resBadClose[3] != CodeInvalidArgument ||
		resBadClose[4] != false || resBadClose[5] != CodeInvalidArgument {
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

	// 7. Max RFC 6455 close reason (123 bytes) succeeds and delivers intact to peer.
	resMaxReason, err := call(addr, "close_max_reason", wsBase+"/close-only")
	if err != nil || resMaxReason[0] != true {
		t.Fatalf("close_max_reason = %v %v", resMaxReason, err)
	}
	select {
	case ce := <-closeCh:
		if ce.Code != 4002 || ce.Reason != strings.Repeat("r", 123) {
			t.Fatalf("max reason close = (%d, len=%d), want (4002, 123)", ce.Code, len(ce.Reason))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for max reason close frame")
	}

	// 8. Stalled peer sending a late frame during ws:close() must unblock at ~2s
	// without stalling concurrent node timers (bcn.sleep(80)).
	maxTickCh := make(chan time.Duration, 1)
	go func() {
		time.Sleep(1900 * time.Millisecond)
		var maxD time.Duration
		for range 4 {
			t0 := time.Now()
			res, err := call(addr, "tick_sleep")
			if err != nil || len(res) == 0 || res[0] != int64(1) {
				t.Errorf("tick_sleep = %v %v", res, err)
				break
			}
			if d := time.Since(t0); d > maxD {
				maxD = d
			}
		}
		maxTickCh <- maxD
	}()
	startClose := time.Now()
	resStall, err := call(addr, "stalled_close", wsBase+"/late-stall")
	closeDur := time.Since(startClose)
	maxTick := <-maxTickCh
	if err != nil || len(resStall) == 0 || resStall[0] != true {
		t.Fatalf("stalled_close = %v %v", resStall, err)
	}
	if closeDur > 3*time.Second {
		t.Fatalf("stalled ws:close took %s, want ~2s (not 5s coder/websocket handshake timeout)", closeDur)
	}
	if maxTick > 500*time.Millisecond {
		t.Fatalf("concurrent bcn.sleep(80) stalled for %s during ws:close timeout", maxTick)
	}
}

func TestWebSocketCloseInterruptedOnStopAndShutdown(t *testing.T) {
	for _, mode := range []string{"stop", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			type connKey struct{}
			frameCh := make(chan time.Time, 1)
			eofCh := make(chan time.Time, 1)
			readyCh := make(chan struct{})
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := websocket.Accept(w, r, nil)
				if err != nil {
					t.Errorf("accept: %v", err)
					return
				}
				defer c.CloseNow()
				nc := r.Context().Value(connKey{}).(net.Conn)
				_ = nc.SetReadDeadline(time.Now().Add(8 * time.Second))
				close(readyCh)
				var hdr [2]byte
				if _, err := io.ReadFull(nc, hdr[:]); err != nil || hdr[0] != 0x88 || hdr[1]&0x80 == 0 {
					t.Errorf("close header = %x err=%v", hdr, err)
					return
				}
				if _, err := io.CopyN(io.Discard, nc, int64(4+(hdr[1]&0x7f))); err != nil {
					t.Errorf("close payload: %v", err)
					return
				}
				frameCh <- time.Now()
				_, _ = io.Copy(io.Discard, nc)
				eofCh <- time.Now()
			}))
			srv.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
				return context.WithValue(ctx, connKey{}, c)
			}
			srv.Start()
			defer srv.Close()

			var start time.Time
			var elapsed time.Duration
			awaitEOF := func() {
				select {
				case closed := <-eofCh:
					elapsed = closed.Sub(start)
				case <-time.After(4 * time.Second):
					t.Fatal("timed out waiting for peer TCP EOF")
				}
			}

			t.Run("node", func(t *testing.T) {
				_, addr, call := startHostIOTestPlugin(t, `
local bcn = require "bcn"
local ws = require "bcn.websocket"
local sock
bcn.start({
	connect = function(url) sock = ws.connect(url); return true end,
	finish = function() bcn.fork(function() sock:close(1000, "bye") end); return true end,
})
`)
				if _, err := call(addr, "connect", "ws"+strings.TrimPrefix(srv.URL, "http")); err != nil {
					t.Fatal(err)
				}
				select {
				case <-readyCh:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for peer connection")
				}
				if _, err := call(addr, "finish"); err != nil {
					t.Fatal(err)
				}
				select {
				case start = <-frameCh:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for Close frame")
				}
				if mode == "stop" {
					if _, err := call(".plugins", "stop", "agent-1/channel:iotest"); err != nil {
						t.Fatal(err)
					}
					awaitEOF()
				}
			})
			if mode == "shutdown" {
				awaitEOF()
			}
			if elapsed > 1500*time.Millisecond {
				t.Fatalf("%s took %s from Close frame to TCP EOF, want prompt interruption", mode, elapsed)
			}
		})
	}
}

func TestWebSocketOversizedActorEventTerminatesCleanly(t *testing.T) {
	_, addr, call := startHostIOTestPlugin(t, `
local bcn = require "bcn"
local websocket = require "bcn.websocket"
bcn.start({
	read_first = function(url, cap)
		local sock = websocket.connect(url, { max_message_bytes = cap })
		local msg, second = sock:receive()
		sock:close()
		return msg and #msg or -1, second
	end,
})
`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		defer c.CloseNow()
		if err := c.Write(r.Context(), websocket.MessageBinary, make([]byte, 16<<20)); err != nil {
			return
		}
		_ = c.Write(r.Context(), websocket.MessageText, []byte("end"))
		_ = c.Close(websocket.StatusNormalClosure, "")
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	for _, capBytes := range []int64{20 << 20, -1} {
		res, err := call(addr, "read_first", wsURL, capBytes)
		if err != nil || len(res) < 2 {
			t.Fatalf("cap=%d call = %v %v", capBytes, res, err)
		}
		if res[0] != int64(-1) {
			t.Fatalf("cap=%d expected terminal close (-1) instead of silently skipping frame, got %v", capBytes, res)
		}
		reason, _ := res[1].(string)
		if !strings.Contains(reason, "actor payload limit") {
			t.Fatalf("cap=%d reason = %q, want actor payload limit error", capBytes, reason)
		}
	}
}

func TestWebSocketSlowRejectPreservesHTTPStatus(t *testing.T) {
	_, addr, call := startHostIOTestPlugin(t, `
local bcn = require "bcn"
local ws = require "bcn.websocket"
bcn.start({
	dial = function(url, opts)
		local ok, err = pcall(ws.connect, url, opts)
		if ok then
			err:close()
			return "connected", 0
		end
		return err.code, err.status or 0
	end,
})
`)
	for _, tc := range []struct {
		code     int
		wantCode string
	}{
		{401, CodeHTTPStatus},
		{403, CodeHTTPStatus},
		{429, CodeHTTPStatus},
		{0, CodeTimeout},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.code != 0 {
				w.Header().Set("Content-Type", "text/plain")
				w.WriteHeader(tc.code)
				_, _ = fmt.Fprint(w, "rejected")
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			}
			select {
			case <-r.Context().Done():
			case <-time.After(time.Second):
			}
		}))
		wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
		for _, withGuard := range []bool{false, true} {
			opts := map[string]any{"timeout_ms": int64(150)}
			if withGuard {
				opts["connect_timeout_ms"] = int64(400)
			}
			res, err := call(addr, "dial", wsURL, opts)
			if err != nil || len(res) != 2 || res[0] != tc.wantCode || res[1] != int64(tc.code) {
				srv.Close()
				t.Fatalf("code=%d guard=%t -> %v %v, want [%s %d]", tc.code, withGuard, res, err, tc.wantCode, tc.code)
			}
		}
		srv.Close()
	}
}
