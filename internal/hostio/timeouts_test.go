package hostio

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/audit"
	"github.com/yuchanns/bazaar-compute-node/internal/events"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func startHostIOTestPlugin(t *testing.T, script string) (string, string, func(addr string, args ...any) ([]any, error)) {
	t.Helper()
	workspace := t.TempDir()
	pkg := &plugin.Lua{
		Manifest: plugin.Manifest{Name: "iotest", Version: "1.0.0", Kind: plugin.Channel, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
		Revision: "1",
	}
	native := strings.Join([]string{audit.ServiceName, plugin.ServiceName, ServiceName}, " ")
	node, err := spacenet.New(
		spacenet.WithContrib(
			contrib.New("bcn", contrib.WithFS(os.DirFS("../../lua")), contrib.WithPreloads(map[string]moelua.GoFunc{
				lualib.CoreModule:       lualib.Core,
				lualib.BackgroundModule: lualib.Background(nil),
			})),
			audit.Contrib(slog.New(slog.NewJSONHandler(io.Discard, nil))),
			events.Contrib(),
			plugin.Contrib([]plugin.Plugin{pkg}, "", nil),
			Contrib(),
		),
		spacenet.WithEnv("bcn_native", native),
		spacenet.WithEnv("bcn_supervisor", "off"),
		spacenet.WithStart("bcn"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	call := func(addr string, args ...any) ([]any, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		return node.Call(ctx, addr, args...)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := call(".plugins", "stop", "none"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(".plugins did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
	started, err := call(".plugins", "start", "agent-1/channel:iotest", "iotest", "agent-1", workspace)
	if err != nil || started[0] != "ok" {
		t.Fatalf("start = %v %v", started, err)
	}
	return workspace, started[1].(string), call
}

func TestDownloadReadTimeoutAllowsProgressingStreamAndTimesOutIdle(t *testing.T) {
	const script = `
local bcn = require "bcn"
local attachments = require "bcn.attachments"

bcn.start({
	dl = function(url, id, connect_ms, read_ms)
		local ok, res = pcall(attachments.download, {
			url = url,
			attachment_id = id,
			name = "stream.bin",
			media_type = "application/octet-stream",
			connect_timeout_ms = connect_ms,
			read_timeout_ms = read_ms,
		})
		if ok then
			return true, res.size_bytes, res.relative_path
		end
		return false, type(res) == "table" and res.code or "", tostring(res)
	end,
})
`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		switch r.URL.Path {
		case "/steady":
			w.WriteHeader(http.StatusOK)
			// 5 chunks spaced 50ms apart (~250ms total > 120ms read_timeout_ms)
			for i := 0; i < 5; i++ {
				_, _ = io.WriteString(w, "ab")
				if flusher != nil {
					flusher.Flush()
				}
				if i < 4 {
					time.Sleep(50 * time.Millisecond)
				}
			}
		case "/stall-body":
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ab")
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		case "/stall-headers":
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		}
	}))
	defer server.Close()

	workspace, addr, call := startHostIOTestPlugin(t, script)

	// 1. Steadily progressing stream longer than read_timeout_ms must succeed.
	res, err := call(addr, "dl", server.URL+"/steady", "01a23700-0000-7000-8000-000000000001", int64(2000), int64(120))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true || res[1] != int64(10) {
		t.Fatalf("steady download = %v, want true 10", res)
	}
	data, err := os.ReadFile(filepath.Join(workspace, filepath.FromSlash(res[2].(string))))
	if err != nil || string(data) != "ababababab" {
		t.Fatalf("steady file = %q err=%v", string(data), err)
	}

	// 2. Body stalling longer than read_timeout_ms must fail with CodeTimeout.
	res, err = call(addr, "dl", server.URL+"/stall-body", "01a23700-0000-7000-8000-000000000002", int64(2000), int64(100))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false || res[1] != CodeTimeout {
		t.Fatalf("stalled body = %v, want false %q", res, CodeTimeout)
	}

	// 3. Headers stalling longer than read_timeout_ms must fail with CodeTimeout.
	res, err = call(addr, "dl", server.URL+"/stall-headers", "01a23700-0000-7000-8000-000000000003", int64(2000), int64(100))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false || res[1] != CodeTimeout {
		t.Fatalf("stalled headers = %v, want false %q", res, CodeTimeout)
	}

	// 4. Negative timeout rejects immediately with CodeInvalidArgument.
	res, err = call(addr, "dl", server.URL+"/steady", "01a23700-0000-7000-8000-000000000004", int64(-1), int64(100))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false || res[1] != CodeInvalidArgument {
		t.Fatalf("negative connect_timeout_ms = %v, want false %q", res, CodeInvalidArgument)
	}
}

func TestWebSocketConnectTimeoutDoesNotAbortSlowUpgradeResponse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				r := bufio.NewReader(c)
				var wsKey string
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					trimmed := strings.TrimRight(line, "\r\n")
					if trimmed == "" {
						break
					}
					if strings.HasPrefix(trimmed, "Sec-WebSocket-Key:") {
						wsKey = strings.TrimSpace(strings.TrimPrefix(trimmed, "Sec-WebSocket-Key:"))
					}
				}
				// Delay the HTTP 101 response past connect_timeout_ms (80ms) after TCP connect succeeded.
				time.Sleep(180 * time.Millisecond)
				h := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
				accept := base64.StdEncoding.EncodeToString(h[:])
				resp := fmt.Sprintf(
					"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
					accept,
				)
				_, _ = c.Write([]byte(resp))
				buf := make([]byte, 64)
				_, _ = c.Read(buf)
			}(conn)
		}
	}()

	const script = `
local bcn = require "bcn"
local websocket = require "bcn.websocket"

bcn.start({
	connect_only = function(url, connect_ms)
		local ok, ws = pcall(websocket.connect, url, { connect_timeout_ms = connect_ms })
		if not ok then
			return false, type(ws) == "table" and ws.code or "", tostring(ws)
		end
		local sok, serr = pcall(ws.send, ws, "hi", false, 2000)
		ws:close()
		return sok, sok and "" or tostring(serr)
	end,
	connect_total = function(url, total_ms)
		local ok, ws = pcall(websocket.connect, url, { timeout_ms = total_ms })
		if not ok then
			return false, type(ws) == "table" and ws.code or "", tostring(ws)
		end
		ws:close()
		return true, ""
	end,
})
`
	_, addr, call := startHostIOTestPlugin(t, script)
	wsURL := "ws://" + ln.Addr().String()

	// connect_timeout_ms=80 must allow a 180ms HTTP upgrade response once TCP connect succeeded.
	res, err := call(addr, "connect_only", wsURL, int64(80))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true {
		t.Fatalf("connect_only = %v, want true", res)
	}

	// timeout_ms=80 still bounds the whole handshake and must time out against a 180ms upgrade.
	res, err = call(addr, "connect_total", wsURL, int64(80))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false || res[1] != CodeTimeout {
		t.Fatalf("connect_total = %v, want false %q", res, CodeTimeout)
	}
}

func TestHTTPTrickledHeadersResetReadTimeoutAndStallTimesOut(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				r := bufio.NewReader(c)
				reqLine, err := r.ReadString('\n')
				if err != nil {
					return
				}
				for {
					line, err := r.ReadString('\n')
					if err != nil || strings.TrimRight(line, "\r\n") == "" {
						break
					}
				}
				if strings.Contains(reqLine, " /trickle ") {
					// Send 6 header chunks spaced 25ms apart (~150ms > 70ms read_timeout_ms).
					parts := []string{
						"HTTP/1.1 200 OK\r\n",
						"X-Part-1: one\r\n",
						"X-Part-2: two\r\n",
						"X-Part-3: three\r\n",
						"X-Part-4: four\r\n",
						"Content-Length: 2\r\n\r\nok",
					}
					for i, part := range parts {
						if i > 0 {
							time.Sleep(25 * time.Millisecond)
						}
						if _, err := c.Write([]byte(part)); err != nil {
							return
						}
					}
					return
				}
				// /stall-mid-header: send status line then stall past read_timeout_ms.
				_, _ = c.Write([]byte("HTTP/1.1 200 OK\r\n"))
				time.Sleep(500 * time.Millisecond)
			}(conn)
		}
	}()

	const script = `
local bcn = require "bcn"
local http = require "bcn.http"

bcn.start({
	get = function(url, read_ms)
		local ok, res = pcall(http.request, {
			method = "GET",
			url = url,
			read_timeout_ms = read_ms,
		})
		if ok then
			return true, res.body, ""
		end
		return false, type(res) == "table" and res.code or "", tostring(res)
	end,
})
`
	_, addr, call := startHostIOTestPlugin(t, script)
	base := "http://" + ln.Addr().String()

	res, err := call(addr, "get", base+"/trickle", int64(70))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true || res[1] != "ok" {
		t.Fatalf("trickled headers = %v, want true ok", res)
	}

	res, err = call(addr, "get", base+"/stall-mid-header", int64(70))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false || res[1] != CodeTimeout {
		t.Fatalf("stalled mid-header = %v, want false %q", res, CodeTimeout)
	}
}

func TestConnectTimeoutCoversStalledTLSHandshakeForHTTPAndWebSocket(t *testing.T) {
	// Raw TCP listener that accepts immediately, reads the TLS ClientHello, and
	// never responds; tracks open peer connections to verify timeout closes them.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var accepted, closed atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go func(c net.Conn) {
				defer func() {
					_ = c.Close()
					closed.Add(1)
				}()
				buf := make([]byte, 512)
				_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
				// Drain ClientHello, then block reading until client closes the socket.
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	const script = `
local bcn = require "bcn"
local http = require "bcn.http"
local attachments = require "bcn.attachments"
local websocket = require "bcn.websocket"

bcn.start({
	https_get = function(url, connect_ms, total_ms)
		local t0 = bcn.monotonic_ms()
		local ok, res = pcall(http.request, {
			method = "GET",
			url = url,
			connect_timeout_ms = connect_ms,
			timeout_ms = total_ms,
		})
		local elapsed = bcn.monotonic_ms() - t0
		if ok then
			return true, "", "", elapsed
		end
		return false, type(res) == "table" and res.code or "", tostring(res), elapsed
	end,
	wss_dial = function(url, connect_ms, total_ms)
		local t0 = bcn.monotonic_ms()
		local ok, res = pcall(websocket.connect, url, {
			connect_timeout_ms = connect_ms,
			timeout_ms = total_ms,
		})
		local elapsed = bcn.monotonic_ms() - t0
		if ok then
			res:close()
			return true, "", "", elapsed
		end
		return false, type(res) == "table" and res.code or "", tostring(res), elapsed
	end,
	dl = function(url, id, connect_ms, total_ms)
		local t0 = bcn.monotonic_ms()
		local ok, res = pcall(attachments.download, {
			url = url,
			attachment_id = id,
			name = "a.bin",
			media_type = "application/octet-stream",
			connect_timeout_ms = connect_ms,
			timeout_ms = total_ms,
		})
		local elapsed = bcn.monotonic_ms() - t0
		if ok then
			return true, "", "", elapsed
		end
		return false, type(res) == "table" and res.code or "", tostring(res), elapsed
	end,
	up = function(url, path, connect_ms, total_ms)
		local t0 = bcn.monotonic_ms()
		local ok, res = pcall(attachments.upload, {
			url = url,
			path = path,
			connect_timeout_ms = connect_ms,
			timeout_ms = total_ms,
		})
		local elapsed = bcn.monotonic_ms() - t0
		if ok then
			return true, "", "", elapsed
		end
		return false, type(res) == "table" and res.code or "", tostring(res), elapsed
	end,
})
`
	workspace, addr, call := startHostIOTestPlugin(t, script)
	if err := os.WriteFile(filepath.Join(workspace, "up.txt"), []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}

	checks := []struct {
		name string
		args []any
	}{
		{"https_get", []any{"https_get", "https://" + ln.Addr().String() + "/", int64(50), int64(400)}},
		{"wss_dial", []any{"wss_dial", "wss://" + ln.Addr().String() + "/", int64(50), int64(400)}},
		{"dl", []any{"dl", "https://" + ln.Addr().String() + "/", "01a23700-0000-7000-8000-000000000031", int64(50), int64(400)}},
		{"up", []any{"up", "https://" + ln.Addr().String() + "/", "up.txt", int64(50), int64(400)}},
	}
	for _, tc := range checks {
		res, err := call(addr, tc.args...)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if res[0] != false || res[1] != CodeTimeout || !strings.Contains(res[2].(string), "connect timed out after 50ms") {
			t.Fatalf("%s stalled TLS = %v, want connect timeout", tc.name, res)
		}
		if elapsed := res[3].(int64); elapsed >= 300 {
			t.Fatalf("%s stalled TLS elapsed %dms, wanted < 300ms (connect budget 50ms)", tc.name, elapsed)
		}
	}

	// Verify all 4 underlying stalled TLS sockets closed promptly (not left open for 10s).
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if accepted.Load() == 4 && closed.Load() == 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if accepted.Load() != 4 || closed.Load() != 4 {
		t.Fatalf("stalled TLS sockets: accepted=%d closed=%d, want 4/4 closed", accepted.Load(), closed.Load())
	}
}

func TestWebSocketProtocolHeartbeatClosesSilentPeerAndResetsOnTraffic(t *testing.T) {
	// Raw RFC 6455 server:
	//   /silent: upgrades to WebSocket and never replies to PING frames.
	//   /active: upgrades and pushes text frames every 30ms (never replies to PING),
	//            verifying incoming traffic resets the 80ms heartbeat idle timer.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				r := bufio.NewReader(c)
				reqLine, err := r.ReadString('\n')
				if err != nil {
					return
				}
				var wsKey string
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					trimmed := strings.TrimRight(line, "\r\n")
					if trimmed == "" {
						break
					}
					if strings.HasPrefix(trimmed, "Sec-WebSocket-Key:") {
						wsKey = strings.TrimSpace(strings.TrimPrefix(trimmed, "Sec-WebSocket-Key:"))
					}
				}
				h := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
				accept := base64.StdEncoding.EncodeToString(h[:])
				resp := fmt.Sprintf(
					"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
					accept,
				)
				if _, err := c.Write([]byte(resp)); err != nil {
					return
				}
				if strings.Contains(reqLine, " /active ") {
					// Send 6 unmasked server text frames ("hi") spaced 30ms apart (180ms > 80ms+40ms).
					frame := []byte{0x81, 0x02, 'h', 'i'}
					for i := 0; i < 6; i++ {
						time.Sleep(30 * time.Millisecond)
						if _, err := c.Write(frame); err != nil {
							return
						}
					}
					time.Sleep(200 * time.Millisecond)
					return
				}
				if strings.Contains(reqLine, " /resume-after-ping ") {
					// Stay silent for 95ms so the 80ms idle heartbeat emits PING, then send
					// 6 text frames spaced 15ms apart without sending PONG.
					go func() {
						buf := make([]byte, 256)
						for {
							if _, err := c.Read(buf); err != nil {
								return
							}
						}
					}()
					time.Sleep(95 * time.Millisecond)
					frame := []byte{0x81, 0x02, 'o', 'k'}
					for i := 0; i < 6; i++ {
						if _, err := c.Write(frame); err != nil {
							return
						}
						time.Sleep(15 * time.Millisecond)
					}
					time.Sleep(200 * time.Millisecond)
					return
				}
				// /silent: drain bytes without ever answering PING with PONG.
				buf := make([]byte, 256)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	const script = `
local bcn = require "bcn"
local websocket = require "bcn.websocket"

bcn.start({
	wait_close = function(url, hb_ms, pong_ms)
		local t0 = bcn.monotonic_ms()
		local ws = websocket.connect(url, { heartbeat_ms = hb_ms, pong_timeout_ms = pong_ms })
		local data, reason = ws:receive()
		local elapsed = bcn.monotonic_ms() - t0
		ws:close()
		return data == nil, tostring(reason or ""), elapsed
	end,
	recv_active = function(url, hb_ms, pong_ms, count)
		local ws = websocket.connect(url, { heartbeat_ms = hb_ms, pong_timeout_ms = pong_ms })
		local got = 0
		for i = 1, count do
			local data = ws:receive()
			if data == nil then
				break
			end
			got = got + 1
		end
		ws:close()
		return got
	end,
})
`
	_, addr, call := startHostIOTestPlugin(t, script)
	wsBase := "ws://" + ln.Addr().String()

	// Silent peer: must close after ~80ms idle + 40ms pong timeout (< 400ms).
	res, err := call(addr, "wait_close", wsBase+"/silent", int64(80), int64(40))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true {
		t.Fatalf("silent peer wait_close = %v, want closed", res)
	}
	if elapsed := res[2].(int64); elapsed < 90 || elapsed > 500 {
		t.Fatalf("silent peer closed after %dms, want ~120ms", elapsed)
	}

	// Active peer: traffic every 30ms keeps resetting the 80ms heartbeat timer so all 6 frames arrive.
	res, err = call(addr, "recv_active", wsBase+"/active", int64(80), int64(40), int64(6))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != int64(6) {
		t.Fatalf("active peer received %v frames, want 6", res[0])
	}

	// Traffic resuming after PING was sent (during the PONG wait window) must cancel pending close.
	res, err = call(addr, "recv_active", wsBase+"/resume-after-ping", int64(80), int64(40), int64(6))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != int64(6) {
		t.Fatalf("resume-after-ping peer received %v frames, want 6", res[0])
	}
}

func TestReadTimeoutTracksWireProgressThroughGzipForRequestAndDownload(t *testing.T) {
	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	_, _ = zw.Write([]byte("decoded-progress"))
	_ = zw.Close()
	compressed := gzBuf.Bytes()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if r.URL.Path == "/gzip-stall" {
			// Send partial gzip header only, then stall past read_timeout_ms.
			_, _ = w.Write(compressed[:4])
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
			return
		}
		// Drip 4 compressed bytes every 20ms (~200ms total > 70ms read_timeout_ms)
		// without flushing deflate blocks early so gzip.Reader cannot emit plaintext
		// until near the end while raw wire bytes arrive continuously.
		for i := 0; i < len(compressed); i += 4 {
			end := min(i+4, len(compressed))
			if _, err := w.Write(compressed[i:end]); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			if end < len(compressed) {
				time.Sleep(20 * time.Millisecond)
			}
		}
	}))
	defer server.Close()

	const script = `
local bcn = require "bcn"
local http = require "bcn.http"
local attachments = require "bcn.attachments"

bcn.start({
	req = function(url, read_ms)
		local ok, res = pcall(http.request, {
			method = "GET",
			url = url,
			read_timeout_ms = read_ms,
		})
		if ok then
			return true, res.body, ""
		end
		return false, type(res) == "table" and res.code or "", tostring(res)
	end,
	dl = function(url, id, read_ms)
		local ok, res = pcall(attachments.download, {
			url = url,
			attachment_id = id,
			name = "payload.txt",
			media_type = "text/plain",
			read_timeout_ms = read_ms,
		})
		if ok then
			return true, res.size_bytes, res.relative_path
		end
		return false, type(res) == "table" and res.code or "", tostring(res)
	end,
})
`
	workspace, addr, call := startHostIOTestPlugin(t, script)

	res, err := call(addr, "req", server.URL+"/gzip-steady", int64(70))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true || res[1] != "decoded-progress" {
		t.Fatalf("gzip http.request = %v, want true decoded-progress", res)
	}

	res, err = call(addr, "dl", server.URL+"/gzip-steady", "01a23700-0000-7000-8000-000000000021", int64(70))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true || res[1] != int64(16) {
		t.Fatalf("gzip download = %v, want true 16", res)
	}
	data, err := os.ReadFile(filepath.Join(workspace, filepath.FromSlash(res[2].(string))))
	if err != nil || string(data) != "decoded-progress" {
		t.Fatalf("gzip download content = %q err=%v", string(data), err)
	}

	res, err = call(addr, "dl", server.URL+"/gzip-stall", "01a23700-0000-7000-8000-000000000022", int64(70))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false || res[1] != CodeTimeout {
		t.Fatalf("stalled gzip download = %v, want false %q", res, CodeTimeout)
	}
}

func TestHTTP2CapableTLSServerNegotiatesHTTP1WhenReadTimeoutSet(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("X-Proto", r.Proto)
		w.WriteHeader(http.StatusOK)
		if r.URL.Path == "/stream" {
			for i := 0; i < 5; i++ {
				_, _ = io.WriteString(w, "ab")
				if flusher != nil {
					flusher.Flush()
				}
				if i < 4 {
					time.Sleep(30 * time.Millisecond)
				}
			}
			return
		}
		_, _ = io.WriteString(w, r.Proto)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	// Trust the test TLS certificate on DefaultTransport for this test only.
	defaultTr := http.DefaultTransport.(*http.Transport)
	origTLS := defaultTr.TLSClientConfig
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	defaultTr.TLSClientConfig = &tls.Config{RootCAs: pool}
	t.Cleanup(func() { defaultTr.TLSClientConfig = origTLS })

	const script = `
local bcn = require "bcn"
local http = require "bcn.http"

bcn.start({
	get = function(url, read_ms)
		local opts = { method = "GET", url = url }
		if read_ms and read_ms > 0 then
			opts.read_timeout_ms = read_ms
		end
		local ok, res = pcall(http.request, opts)
		if ok then
			return true, res.headers["x-proto"] or "", res.body
		end
		return false, type(res) == "table" and res.code or "", tostring(res)
	end,
})
`
	_, addr, call := startHostIOTestPlugin(t, script)

	// Ordinary request keeps full HTTP/2 negotiation.
	res, err := call(addr, "get", server.URL+"/h2", int64(0))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true || res[1] != "HTTP/2.0" {
		t.Fatalf("ordinary https request = %v, want HTTP/2.0", res)
	}

	// Request with read_timeout_ms negotiates HTTP/1.1 cleanly via ALPN and
	// completes a 120ms+ stream under an 80ms idle read budget.
	res, err = call(addr, "get", server.URL+"/stream", int64(80))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true || res[1] != "HTTP/1.1" || res[2] != "ababababab" {
		t.Fatalf("read-bounded https request = %v, want HTTP/1.1 ababababab", res)
	}
}

func TestSlowLocalPauseBetweenBodyReadsDoesNotTriggerReadTimeout(t *testing.T) {
	node, err := spacenet.New(spacenet.WithEnv("bcn_supervisor", "off"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	s := &service{node: node.Runtime()}

	// Case 1: 120ms local pause between Read calls under a 60ms read_timeout_ms must NOT time out.
	reqCtx, g, cancel := s.withPhaseGuard(t.Context(), phaseTimeouts{
		readMs:  60,
		readDur: 60 * time.Millisecond,
	})
	defer cancel(nil)
	defer g.finish()
	g.onGetConn()
	g.onGotConn(nil)
	g.onWroteRequest()
	g.beginBody()

	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write([]byte("chunk1"))
		_, _ = pw.Write([]byte("chunk2"))
		_ = pw.Close()
	}()
	rc := &progressReadCloser{base: pr, guard: g, outerCtx: t.Context()}
	buf := make([]byte, 16)
	n, err := rc.Read(buf)
	if err != nil || string(buf[:n]) != "chunk1" {
		t.Fatalf("first read = %q err=%v", string(buf[:n]), err)
	}
	// Simulate 120ms slow disk write while NOT inside Read (2x read_timeout_ms).
	time.Sleep(120 * time.Millisecond)
	if reqCtx.Err() != nil {
		t.Fatalf("request canceled during local pause between reads: %v", reqCtx.Err())
	}
	n, err = rc.Read(buf)
	if err != nil || string(buf[:n]) != "chunk2" {
		t.Fatalf("second read after local pause = %q err=%v", string(buf[:n]), err)
	}

	// Case 2: after resuming from a local pause, a genuine network stall inside Read MUST time out.
	reqCtx2, g2, cancel2 := s.withPhaseGuard(t.Context(), phaseTimeouts{
		readMs:  60,
		readDur: 60 * time.Millisecond,
	})
	defer cancel2(nil)
	defer g2.finish()
	g2.onGetConn()
	g2.onGotConn(nil)
	g2.onWroteRequest()
	g2.beginBody()

	pr2, pw2 := io.Pipe()
	defer pw2.Close()
	go func() {
		_, _ = pw2.Write([]byte("head"))
		<-reqCtx2.Done()
		_ = pw2.CloseWithError(reqCtx2.Err())
	}()
	rc2 := &progressReadCloser{base: pr2, guard: g2, outerCtx: t.Context()}
	n, err = rc2.Read(buf)
	if err != nil || string(buf[:n]) != "head" {
		t.Fatalf("stall setup read = %q err=%v", string(buf[:n]), err)
	}
	// Local pause past read_timeout_ms suspends timer; next Read must re-arm and catch stall.
	time.Sleep(100 * time.Millisecond)
	t0 := time.Now()
	_, err = rc2.Read(buf)
	elapsed := time.Since(t0)
	if err == nil || errorCode(err) != CodeTimeout {
		t.Fatalf("stalled read after local pause = %v, want %q", err, CodeTimeout)
	}
	if elapsed < 40*time.Millisecond || elapsed > 300*time.Millisecond {
		t.Fatalf("stalled read after local pause took %v, want ~60ms", elapsed)
	}
}

func TestEarlyResponseBeforePostBodyCompletesHonorsReadTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				// Read only HTTP request headers without draining the large POST body,
				// then send response headers immediately and stall the response body.
				br := bufio.NewReader(c)
				for {
					line, err := br.ReadString('\n')
					if err != nil || line == "\r\n" || line == "\n" {
						break
					}
				}
				_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n")
				select {
				case <-done:
				case <-time.After(3 * time.Second):
				}
			}(conn)
		}
	}()

	const script = `
local bcn = require "bcn"
local http = require "bcn.http"

bcn.start({
	post_large = function(url, read_ms, total_ms)
		local body = string.rep("x", 8 * 1024 * 1024)
		local ok, res = pcall(http.request, {
			method = "POST",
			url = url,
			body = body,
			read_timeout_ms = read_ms,
			timeout_ms = total_ms,
		})
		if ok then
			return true, "", ""
		end
		return false, type(res) == "table" and res.code or "", tostring(res)
	end,
})
`
	_, addr, call := startHostIOTestPlugin(t, script)

	t0 := time.Now()
	res, err := call(addr, "post_large", "http://"+ln.Addr().String()+"/early", int64(60), int64(1500))
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false || res[1] != CodeTimeout || !strings.Contains(res[2].(string), "read timed out after 60ms") {
		t.Fatalf("early-response POST = %v, want read timeout after 60ms", res)
	}
	if elapsed > 800*time.Millisecond {
		t.Fatalf("early-response POST took %v, expected read_timeout_ms (~60ms) not total timeout (1500ms)", elapsed)
	}
}

func TestWebSocketHeartbeatPreservesSlowSingleLargeFrame(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	const frameSize = 24576
	const chunkSize = 2048
	payload := bytes.Repeat([]byte("A"), frameSize)

	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				reqLine, err := br.ReadString('\n')
				if err != nil {
					return
				}
				var key string
				for {
					line, err := br.ReadString('\n')
					if err != nil || line == "\r\n" || line == "\n" {
						break
					}
					if strings.HasPrefix(strings.ToLower(line), "sec-websocket-key:") {
						key = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
					}
				}
				h := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
				accept := base64.StdEncoding.EncodeToString(h[:])
				_, _ = fmt.Fprintf(c, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept)

				// Send a single unmasked text frame (FIN=1, opcode=1, 16-bit extended length).
				hdr := []byte{0x81, 126, byte(frameSize >> 8), byte(frameSize & 0xff)}
				if _, err := c.Write(hdr); err != nil {
					return
				}
				if strings.Contains(reqLine, "/stall") {
					// Write 4 KiB then stall mid-frame so heartbeat must close.
					_, _ = c.Write(payload[:4096])
					select {
					case <-done:
					case <-time.After(3 * time.Second):
					}
					return
				}
				// Trickle 2 KiB every 25ms (~300ms total > heartbeat_ms 80 + pong_timeout_ms 40).
				for off := 0; off < frameSize; off += chunkSize {
					end := min(off+chunkSize, frameSize)
					if _, err := c.Write(payload[off:end]); err != nil {
						return
					}
					if end < frameSize {
						time.Sleep(25 * time.Millisecond)
					}
				}
				select {
				case <-done:
				case <-time.After(3 * time.Second):
				}
			}(conn)
		}
	}()

	const script = `
local bcn = require "bcn"
local websocket = require "bcn.websocket"

bcn.start({
	recv_one = function(url, hb_ms, pong_ms)
		local ws = websocket.connect(url, {
			heartbeat_ms = hb_ms,
			pong_timeout_ms = pong_ms,
		})
		local data, reason = ws:receive()
		ws:close()
		if data == nil then
			return false, 0, tostring(reason)
		end
		return true, #data, ""
	end,
})
`
	_, addr, call := startHostIOTestPlugin(t, script)

	// Slow single 24 KiB frame arriving continuously must NOT be aborted by heartbeat.
	res, err := call(addr, "recv_one", "ws://"+ln.Addr().String()+"/slow", int64(80), int64(40))
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != true || res[1] != int64(frameSize) {
		t.Fatalf("slow single large WS frame = %v, want true %d", res, frameSize)
	}

	// Mid-frame stall must still be aborted by heartbeat.
	t0 := time.Now()
	res, err = call(addr, "recv_one", "ws://"+ln.Addr().String()+"/stall", int64(80), int64(40))
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != false {
		t.Fatalf("stalled mid-frame WS = %v, want closed", res)
	}
	if elapsed < 70*time.Millisecond || elapsed > 1000*time.Millisecond {
		t.Fatalf("stalled mid-frame WS closed in %v, want ~120ms", elapsed)
	}
}
