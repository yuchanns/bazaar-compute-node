package hostio

import (
	"bufio"
	"context"
	"crypto/sha1"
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
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/audit"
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
