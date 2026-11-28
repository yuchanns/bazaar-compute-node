package host_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

func TestFSReadFileTailAndLstat(t *testing.T) {
	ctx := t.Context()
	ws := t.TempDir()
	bigPath := filepath.Join(ws, "transcript.jsonl")
	payload := strings.Repeat("A", 130_000) + `{"last":"ok"}`
	if err := os.WriteFile(bigPath, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(ws, "link.jsonl")
	_ = os.Symlink(bigPath, linkPath)

	inst := startInlinePlugin(
		t,
		`{"id":"fs-tail","name":"FSTail","kind":"harness","version":"0.4.0","apiVersion":1,"minHostVersion":"0.4.0","main":"index.lua"}`,
		`
			local fs = require("bazaar.fs")
			local M = {}
			function M.readTail()
				local tail = fs.readFileTail("transcript.jsonl", { maxBytes = 13 })
				local st = fs.lstat("link.jsonl")
				return { tail = tail, st = st }
			end
			function M.openSession() return { sessionId = "s" } end
			function M.startTurn() end
			function M.cancelTurn() end
			function M.closeSession() end
			return M
		`,
		plugin.PermissionOverrides{},
		plugin.InstanceConfig{InstanceID: "fs-tail-1", WorkspaceDir: ws},
	)

	raw, err := inst.Call(ctx, "readTail")
	if err != nil {
		t.Fatalf("readTail failed: %v", err)
	}
	res := raw.(map[string]any)
	if res["tail"] != `{"last":"ok"}` {
		t.Fatalf("expected exact trailing 13 bytes, got %q", res["tail"])
	}
	if _, err := os.Lstat(linkPath); err == nil {
		st := res["st"].(map[string]any)
		if st["exists"] != true || st["isSymlink"] != true {
			t.Fatalf("expected lstat to report isSymlink=true, got %+v", st)
		}
	}
}

func TestAttachmentsContentDispositionAndPartContentType(t *testing.T) {
	ctx := t.Context()
	var gotPartCT string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/download":
			w.Header().Set("Content-Disposition", `attachment; filename="voice-note.opus"`)
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write([]byte("fake-opus-audio"))
		case "/upload":
			mr, err := r.MultipartReader()
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			for {
				p, err := mr.NextPart()
				if err == io.EOF {
					break
				}
				if err != nil {
					http.Error(w, err.Error(), 400)
					return
				}
				if p.FormName() == "file" {
					mu.Lock()
					gotPartCT = p.Header.Get("Content-Type")
					mu.Unlock()
				}
			}
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	attStore, err := host.NewDiskAttachmentStore(filepath.Join(t.TempDir(), "att"))
	if err != nil {
		t.Fatal(err)
	}

	inst := startInlinePlugin(
		t,
		`{
			"id":"att-par","name":"AttPar","kind":"channel","version":"0.4.0","apiVersion":1,"minHostVersion":"0.4.0","main":"index.lua",
			"permissions":{"network":["example.com"],"attachments":true}
		}`,
		`
			local attachments = require("bazaar.attachments")
			local M = {}
			function M.roundTrip(baseUrl)
				local meta = attachments.download({
					url = baseUrl .. "/download",
					contentType = "audio/ogg",
				})
				local up = attachments.upload({
					attachmentId = meta.attachmentId,
					url = baseUrl .. "/upload",
					fieldName = "file",
				})
				return { meta = meta, up = up }
			end
			function M.connect() end
			function M.send() return { status = "sent" } end
			function M.disconnect() end
			return M
		`,
		plugin.PermissionOverrides{
			Network:      []string{"127.0.0.1"},
			PrivateHosts: []string{"127.0.0.1"},
		},
		plugin.InstanceConfig{InstanceID: "att-par-1", AttachmentStore: attStore},
	)

	raw, err := inst.Call(ctx, "roundTrip", srv.URL)
	if err != nil {
		t.Fatalf("roundTrip failed: %v", err)
	}
	res := raw.(map[string]any)
	meta := res["meta"].(map[string]any)
	if meta["filename"] != "voice-note.opus" {
		t.Fatalf("expected Content-Disposition filename voice-note.opus, got %+v", meta)
	}
	if meta["contentType"] != "audio/ogg" {
		t.Fatalf("expected fallback contentType audio/ogg, got %+v", meta)
	}
	mu.Lock()
	ct := gotPartCT
	mu.Unlock()
	if ct != "audio/ogg" {
		t.Fatalf("expected multipart part Content-Type audio/ogg, got %q", ct)
	}
}

func TestWebSocketPingIntervalHeartbeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			mt, data, err := c.Read(r.Context())
			if err != nil {
				return
			}
			_ = c.Write(r.Context(), mt, data)
		}
	}))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	inst := startInlinePlugin(
		t,
		`{
			"id":"ws-hb","name":"WSHB","kind":"channel","version":"0.4.0","apiVersion":1,"minHostVersion":"0.4.0","main":"index.lua",
			"permissions":{"network":["127.0.0.1"],"privateHosts":["127.0.0.1"]}
		}`,
		`
			local bz_ws = require("bazaar.ws")
			local M = {}
			function M.testWS(url)
				local ws <close> = bz_ws.connect(url, { pingIntervalMs = 1000 })
				ws:send("ping-check")
				local echoed = ws:recv()
				ws:close()
				return echoed
			end
			function M.connect() end
			function M.send() return { status = "sent" } end
			function M.disconnect() end
			return M
		`,
		plugin.PermissionOverrides{},
		plugin.InstanceConfig{InstanceID: "ws-hb-1"},
	)

	got, err := inst.Call(ctx, "testWS", wsURL)
	if err != nil || got != "ping-check" {
		t.Fatalf("expected ws echo ping-check with pingIntervalMs enabled, got %v err=%v", got, err)
	}
}

func TestRedactorConcurrentAddAndRedact(t *testing.T) {
	r := host.NewRedactor("initial-secret-0000")
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i := range 50 {
				r.Add("dynamic-secret-" + string(rune('a'+g)) + "-" + strings.Repeat("x", (i%7)+4))
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for range 100 {
				out := r.RedactString("token=initial-secret-0000 other=dynamic-secret-a-xxxx")
				if strings.Contains(out, "initial-secret-0000") {
					t.Errorf("existing secret skipped during concurrent registration: %q", out)
				}
			}
		})
	}
	wg.Wait()
}
