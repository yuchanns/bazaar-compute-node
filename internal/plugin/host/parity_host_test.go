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

func TestWebSocketRecvCancellationPreservesSocketAndFrame(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	sendFrame := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		select {
		case msg := <-sendFrame:
			_ = c.Write(r.Context(), websocket.MessageText, []byte(msg))
			// Keep connection open briefly until client closes.
			_, _, _ = c.Read(r.Context())
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	inst := startInlinePlugin(
		t,
		`{
			"id":"ws-cancel","name":"WSCancel","kind":"channel","version":"0.4.0","apiVersion":1,"minHostVersion":"0.4.0","main":"index.lua",
			"permissions":{"network":["127.0.0.1"],"privateHosts":["127.0.0.1"]}
		}`,
		`
			local bz_ws = require("bazaar.ws")
			local sock = nil
			local M = {}
			function M.openSock(url)
				sock = bz_ws.connect(url)
				return true
			end
			function M.recvOnce()
				return sock:recv()
			end
			function M.closeSock()
				if sock then sock:close() end
			end
			function M.connect() end
			function M.send() return { status = "sent" } end
			function M.disconnect() end
			return M
		`,
		plugin.PermissionOverrides{},
		plugin.InstanceConfig{InstanceID: "ws-cancel-1"},
	)

	if _, err := inst.Call(ctx, "openSock", wsURL); err != nil {
		t.Fatalf("openSock failed: %v", err)
	}
	defer func() { _, _ = inst.Call(context.Background(), "closeSock") }()

	// First recv is canceled while awaiting an untimed frame.
	callCtx, callCancel := context.WithTimeout(ctx, 80*time.Millisecond)
	defer callCancel()
	if _, err := inst.Call(callCtx, "recvOnce"); err == nil {
		t.Fatal("expected canceled recvOnce call to return error")
	}

	// Now server sends a frame; a subsequent recv on the SAME socket must succeed and receive it intact.
	sendFrame <- "after-cancel"
	got, err := inst.Call(ctx, "recvOnce")
	if err != nil {
		t.Fatalf("subsequent recvOnce after cancellation failed: %v", err)
	}
	if got != "after-cancel" {
		t.Fatalf("expected frame 'after-cancel' after canceled recv, got %v", got)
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

func TestAttachmentUploadCanceledWithCallContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	reqStarted := make(chan struct{}, 1)
	reqCanceled := make(chan struct{}, 1)
	releaseServer := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case reqStarted <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
			select {
			case reqCanceled <- struct{}{}:
			default:
			}
		case <-releaseServer:
		}
	}))
	defer srv.Close()
	defer close(releaseServer)

	attStore, err := host.NewDiskAttachmentStore(filepath.Join(t.TempDir(), "att"))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := attStore.PutStream(ctx, "report.txt", "text/plain", strings.NewReader("payload"), 1024)
	if err != nil {
		t.Fatal(err)
	}

	inst := startInlinePlugin(
		t,
		`{
			"id":"att-cancel","name":"AttCancel","kind":"channel","version":"0.4.0","apiVersion":1,"minHostVersion":"0.4.0","main":"index.lua",
			"permissions":{"network":["127.0.0.1"],"privateHosts":["127.0.0.1"],"attachments":true}
		}`,
		`
			local attachments = require("bazaar.attachments")
			local M = {}
			function M.uploadSlow(attId, url)
				return attachments.upload({
					attachmentId = attId,
					url = url,
					fieldName = "file",
				})
			end
			function M.connect() end
			function M.send() return { status = "sent" } end
			function M.disconnect() end
			return M
		`,
		plugin.PermissionOverrides{},
		plugin.InstanceConfig{InstanceID: "att-cancel-1", AttachmentStore: attStore},
	)

	callCtx, callCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, callErr := inst.Call(callCtx, "uploadSlow", meta.ID, srv.URL+"/upload")
		done <- callErr
	}()

	select {
	case <-reqStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for upload request to reach server")
	}
	callCancel()

	select {
	case <-reqCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected HTTP upload request to be canceled promptly when Instance.Call context is canceled")
	}
	if err := <-done; err == nil {
		t.Fatal("expected canceled upload call to return an error")
	}
}

type blockingCollectionStore struct {
	started  chan struct{}
	canceled chan struct{}
}

func (s *blockingCollectionStore) Put(ctx context.Context, _, _, _, _ string, _ map[string]any) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case s.canceled <- struct{}{}:
	default:
	}
	return ctx.Err()
}

func (s *blockingCollectionStore) Get(ctx context.Context, _, _, _, _ string) (map[string]any, bool, error) {
	return nil, false, ctx.Err()
}

func (s *blockingCollectionStore) Delete(ctx context.Context, _, _, _, _ string) error {
	return ctx.Err()
}

func (s *blockingCollectionStore) Query(ctx context.Context, _, _, _ string, _ host.CollectionQuery) ([]map[string]any, error) {
	return nil, ctx.Err()
}

func (s *blockingCollectionStore) Count(ctx context.Context, _, _, _ string, _ map[string]any) (int64, error) {
	return 0, ctx.Err()
}

func TestCollectionsCanceledWithCallContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	store := &blockingCollectionStore{
		started:  make(chan struct{}, 1),
		canceled: make(chan struct{}, 1),
	}

	inst := startInlinePlugin(
		t,
		`{
			"id":"col-cancel","name":"ColCancel","kind":"channel","version":"0.4.0","apiVersion":1,"minHostVersion":"0.4.0","main":"index.lua",
			"collections":{"items":{"indexes":{"tag":"string"}}}
		}`,
		`
			local cols = require("bazaar.collections")
			local M = {}
			function M.putSlow()
				cols.put("items", "doc1", { tag = "v1" })
				return true
			end
			function M.connect() end
			function M.send() return { status = "sent" } end
			function M.disconnect() end
			return M
		`,
		plugin.PermissionOverrides{},
		plugin.InstanceConfig{InstanceID: "col-cancel-1", CollectionStore: store},
	)

	callCtx, callCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, callErr := inst.Call(callCtx, "putSlow")
		done <- callErr
	}()

	select {
	case <-store.started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for collection Put to start")
	}
	callCancel()

	select {
	case <-store.canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected collection Put context to cancel promptly on Instance.Call cancellation")
	}
	if err := <-done; err == nil {
		t.Fatal("expected canceled putSlow call to return an error")
	}
}

func TestMemoryCollectionStorePreservesInt64RoundTripInLua(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	inst := startInlinePlugin(
		t,
		`{
			"id":"col-int64","name":"ColInt64","kind":"channel","version":"0.4.0","apiVersion":1,"minHostVersion":"0.4.0","main":"index.lua",
			"collections":{"items":{"indexes":{"tag":"string"}}}
		}`,
		`
			local cols = require("bazaar.collections")
			local M = {}
			function M.roundTrip()
				local big = 9007199254740993
				cols.put("items", "doc1", { tag = "v1", big = big })
				local got = cols.get("items", "doc1")
				local rows = cols.query("items", { where = { tag = "v1" } })
				return {
					getStr = tostring(got.big),
					queryStr = tostring(rows[1].big),
					exactEq = (got.big == big) and (rows[1].big == big),
				}
			end
			function M.connect() end
			function M.send() return { status = "sent" } end
			function M.disconnect() end
			return M
		`,
		plugin.PermissionOverrides{},
		plugin.InstanceConfig{InstanceID: "col-int64-1"},
	)

	raw, err := inst.Call(ctx, "roundTrip")
	if err != nil {
		t.Fatalf("roundTrip failed: %v", err)
	}
	res := raw.(map[string]any)
	if res["getStr"] != "9007199254740993" || res["queryStr"] != "9007199254740993" || res["exactEq"] != true {
		t.Fatalf("64-bit integer lost precision across MemoryCollectionStore round-trip: %+v", res)
	}
}
