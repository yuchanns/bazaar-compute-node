package host_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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
		`
id = "fs-tail"
name = "FSTail"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`,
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
			_, _ = w.Write([]byte("sample-opus-audio"))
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
		`
id = "att-par"
name = "AttPar"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["example.com"]
attachments = true
`,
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
		`
id = "ws-hb"
name = "WSHB"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`,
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
		`
id = "ws-cancel"
name = "WSCancel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`,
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
		`
id = "att-cancel"
name = "AttCancel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
attachments = true
`,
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
		`
id = "col-cancel"
name = "ColCancel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[collections.items.indexes]
tag = "string"
`,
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
		`
id = "col-int64"
name = "ColInt64"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[collections.items.indexes]
tag = "string"
`,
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

func TestAttachmentsDecryptReadChunkHashAndNoRedirect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	key := []byte("0123456789abcdef0123456789abcdef") // 32 bytes (AES-256)
	iv := key[:16]
	plaintext := bytes.Repeat([]byte("Encrypted photo bytes for 32-byte PKCS7 padding. "), 200)
	padLen := 32 - (len(plaintext) % 32)
	padded := append(append([]byte(nil), plaintext...), bytes.Repeat([]byte{byte(padLen)}, padLen)...)
	ciphertext := make([]byte, len(padded))
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ciphertext, padded)

	wantSHA := sha256.Sum256(plaintext)
	wantMD5 := md5.Sum(plaintext)

	var sawRedirectTarget atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/encrypted":
			w.Header().Set("Content-Disposition", `attachment; filename="%E6%B5%8B%E8%AF%95.jpg"`)
			w.Header().Set("Content-Type", "application/octet-stream")
			// Stream in uneven chunks to exercise streaming CBC holdback.
			for off := 0; off < len(ciphertext); off += 777 {
				end := min(off+777, len(ciphertext))
				_, _ = w.Write(ciphertext[off:end])
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			}
		case "/bad-pad":
			bad := append([]byte(nil), ciphertext...)
			bad[len(bad)-1] ^= 0xff
			_, _ = w.Write(bad)
		case "/redirect":
			http.Redirect(w, r, "/secret-sink", http.StatusFound)
		case "/secret-sink":
			sawRedirectTarget.Store(true)
			_, _ = w.Write([]byte("leaked"))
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
		`
id = "att-wecom-prim"
name = "AttWeComPrim"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["example.com"]
attachments = true
`,
		`
			local attachments = require("bazaar.attachments")
			local http = require("bazaar.http")
			local crypto = require("bazaar.crypto")
			local M = {}
			function M.exercise(baseUrl, keyBytes, ivBytes)
				local meta = attachments.download({
					url = baseUrl .. "/encrypted",
					decrypt = {
						algorithm = "aes-cbc",
						key = keyBytes,
						iv = ivBytes,
						paddingBlockSize = 32,
					},
				})
				local md5Hex = attachments.hash(meta.attachmentId, "md5")
				local shaHex = attachments.hash(meta.attachmentId, "sha256")
				local parts = {}
				local offset = 0
				while true do
					local chunk = attachments.readChunk(meta.attachmentId, offset, 1024)
					if not chunk then
						break
					end
					parts[#parts + 1] = chunk
					offset = offset + #chunk
				end
				local joined = table.concat(parts)

				local badOk = pcall(attachments.download, {
					url = baseUrl .. "/bad-pad",
					decrypt = {
						algorithm = "aes-cbc",
						key = keyBytes,
						iv = ivBytes,
						paddingBlockSize = 32,
					},
				})
				local dlRedirOk = pcall(attachments.download, {
					url = baseUrl .. "/redirect",
					headers = { Cookie = "sid=secret" },
					allowRedirects = false,
				})
				local httpRedir = http.request({
					url = baseUrl .. "/redirect",
					headers = { Cookie = "sid=secret" },
					allowRedirects = false,
				})
				local enc32 = crypto.aesCbcEncrypt(keyBytes, ivBytes, "hello-32", 32)
				local dec32 = crypto.aesCbcDecrypt(keyBytes, ivBytes, enc32, 32)
				return {
					filename = meta.filename,
					contentType = meta.contentType,
					size = meta.size,
					sha256 = meta.sha256,
					hashSha256 = shaHex,
					hashMd5 = md5Hex,
					cryptoMd5 = crypto.md5(joined),
					chunkCount = #parts,
					joinedLen = #joined,
					badOk = badOk,
					dlRedirOk = dlRedirOk,
					httpRedirStatus = httpRedir.status,
					dec32 = dec32,
				}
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
		plugin.InstanceConfig{InstanceID: "att-wecom-prim-1", AttachmentStore: attStore},
	)

	raw, err := inst.Call(ctx, "exercise", srv.URL, string(key), string(iv))
	if err != nil {
		t.Fatalf("exercise failed: %v", err)
	}
	res := raw.(map[string]any)
	if res["filename"] != "测试.jpg" {
		t.Fatalf("expected unescaped filename 测试.jpg, got %v", res["filename"])
	}
	if res["contentType"] != "image/jpeg" {
		t.Fatalf("expected guessed plaintext image/jpeg contentType, got %v", res["contentType"])
	}
	if res["sha256"] != hex.EncodeToString(wantSHA[:]) || res["hashSha256"] != hex.EncodeToString(wantSHA[:]) {
		t.Fatalf("sha256 mismatch: %+v", res)
	}
	if res["hashMd5"] != hex.EncodeToString(wantMD5[:]) || res["cryptoMd5"] != hex.EncodeToString(wantMD5[:]) {
		t.Fatalf("md5 mismatch: %+v", res)
	}
	if res["badOk"] != false {
		t.Fatalf("expected invalid padding download to fail")
	}
	if res["dlRedirOk"] != false {
		t.Fatalf("expected allowRedirects=false attachment download to fail on 302")
	}
	if res["httpRedirStatus"] != int64(302) && res["httpRedirStatus"] != float64(302) {
		t.Fatalf("expected allowRedirects=false http status 302, got %v", res["httpRedirStatus"])
	}
	if sawRedirectTarget.Load() {
		t.Fatalf("allowRedirects=false leaked request to redirect target")
	}
	if res["dec32"] != "hello-32" {
		t.Fatalf("expected 32-byte padded AES-CBC round-trip hello-32, got %v", res["dec32"])
	}
}

func TestWSConnectPreservesRFC6455HeaderCasing(t *testing.T) {
	ctx := t.Context()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var rawHeaderMu sync.Mutex
	var rawHeaders string
	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		var hdrBuf strings.Builder
		var wsKey string
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				errCh <- err
				return
			}
			hdrBuf.WriteString(line)
			if line == "\r\n" {
				break
			}
			if val, ok := strings.CutPrefix(line, "Sec-WebSocket-Key:"); ok {
				wsKey = strings.TrimSpace(val)
			}
		}
		rawHeaderMu.Lock()
		rawHeaders = hdrBuf.String()
		rawHeaderMu.Unlock()

		if wsKey == "" {
			_, _ = conn.Write([]byte("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"))
			errCh <- nil
			return
		}
		sum := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		accept := base64.StdEncoding.EncodeToString(sum[:])
		resp := "HTTP/1.1 101 Switching Protocols\r\n" +
			"Upgrade: websocket\r\n" +
			"Connection: Upgrade\r\n" +
			"Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
		_, _ = conn.Write([]byte(resp))
		// Keep socket open briefly until the client closes it.
		_, _ = io.Copy(io.Discard, br)
		errCh <- nil
	}()

	inst := startInlinePlugin(
		t,
		`
id = "ws-rfc6455-case"
name = "WSRFC6455Case"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["example.com"]
`,
		`
			local ws = require("bazaar.ws")
			local M = {}
			function M.dial(u)
				local c = ws.connect(u, { protocols = { "chat" } })
				c:close(1000, "done")
				return true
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
		plugin.InstanceConfig{InstanceID: "ws-rfc6455-case-1"},
	)

	res, err := inst.Call(ctx, "dial", "ws://"+ln.Addr().String()+"/")
	if err != nil {
		t.Fatalf("ws.connect failed: %v", err)
	}
	if res != true {
		t.Fatalf("expected true, got %v", res)
	}
	if srvErr := <-errCh; srvErr != nil {
		t.Fatalf("loopback raw ws server error: %v", srvErr)
	}

	rawHeaderMu.Lock()
	got := rawHeaders
	rawHeaderMu.Unlock()
	for _, want := range []string{"Sec-WebSocket-Key:", "Sec-WebSocket-Version:", "Sec-WebSocket-Protocol:"} {
		if !strings.Contains(got, want) {
			t.Fatalf("wire handshake missing exact RFC 6455 header %q:\n%s", want, got)
		}
	}
	for _, bad := range []string{"Sec-Websocket-Key:", "Sec-Websocket-Version:", "Sec-Websocket-Protocol:"} {
		if strings.Contains(got, bad) {
			t.Fatalf("wire handshake still contained canonicalized header %q:\n%s", bad, got)
		}
	}
}
