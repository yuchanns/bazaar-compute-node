package host_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

func startInlinePlugin(
	t *testing.T,
	manifestJSON string,
	code string,
	overrides plugin.PermissionOverrides,
	cfg plugin.InstanceConfig,
) *plugin.Instance {
	t.Helper()
	zipData, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(manifestJSON),
		"index.lua":   []byte(code),
	})
	if err != nil {
		t.Fatalf("pack inline plugin: %v", err)
	}
	zipPath := filepath.Join(t.TempDir(), "plugin.zip")
	if err := os.WriteFile(zipPath, zipData, 0o600); err != nil {
		t.Fatalf("write inline plugin archive: %v", err)
	}
	store := plugin.NewPackageStore(t.TempDir(), plugin.HostNode, "0.4.0")
	ctx := context.Background()
	insp, err := store.InspectArchive(ctx, zipPath, "")
	if err != nil {
		t.Fatalf("inspect inline plugin: %v", err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipPath,
		Source:      "local:" + zipPath,
		ApproveHash: insp.ApprovalHash,
	}); err != nil {
		t.Fatalf("install inline plugin: %v", err)
	}
	if err := store.SetOverrides(insp.Archive.Manifest.ID, overrides); err != nil {
		t.Fatalf("set inline plugin overrides: %v", err)
	}
	inst, err := plugin.StartInstance(ctx, store, insp.Archive.Manifest.ID, cfg)
	if err != nil {
		t.Fatalf("start inline plugin: %v", err)
	}
	t.Cleanup(func() { _ = inst.Stop() })
	return inst
}

func TestNetworkAllowlistSSRFWebSocketWebhookAndAttachments(t *testing.T) {
	ctx := context.Background()
	attDir := t.TempDir()
	attStore, err := host.NewDiskAttachmentStore(attDir)
	if err != nil {
		t.Fatal(err)
	}

	payloadBytes := []byte("streaming-attachment-payload-" + strings.Repeat("Z", 8192))
	expectedSum := sha256.Sum256(payloadBytes)
	expectedHex := hex.EncodeToString(expectedSum[:])

	var uploadedBody []byte
	var uploadMu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"hello":"world"}`))
		case "/redirect-evil":
			http.Redirect(w, r, "https://not-allowed.example/secret", http.StatusFound)
		case "/file":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(payloadBytes)
		case "/upload":
			mr, err := r.MultipartReader()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			part, err := mr.NextPart()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			data, _ := io.ReadAll(part)
			uploadMu.Lock()
			uploadedBody = data
			uploadMu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("uploaded"))
		case "/ws":
			c, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer c.CloseNow()
			typ, msg, err := c.Read(r.Context())
			if err != nil {
				return
			}
			_ = c.Write(r.Context(), typ, append([]byte("echo:"), msg...))
			_ = c.Close(websocket.StatusNormalClosure, "bye")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	t.Run("SSRF blocks loopback unless explicitly in privateHosts and ignores HTTP_PROXY", func(t *testing.T) {
		t.Setenv("HTTP_PROXY", "http://198.51.100.1:8080")
		t.Setenv("HTTPS_PROXY", "http://198.51.100.1:8080")

		manifest := `
id = "ch-ssrf"
name = "SSRF Test"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
`
		code := `
			local http = require("bazaar.http")
			local M = {}
			function M.connect(url)
				local res = http.request(url)
				return res.body
			end
			function M.send() end
			function M.disconnect() end
			return M
		`
		inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{})
		if _, err := inst.Call(ctx, "connect", srv.URL+"/ok"); err == nil {
			t.Fatal("expected SSRF loopback connection to be blocked without privateHosts")
		}

		instAllowed := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{
			PrivateHosts: []string{"127.0.0.1"},
		}, plugin.InstanceConfig{})
		got, err := instAllowed.Call(ctx, "connect", srv.URL+"/ok")
		if err != nil || !strings.Contains(got.(string), "world") {
			t.Fatalf("expected direct request ignoring HTTP_PROXY to succeed, got=%v err=%v", got, err)
		}
	})

	t.Run("allowed http, redirect guard, ws, webhook, and streaming attachments", func(t *testing.T) {
		manifest := `
id = "ch-net"
name = "Net Test"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["webhook"]
[permissions]
network = ["127.0.0.1"]
webhook = true
attachments = true
`
		code := `
			local http = require("bazaar.http")
			local json = require("bazaar.json")
			local attachments = require("bazaar.attachments")
			local ws = require("bazaar.ws")
			local M = {}
			function M.connect(baseUrl)
				local okRes = http.request(baseUrl .. "/ok")
				local parsed = json.decode(okRes.body)

				local redirectBlocked = not pcall(function()
					http.request(baseUrl .. "/redirect-evil")
				end)

				local meta = attachments.download({
					url = baseUrl .. "/file",
					filename = "sample.bin",
				})
				local up = attachments.upload({
					attachmentId = meta.attachmentId,
					url = baseUrl .. "/upload",
					fieldName = "file",
				})

				local disallowedUploadBlocked = not pcall(function()
					attachments.upload({
						attachmentId = meta.attachmentId,
						url = "https://disallowed.example/upload",
						fieldName = "file",
					})
				end)

				local wsUrl = baseUrl:gsub("^http://", "ws://") .. "/ws"
				local sock <close> = ws.connect(wsUrl)
				sock:send("ping")
				local wsReply, kind = sock:recv()
				assert(kind == "text")
				local eofData, eofKind, closeCode = sock:recv()
				assert(eofData == nil and eofKind == "closed" and closeCode == 1000)

				return {
					hello = parsed.hello,
					redirectBlocked = redirectBlocked,
					attSize = meta.size,
					attSha = meta.sha256,
					uploadStatus = up.status,
					disallowedUploadBlocked = disallowedUploadBlocked,
					wsReply = wsReply,
				}
			end
			function M.send() end
			function M.disconnect() end
			function M.handleWebhook(req)
				return { status = 202, headers = { ["x-plugin"] = "ok" }, body = "got:" .. req.body }
			end
			return M
		`
		inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{
			PrivateHosts: []string{"127.0.0.1"},
		}, plugin.InstanceConfig{
			AttachmentStore: attStore,
		})

		rawRes, err := inst.Call(ctx, "connect", srv.URL)
		if err != nil {
			t.Fatalf("connect failed: %v", err)
		}
		res := rawRes.(map[string]any)
		if res["hello"] != "world" {
			t.Fatalf("unexpected http hello: %v", res)
		}
		if res["redirectBlocked"] != true {
			t.Fatalf("expected disallowed redirect to be blocked: %v", res)
		}
		if res["attSha"] != expectedHex || res["uploadStatus"] != int64(201) || res["disallowedUploadBlocked"] != true {
			t.Fatalf("unexpected attachment result: %v", res)
		}
		if res["wsReply"] != "echo:ping" {
			t.Fatalf("unexpected wsReply: %v", res["wsReply"])
		}
		uploadMu.Lock()
		gotUpload := string(uploadedBody)
		uploadMu.Unlock()
		if gotUpload != string(payloadBytes) {
			t.Fatalf("uploaded attachment payload mismatch: len %d vs %d", len(gotUpload), len(payloadBytes))
		}

		dispatcher := host.NewWebhookDispatcher()
		dispatcher.Register("inst-1", func(ctx context.Context, req host.WebhookRequest) (host.WebhookResponse, error) {
			raw, err := inst.Call(ctx, "handleWebhook", req)
			if err != nil {
				return host.WebhookResponse{}, err
			}
			b, _ := json.Marshal(raw)
			var out host.WebhookResponse
			_ = json.Unmarshal(b, &out)
			return out, nil
		})
		rec := httptest.NewRecorder()
		httpReq := httptest.NewRequest(http.MethodPost, "/webhooks/inst-1/events", strings.NewReader("hello-hook"))
		dispatcher.ServeHTTP(rec, httpReq)
		if rec.Code != http.StatusAccepted || rec.Body.String() != "got:hello-hook" || rec.Header().Get("x-plugin") != "ok" {
			t.Fatalf("unexpected webhook response: code=%d body=%q hdr=%q", rec.Code, rec.Body.String(), rec.Header().Get("x-plugin"))
		}
	})

	t.Run("sequential http requests reuse shared guarded transport connections", func(t *testing.T) {
		var newConns atomic.Int32
		keepAliveSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("ok"))
		}))
		keepAliveSrv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
			if st == http.StateNew {
				newConns.Add(1)
			}
		}
		keepAliveSrv.Start()
		defer keepAliveSrv.Close()

		manifest := `
id = "ch-keepalive"
name = "KeepAlive Test"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
`
		code := `
			local http = require("bazaar.http")
			local M = {}
			function M.connect(url)
				for i = 1, 10 do
					local res = http.request(url)
					assert(res.status == 200 and res.body == "ok")
				end
				return true
			end
			function M.send() end
			function M.disconnect() end
			return M
		`
		inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{
			PrivateHosts: []string{"127.0.0.1"},
		}, plugin.InstanceConfig{})
		if _, err := inst.Call(ctx, "connect", keepAliveSrv.URL); err != nil {
			t.Fatalf("sequential requests failed: %v", err)
		}
		if got := newConns.Load(); got > 2 {
			t.Fatalf("expected HTTP keep-alive connection reuse across 10 sequential requests, opened %d connections", got)
		}
	})
}

func TestFSGuardSymlinkEscape(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()
	outsideDir := t.TempDir()
	stateDir := t.TempDir()

	if err := os.WriteFile(filepath.Join(wsDir, "ok.txt"), []byte("inside-workspace"), 0o600); err != nil {
		t.Fatal(err)
	}
	stateFile := filepath.Join(stateDir, "state.json")
	if err := os.WriteFile(stateFile, []byte(`{"ok":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	secretFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	hasSymlink := true
	if err := os.Symlink(secretFile, filepath.Join(wsDir, "escape-link.txt")); err != nil {
		if runtime.GOOS == "windows" {
			hasSymlink = false
		} else {
			t.Fatal(err)
		}
	}

	manifest := `
id = "h-fs"
name = "FS Harness"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"

[permissions]
fs_read = [` + strconv.Quote(filepath.ToSlash(stateDir)) + `]
`
	code := `
		local fs = require("bazaar.fs")
		local M = {}
		function M.openSession(statePath, outsidePath, checkSymlink)
			local okContent = fs.readFile("ok.txt")
			local stateContent = fs.readFile(statePath)
			local traversalBlocked = not pcall(function() fs.readFile(outsidePath) end)
			local symlinkBlocked = not checkSymlink
			if checkSymlink then
				symlinkBlocked = not pcall(function() fs.readFile("escape-link.txt") end)
			end
			return {
				okContent = okContent,
				stateContent = stateContent,
				traversalBlocked = traversalBlocked,
				symlinkBlocked = symlinkBlocked,
			}
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession() end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: wsDir,
	})

	raw, err := inst.Call(ctx, "openSession", stateFile, secretFile, hasSymlink)
	if err != nil {
		t.Fatalf("openSession failed: %v", err)
	}
	res := raw.(map[string]any)
	if res["okContent"] != "inside-workspace" || res["stateContent"] != `{"ok":true}` || res["traversalBlocked"] != true || res["symlinkBlocked"] != true {
		t.Fatalf("FS guard check failed: %+v", res)
	}
	if plugin.IsBuiltinHostModule("bazaar.sqlite") {
		t.Fatal("bazaar.sqlite must not be exposed as a built-in host module")
	}
}

func TestCryptoCompressSecretsRedactionKVCollectionsAndHostAPI(t *testing.T) {
	ctx := context.Background()

	var logs []host.LogEntry
	var logMu sync.Mutex

	manifest := `
id = "br-stdlib"
name = "Stdlib Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
host_api = ["agents.*"]
[collections.events.indexes]
kind = "string"
seq = "number"
`
	code := `
		local secrets = require("bazaar.secrets")
		local log = require("bazaar.log")
		local crypto = require("bazaar.crypto")
		local compress = require("bazaar.compress")
		local kv = require("bazaar.kv")
		local collections = require("bazaar.collections")
		local api = require("bazaar.api")
		local M = {}
		function M.start()
			local secret = secrets.get("apiToken")
			log.info("connecting with token " .. secret, { nested = { token = secret } })

			local hash = crypto.sha256("hello")
			local mac256 = crypto.hmacSha256("key", "msg")
			local key = crypto.randomBytes(32)
			local nonce = crypto.randomBytes(12)
			local ct = crypto.aesGcmEncrypt(key, nonce, "secret-msg", "aad")
			local pt = crypto.aesGcmDecrypt(key, nonce, ct, "aad")
			local ptB64 = crypto.base64Encode(pt)

			local iv = crypto.randomBytes(16)
			local cbcCt = crypto.aesCbcEncrypt(key, iv, "cbc-hello")
			local cbcPt = crypto.base64Encode(crypto.aesCbcDecrypt(key, iv, cbcCt))

			local gz = compress.gzipCompress("compress-me-please")
			local ungz = crypto.base64Encode(compress.gzipDecompress(gz))

			kv.set("k:1", "v1")
			kv.set("k:2", "v2")
			local gotK1 = kv.get("k:1")
			local listK = kv.list("k:", 10)

			collections.put("events", "e1", { kind = "turn", seq = 1, detail = "a" })
			collections.put("events", "e2", { kind = "turn", seq = 2, detail = "b" })
			local queried = collections.query("events", { where = { kind = "turn" }, orderBy = "seq", desc = true, limit = 1 })
			local count = collections.count("events", { where = { kind = "turn" } })
			local unindexedBlocked = not pcall(function()
				collections.query("events", { where = { detail = "a" } })
			end)

			local allowedApi = api.call("agents.list", { active = true })
			local deniedApi = not pcall(function()
				api.call("node.upgrade", {})
			end)

			return {
				hash = hash,
				macLen = #mac256,
				ptB64 = ptB64,
				cbcPt = cbcPt,
				ungz = ungz,
				gotK1 = gotK1,
				kvCount = #listK,
				topSeq = queried[1] and queried[1].seq or nil,
				colCount = count,
				unindexedBlocked = unindexedBlocked,
				allowedApiCount = allowedApi.count,
				deniedApi = deniedApi,
			}
		end
		function M.stop() end
		return M
	`

	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		Secrets: map[string]string{
			"apiToken": "super-secret-token-98765",
		},
		LogSink: func(e host.LogEntry) {
			logMu.Lock()
			logs = append(logs, e)
			logMu.Unlock()
		},
		HostAPIHandler: func(_ context.Context, method string, _ map[string]any) (any, error) {
			return map[string]any{"method": method, "count": 3}, nil
		},
	})

	raw, err := inst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	res := raw.(map[string]any)
	if res["hash"] != "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824" {
		t.Fatalf("unexpected sha256: %v", res["hash"])
	}
	if res["macLen"] != int64(64) || res["ptB64"] != "c2VjcmV0LW1zZw==" || res["cbcPt"] != "Y2JjLWhlbGxv" || res["ungz"] != "Y29tcHJlc3MtbWUtcGxlYXNl" {
		t.Fatalf("crypto/compress check failed: %+v", res)
	}
	if res["gotK1"] != "v1" || res["kvCount"] != int64(2) || res["topSeq"] != int64(2) || res["colCount"] != int64(2) || res["unindexedBlocked"] != true {
		t.Fatalf("kv/collections check failed: %+v", res)
	}
	if res["allowedApiCount"] != int64(3) || res["deniedApi"] != true {
		t.Fatalf("host.api check failed: %+v", res)
	}

	logMu.Lock()
	defer logMu.Unlock()
	if len(logs) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(logs))
	}
	if strings.Contains(logs[0].Message, "super-secret-token-98765") || !strings.Contains(logs[0].Message, "[REDACTED]") {
		t.Fatalf("secret leaked in log message: %q", logs[0].Message)
	}
	nested := logs[0].Fields["nested"].(map[string]any)
	if nested["token"] != "[REDACTED]" {
		t.Fatalf("secret leaked in nested log field: %+v", nested)
	}
}

func TestDiskAttachmentStorePersistsMetadataAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	store1, err := host.NewDiskAttachmentStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := store1.PutStream(context.Background(), "report.txt", "text/plain", strings.NewReader("persisted-bytes"), 1024)
	if err != nil {
		t.Fatal(err)
	}

	store2, err := host.NewDiskAttachmentStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	statMeta, err := store2.Stat(meta.ID)
	if err != nil {
		t.Fatalf("Stat after restart failed: %v", err)
	}
	if statMeta != meta {
		t.Fatalf("metadata mismatch after restart: got %+v want %+v", statMeta, meta)
	}
	rc, openMeta, err := store2.Open(meta.ID)
	if err != nil {
		t.Fatalf("Open after restart failed: %v", err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "persisted-bytes" || openMeta != meta {
		t.Fatalf("unexpected reopened content=%q meta=%+v", string(data), openMeta)
	}
}

func TestMemoryCollectionStoreTypeAwareFiltersAndKVRefresh(t *testing.T) {
	ctx := context.Background()

	col := host.NewMemoryCollectionStore()
	_ = col.Put(ctx, "p1", "i1", "items", "d1", map[string]any{"active": true, "score": 1})
	_ = col.Put(ctx, "p1", "i1", "items", "d2", map[string]any{"active": "true", "score": "1"})
	_ = col.Put(ctx, "p1", "i1", "items", "d3", map[string]any{"status": nil})
	_ = col.Put(ctx, "p1", "i1", "items", "d4", map[string]any{"status": "<nil>"})

	if rows, err := col.Query(ctx, "p1", "i1", "items", host.CollectionQuery{Where: map[string]any{"active": true}}); err != nil || len(rows) != 1 {
		t.Fatalf("expected only boolean true doc to match active=true, got %+v err=%v", rows, err)
	}
	if rows, err := col.Query(ctx, "p1", "i1", "items", host.CollectionQuery{Where: map[string]any{"status": "<nil>"}}); err != nil || len(rows) != 1 {
		t.Fatalf("expected only literal '<nil>' string doc to match, got %+v err=%v", rows, err)
	}
	if n, err := col.Count(ctx, "p1", "i1", "items", map[string]any{"score": float64(1)}); err != nil || n != 1 {
		t.Fatalf("expected only numeric 1 doc to match score=1, got n=%d err=%v", n, err)
	}

	kv := host.NewMemoryKVStore()
	for iter := range 50 {
		_ = kv.Set(ctx, "p1", "i1", "k", "old", time.Millisecond)
		time.Sleep(2 * time.Millisecond)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _, _ = kv.Get(ctx, "p1", "i1", "k")
		})
		wg.Go(func() {
			_ = kv.Set(ctx, "p1", "i1", "k", "fresh", time.Minute)
		})
		wg.Wait()
		val, ok, err := kv.Get(ctx, "p1", "i1", "k")
		if err != nil || !ok || val != "fresh" {
			t.Fatalf("iter %d: expired Get clobbered refreshed KV entry: val=%q ok=%v err=%v", iter, val, ok, err)
		}
	}
}

func TestHostMatcherNormalizesBracketedAndNonCanonicalIPLiterals(t *testing.T) {
	guard := host.NewNetworkGuard(host.Policy{
		AllowedHosts: []string{"[::1]", "[2001:0db8::0001]"},
		PrivateHosts: []string{"[::1]"},
	})
	req, err := http.NewRequest(http.MethodGet, "http://[::1]:8080/health", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.AllowRequest(req); err != nil {
		t.Fatalf("expected bracketed [::1] allowlist entry to permit http://[::1]:8080, got: %v", err)
	}
	req2, err := http.NewRequest(http.MethodGet, "https://[2001:db8::1]/ping", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.AllowRequest(req2); err != nil {
		t.Fatalf("expected non-canonical [2001:0db8::0001] rule to match canonical [2001:db8::1], got: %v", err)
	}
	matcher := host.NewHostMatcher([]string{"[::1]"})
	if !matcher.MatchHost("::1") || !matcher.MatchHost("[::1]") {
		t.Fatal("expected HostMatcher([::1]) to match both ::1 and [::1]")
	}
}

func TestHTTPBinaryBodyAndJSONNullRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var mu sync.Mutex
	var receivedBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		receivedBody = b
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	inst := startInlinePlugin(t, `
id = "br-bin-json"
name = "Binary & JSON Null Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`, `
		local http = require("bazaar.http")
		local json = require("bazaar.json")
		return {
			start = function(url)
				local raw = "\x1f\x8b\x08\xff\x00\xfe\x80"
				local res = http.request({
					url = url,
					method = "POST",
					headers = { ["Content-Type"] = "application/octet-stream" },
					body = raw,
				})
				local arrMid = json.encode(json.decode("[1,null,3]"))
				local arrTail = json.encode(json.decode("[1,null]"))
				local objNull = json.encode(json.decode('{"a":null,"b":1}'))
				local topNull = json.decode("null")
				local trailingOk = pcall(function() return json.decode('{"ok":true}garbage') end)
				local wsOk, wsVal = pcall(function() return json.decode('  {"ok":true}  \n ') end)
				return {
					status = res.status,
					arrMid = arrMid,
					arrTail = arrTail,
					objNull = objNull,
					topNullEq = (topNull == json.null),
					topNullEnc = json.encode(topNull),
					trailingOk = trailingOk,
					wsOk = wsOk and wsVal.ok,
				}
			end,
			stop = function() end,
		}
	`, plugin.PermissionOverrides{}, plugin.InstanceConfig{})

	outRaw, err := inst.Call(ctx, "start", srv.URL)
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	res := outRaw.(map[string]any)
	if res["status"] != int64(200) {
		t.Fatalf("expected HTTP 200, got %+v", res)
	}
	mu.Lock()
	gotBody := append([]byte(nil), receivedBody...)
	mu.Unlock()
	wantBody := []byte{0x1f, 0x8b, 0x08, 0xff, 0x00, 0xfe, 0x80}
	if !bytes.Equal(gotBody, wantBody) {
		t.Fatalf("HTTP binary body corrupted: got %x, want %x", gotBody, wantBody)
	}
	if res["arrMid"] != "[1,null,3]" || res["arrTail"] != "[1,null]" || res["objNull"] != `{"a":null,"b":1}` || res["topNullEq"] != true || res["topNullEnc"] != "null" || res["trailingOk"] != false || res["wsOk"] != true {
		t.Fatalf("JSON null/trailing check failed: %+v", res)
	}
}

func TestWebSocketCosocketRecvTimeoutAndToBeClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			mt, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			_ = conn.Write(r.Context(), mt, append([]byte("echo:"), data...))
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	inst := startInlinePlugin(t, `
id = "br-ws-cosocket"
name = "WS Cosocket Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`, `
		local bz_ws = require("bazaar.ws")
		return {
			start = function(url)
				local sockRef
				local reply1, reply2, kind2, timedOut
				do
					local ws <close> = bz_ws.connect(url)
					sockRef = ws
					-- Timeout on idle recv must NOT close the connection.
					local d, k = ws:recv(40)
					timedOut = (d == nil and k == "timeout" and not ws:closed())
					collectgarbage("collect")
					collectgarbage("collect")
					ws:send("ping")
					reply1 = ws:recv()
					ws:send("\x00\x01\xff", true)
					reply2, kind2 = ws:recv()
				end
				return {
					timedOut = timedOut,
					reply1 = reply1,
					reply2Len = #reply2,
					kind2 = kind2,
					closedAfterScope = sockRef:closed(),
				}
			end,
			stop = function() end,
		}
	`, plugin.PermissionOverrides{}, plugin.InstanceConfig{})

	outRaw, err := inst.Call(ctx, "start", wsURL)
	if err != nil {
		t.Fatalf("ws cosocket test failed: %v", err)
	}
	res := outRaw.(map[string]any)
	if res["timedOut"] != true || res["reply1"] != "echo:ping" || res["reply2Len"] != int64(8) || res["kind2"] != "binary" || res["closedAfterScope"] != true {
		t.Fatalf("unexpected cosocket ws result: %+v", res)
	}
}

func TestHostAPICallNormalizesTypedStructsAndSlices(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	type item struct {
		ID   string `json:"id"`
		Seq  int64  `json:"seq"`
		Rate float64 `json:"rate"`
	}
	inst := startInlinePlugin(t, `
id = "br-hostapi-typed"
name = "HostAPI Typed Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
host_api = ["events.*", "node.*"]
`, `
		local api = require("bazaar.api")
		return {
			start = function()
				local res = api.call("events.since", { afterSeq = 0 })
				local first = res.events[1]
				return {
					count = #res.events,
					id = first.id,
					seq = first.seq,
					isInt = math.type(first.seq) == "integer",
					rate = first.rate,
				}
			end,
			stop = function() end,
		}
	`, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		HostAPIHandler: func(_ context.Context, method string, _ map[string]any) (any, error) {
			if method != "events.since" {
				return nil, fmt.Errorf("unexpected method %s", method)
			}
			return map[string]any{
				"events": []item{{ID: "ev-1", Seq: 9007199254740993, Rate: 1.5}},
			}, nil
		},
	})

	outRaw, err := inst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("bazaar.api.call with typed slice failed: %v", err)
	}
	res := outRaw.(map[string]any)
	if res["count"] != int64(1) || res["id"] != "ev-1" || res["seq"] != int64(9007199254740993) || res["isInt"] != true || res["rate"] != 1.5 {
		t.Fatalf("unexpected normalized hostApi result: %+v", res)
	}
}
