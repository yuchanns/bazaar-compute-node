package tests

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
	"github.com/yuchanns/bazaar-compute-node/internal/reminders"
)

type starlinkGrant struct {
	allowAPI []string
	allowEnv []string
	readRoot string
}

func (g starlinkGrant) Module(name string) error {
	if name == "bcn.http" || (name == "bcn.fs" && g.readRoot != "") {
		return nil
	}
	return fmt.Errorf("module %s denied", name)
}

func (g starlinkGrant) Dial(bcn.Endpoint) error { return nil }
func (g starlinkGrant) Exec(bcn.Command) error  { return errors.New("exec denied") }
func (g starlinkGrant) Read(path string) error {
	if g.readRoot != "" {
		rel, err := filepath.Rel(g.readRoot, path)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return nil
		}
	}
	return errors.New("read denied")
}
func (g starlinkGrant) Write(path string) (string, error) { return "", errors.New("write denied") }
func (g starlinkGrant) Env(field string) error {
	if slices.Contains(g.allowEnv, field) {
		return nil
	}
	return fmt.Errorf("env %s denied", field)
}
func (g starlinkGrant) Call(service, method string) error {
	if slices.Contains(g.allowAPI, service+"."+method) || slices.Contains(g.allowAPI, service+".*") {
		return nil
	}
	return fmt.Errorf("call %s.%s denied", service, method)
}

type grantedStarlink struct {
	*bcn.LuaPlugin
	grant bcn.Grant
}

func (g grantedStarlink) Grant(bcn.Instance) (bcn.Grant, error) { return g.grant, nil }

const testStarlinkLua = `
local bcn = require "bcn"
local http = require "bcn.http"

local server_url
local token
local rev = REV_TAG
local stopped = false

local quit = bcn.quit
bcn.quit = function()
	stopped = true
	pcall(bcn.audit.unsubscribe)
	pcall(bcn.call, ".ipc", "cancel")
	quit()
end

local function post_json(path, body_str)
	pcall(http.request, {
		method = "POST",
		url = server_url .. path,
		headers = {
			["Authorization"] = "Bearer " .. token,
			["Content-Type"] = "application/json",
		},
		body = body_str,
		timeout_ms = 5000,
	})
end

local function run_call(number, req)
	local args_json = req.args ~= nil and bcn.json.encode(req.args) or "[]"
	local kwargs_json = req.kwargs ~= nil and bcn.json.encode(req.kwargs) or "{}"
	local timeout_ms = req.timeout_ms or 5000
	local ok, status, wire_or_err = pcall(bcn.call, ".ipc", "call", req.service, req.method, args_json, kwargs_json, timeout_ms)
	local body
	if not ok then
		local kind = "RuntimeError"
		if type(status) == "table" and status.code == "GRANT_DENIED" then
			kind = "PermissionError"
		end
		body = bcn.json.encode({ kind = "error", type = kind, message = tostring(status) })
	elseif status ~= "ok" then
		body = bcn.json.encode({ kind = "error", type = "ValueError", message = tostring(wire_or_err) })
	else
		body = wire_or_err
	end
	if not stopped then
		post_json("/announce/" .. tostring(number), body)
	end
end

bcn.start({
	start = function(opts)
		server_url = opts.server
		token = opts.token
		bcn.audit.subscribe("raw")
		post_json("/started", bcn.json.encode({ rev = rev, token = token, id = bcn.instance.id }))
		bcn.fork(function()
			while not stopped do
				local ok, res = pcall(http.request, {
					method = "GET",
					url = server_url .. "/poll",
					headers = { ["Authorization"] = "Bearer " .. token },
					timeout_ms = 2000,
				})
				if not stopped and ok and res.status == 200 and res.body ~= "" then
					local decoded = bcn.json.decode(res.body)
					if decoded and decoded.calls then
						for i = 1, #decoded.calls do
							local c = decoded.calls[i]
							bcn.fork(function()
								run_call(c.number, c.request)
							end)
						end
					end
				elseif not stopped then
					bcn.sleep(20)
				end
			end
		end)
		return true
	end,
	audit = function(run_id, seq, json_line)
		if stopped then
			return
		end
		post_json("/report", '{"run_id":' .. bcn.json.encode(run_id) .. ',"sequence":' .. tostring(seq) .. ',"event":' .. json_line .. '}')
	end,
})
`

type starlinkPendingCall struct {
	Number  int64          `json:"number"`
	Request map[string]any `json:"request"`
}

type starlinkPeer struct {
	srv      *httptest.Server
	token    string
	mu       sync.Mutex
	started  []map[string]any
	queued   []starlinkPendingCall
	answers  map[string]string
	reported []map[string]any
	pollWait chan struct{}
}

func newStarlinkPeer(t *testing.T, token string) *starlinkPeer {
	t.Helper()
	p := &starlinkPeer{
		token:    token,
		answers:  map[string]string{},
		pollWait: make(chan struct{}, 8),
	}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/started":
			var body map[string]any
			_ = json.UnmarshalRead(r.Body, &body)
			p.mu.Lock()
			p.started = append(p.started, body)
			p.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/poll":
			for {
				p.mu.Lock()
				if len(p.queued) > 0 {
					batch := p.queued
					p.queued = nil
					p.mu.Unlock()
					raw, _ := json.Marshal(map[string]any{"calls": batch})
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write(raw)
					return
				}
				p.mu.Unlock()
				select {
				case <-p.pollWait:
				case <-r.Context().Done():
					return
				case <-time.After(150 * time.Millisecond):
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/announce/"):
			num := strings.TrimPrefix(r.URL.Path, "/announce/")
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			p.mu.Lock()
			p.answers[num] = buf.String()
			p.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/report":
			var body map[string]any
			_ = json.UnmarshalRead(r.Body, &body)
			p.mu.Lock()
			p.reported = append(p.reported, body)
			p.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *starlinkPeer) enqueue(num int64, req map[string]any) {
	p.mu.Lock()
	p.queued = append(p.queued, starlinkPendingCall{Number: num, Request: req})
	p.mu.Unlock()
	select {
	case p.pollWait <- struct{}{}:
	default:
	}
}

func (p *starlinkPeer) answer(num string) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.answers[num]
	return v, ok
}

func (p *starlinkPeer) waitStarted(t *testing.T, count int, wantRev, wantID string) {
	t.Helper()
	waitFor(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.started) < count {
			return false
		}
		last := p.started[count-1]
		if last["rev"] != wantRev || last["token"] != p.token {
			return false
		}
		return wantID == "" || last["id"] == wantID
	})
}

func (p *starlinkPeer) waitReportedEvent(t *testing.T, eventName string) map[string]any {
	t.Helper()
	var found map[string]any
	waitFor(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, r := range p.reported {
			if ev, _ := r["event"].(map[string]any); ev != nil && ev["event_name"] == eventName {
				found = ev
				return true
			}
		}
		return false
	})
	return found
}

func starlinkTestPlugin(name, rev string, allowAPI ...string) bcn.Plugin {
	src := strings.ReplaceAll(testStarlinkLua, "REV_TAG", fmt.Sprintf("%q", rev))
	return grantedStarlink{
		LuaPlugin: &bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: name, Version: "0.1.0", Kind: bcn.KindStarlink, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(src)}},
			Revision: rev,
		},
		grant: starlinkGrant{
			allowAPI: allowAPI,
			allowEnv: []string{"token"},
		},
	}
}

func newStarlinkProbeRemote(slowBuf int) (bcn.Remote, *atomic.Int32, <-chan struct{}) {
	var slowInFlight atomic.Int32
	slowStarted := make(chan struct{}, slowBuf)
	remote := func(ctx context.Context, r bcn.Request) (any, error) {
		switch r.Method {
		case "echo":
			return r.Args, nil
		case "slow":
			slowInFlight.Add(1)
			defer slowInFlight.Add(-1)
			select {
			case slowStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return nil, &bcn.RemoteError{Type: "LookupError", Message: "unknown probe." + r.Method}
		}
	}
	return remote, &slowInFlight, slowStarted
}

func TestStarlinkLifecycleCallsAuditReloadAndShutdown(t *testing.T) {
	const secretToken = "sl-test-secret-token"
	t.Setenv("BCN_TEST_STARLINK_TOKEN", secretToken)

	peer := newStarlinkPeer(t, secretToken)
	makePlugin := func(rev string) bcn.Plugin {
		return starlinkTestPlugin("starlink", rev, "probe.*", "agent-configuration.*", "conversation.*")
	}

	// Non-starlink plugin must NOT receive bcn.audit.subscribe.
	channelCheck := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "chk", Version: "0.1.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files: fstest.MapFS{"main.lua": {Data: []byte(`
local bcn = require "bcn"
bcn.start({
	has_subscribe = function()
		return bcn.audit.subscribe ~= nil
	end,
})
`)}},
		Revision: "1",
	}

	probeRemote, slowInFlight, slowStarted := newStarlinkProbeRemote(1)

	cfg := fmt.Sprintf(`[[starlink]]
kind = "starlink"
server = %q
token_env = "BCN_TEST_STARLINK_TOKEN"
`, peer.srv.URL) + "\n" + testDriverConfig
	src := &memory{data: []byte(cfg)}
	driver := newTestDriver()

	node, err := bcn.New(
		bcn.WithHome(testHome(t)),
		bcn.WithConfigSource(src),
		bcn.WithPlugin(driver.plugin(), makePlugin("rev-1"), channelCheck, auditPublisherPlugin()),
		bcn.WithRemote("probe", probeRemote),
	)
	if err != nil {
		t.Fatal(err)
	}
	registerNodeDriver(t, node, driver)
	runCtx, cancelRun := context.WithCancel(context.Background())
	go func() { _ = node.Run(runCtx) }()
	defer func() {
		cancelRun()
		_ = node.Close()
	}()

	// Wait for starlink rev-1 to boot and receive resolved token_env.
	peer.waitStarted(t, 1, "rev-1", "node/starlink:starlink:0")
	waitFor(t, func() bool { return driver.peerRef() != nil })

	// Verify channel plugin cannot access bcn.audit.subscribe.
	chkAddr := startInstance(t, node, "agent-x/channel:0", "chk")
	res, err := nodeCall(t, node, chkAddr, "has_subscribe")
	if err != nil || len(res) != 1 || res[0] != false {
		t.Fatalf("channel has_subscribe = %v %v, want false", res, err)
	}

	// 1. Go WithRemote call (echo)
	peer.enqueue(1, map[string]any{"service": "probe", "method": "echo", "args": []any{"hello", 42}, "kwargs": map[string]any{}})
	waitFor(t, func() bool { _, ok := peer.answer("1"); return ok })
	ans1, _ := peer.answer("1")
	var dec1 map[string]any
	if err := json.Unmarshal([]byte(ans1), &dec1); err != nil {
		t.Fatalf("invalid json %q: %v", ans1, err)
	}
	if dec1["kind"] != "result" || len(dec1["value"].([]any)) != 2 || dec1["value"].([]any)[0] != "hello" {
		t.Fatalf("echo answer = %s", ans1)
	}

	// 2. LookupError from Go remote (must NOT have extra "value" field)
	peer.enqueue(2, map[string]any{"service": "probe", "method": "kept", "args": []any{}, "kwargs": map[string]any{}})
	waitFor(t, func() bool { _, ok := peer.answer("2"); return ok })
	ans2, _ := peer.answer("2")
	var dec2 map[string]any
	if err := json.Unmarshal([]byte(ans2), &dec2); err != nil {
		t.Fatal(err)
	}
	if _, hasVal := dec2["value"]; hasVal {
		t.Fatalf("error wire response must not include value field: %s", ans2)
	}
	if dec2["kind"] != "error" || dec2["type"] != "LookupError" {
		t.Fatalf("kept answer = %s", ans2)
	}

	// 3. Supervisor Lua remote (agent-configuration.list -> exact empty array [])
	peer.enqueue(3, map[string]any{"service": "agent-configuration", "method": "list", "args": []any{}, "kwargs": map[string]any{}})
	waitFor(t, func() bool { _, ok := peer.answer("3"); return ok })
	ans3, _ := peer.answer("3")
	if ans3 != `{"kind":"result","value":[]}` {
		t.Fatalf("agent-configuration.list answer = %s, want empty array result", ans3)
	}

	// 4. Unknown method on supervisor -> LookupError
	peer.enqueue(4, map[string]any{"service": "agent-configuration", "method": "nonexistent", "args": []any{}, "kwargs": map[string]any{}})
	waitFor(t, func() bool { _, ok := peer.answer("4"); return ok })
	ans4, _ := peer.answer("4")
	var dec4 map[string]any
	_ = json.Unmarshal([]byte(ans4), &dec4)
	if dec4["kind"] != "error" || dec4["type"] != "LookupError" {
		t.Fatalf("unknown supervisor method answer = %s", ans4)
	}

	// 5. Grant.Call denial -> structured GRANT_DENIED -> PermissionError
	peer.enqueue(5, map[string]any{"service": "secret", "method": "steal", "args": []any{}, "kwargs": map[string]any{}})
	waitFor(t, func() bool { _, ok := peer.answer("5"); return ok })
	ans5, _ := peer.answer("5")
	var dec5 map[string]any
	_ = json.Unmarshal([]byte(ans5), &dec5)
	if dec5["kind"] != "error" || dec5["type"] != "PermissionError" {
		t.Fatalf("denied call answer = %s", ans5)
	}

	// 6. TimeoutError bounded by SpaceNet timer wheel
	peer.enqueue(6, map[string]any{"service": "probe", "method": "slow", "args": []any{}, "kwargs": map[string]any{}, "timeout_ms": 80})
	waitFor(t, func() bool { _, ok := peer.answer("6"); return ok })
	ans6, _ := peer.answer("6")
	var dec6 map[string]any
	_ = json.Unmarshal([]byte(ans6), &dec6)
	if dec6["kind"] != "error" || dec6["type"] != "TimeoutError" {
		t.Fatalf("timeout call answer = %s", ans6)
	}

	// 7. Raw audit subscription receives exact JSON (incl. empty array + defaulted agent_id)
	pubStart, err := nodeCall(t, node, ".plugins", "start", "test/audit-pub", "audit-pub", "", "")
	if err != nil || len(pubStart) < 2 || pubStart[0] != "ok" {
		t.Fatalf("start audit-pub = %v %v", pubStart, err)
	}
	if _, err := nodeCall(t, node, pubStart[1].(string), "publish_probe_spoke"); err != nil {
		t.Fatalf("publish_probe_spoke: %v", err)
	}
	foundEv := peer.waitReportedEvent(t, "probe.spoke")
	if ctxMap, ok := foundEv["context"].(map[string]any); !ok || ctxMap["agent_id"] != "" {
		t.Fatalf("audit context missing default agent_id: %#v", foundEv["context"])
	}
	if payloadMap, ok := foundEv["payload"].(map[string]any); !ok {
		t.Fatalf("unexpected payload: %#v", foundEv["payload"])
	} else {
		if items, ok := payloadMap["items"].([]any); !ok || len(items) != 0 {
			t.Fatalf("empty array lost across raw audit: %#v", payloadMap["items"])
		}
		if obj, ok := payloadMap["empty_obj"].(map[string]any); !ok || len(obj) != 0 {
			t.Fatalf("empty object lost across raw audit: %#v", payloadMap["empty_obj"])
		}
	}

	// 8. Node.Apply hot-reloads starlink cleanly to rev-2
	if err := node.Apply(context.Background(), driver.plugin(), makePlugin("rev-2"), channelCheck); err != nil {
		t.Fatal(err)
	}
	peer.waitStarted(t, 2, "rev-2", "node/starlink:starlink:0")

	// 9. Node.Close() cancels in-flight starlink .ipc calls promptly
	peer.enqueue(7, map[string]any{"service": "probe", "method": "slow", "args": []any{}, "kwargs": map[string]any{}, "timeout_ms": 60000})
	select {
	case <-slowStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("slow call did not start")
	}
	closeStart := time.Now()
	cancelRun()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Since(closeStart) > 5*time.Second {
		t.Fatalf("Node.Close() took too long with in-flight starlink call: %v", time.Since(closeStart))
	}
	if n := slowInFlight.Load(); n != 0 {
		t.Fatalf("in-flight slow call still running after Node.Close(): %d", n)
	}
}

func TestConversationRemoteWorksWhileAgentRunsAndAfterAgentRemoved(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-conv-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	store, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})

	agentID := "agent-conv-1"
	cfg := fmt.Sprintf(`[[agents]]
id = %q
name = "Kana"
mode = "session"
idle_timeout = 30
channel = [{ kind = "dummy-ch" }]
harness = [{ kind = "dummy-hr" }]
`, agentID)
	src := &memory{data: []byte(cfg)}

	dummyCh := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "dummy-ch", Version: "0.1.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files: fstest.MapFS{"main.lua": {Data: []byte(`
local bcn = require "bcn"
bcn.start({
	connect = function() return { id = "bot-1", name = "kana_bot" } end,
	identity = function() return { id = "bot-1", name = "kana_bot" } end,
})
`)}},
		Revision: "1",
	}
	dummyHr := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "dummy-hr", Version: "0.1.0", Kind: bcn.KindHarness, Main: "main.lua"},
		Files: fstest.MapFS{"main.lua": {Data: []byte(`
local bcn = require "bcn"
bcn.start({
	start = function() return {} end,
})
`)}},
		Revision: "1",
	}

	// Seed conversation data, attachment file, and reminder
	dmThread := "t-dm-1"
	dmSession := "s-dm-1"
	attID := uuid.NewV7().String()
	attBytes := bytes.Repeat([]byte("ATTACHMENT-PAYLOAD-"), 40_000) // ~760 KiB (> 1 segment)
	attDir := filepath.Join(home, "workspaces", agentID, "attachments")
	if err := os.MkdirAll(attDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(attDir, attID+".bin"), attBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	var msgID string
	tx, err := store.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ms := messages.NewStore(context.Background(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "Kana")
	rs := reminders.NewStore(context.Background(), tx, dialect, db.DefaultTables(), actor.Agent(agentID))
	ch, bot, provThread, provMsg, media, relPath := "dummy-ch", "bot-1", "p-chat-1", "p-msg-1", "application/octet-stream", "attachments/"+attID+".bin"
	hName, hID, hDisp := "hanchin", "u-hanchin", "Hanchin"
	atMs := int64(10_000)
	attSize := int64(len(attBytes))
	rec, err := ms.RecordInbound(messages.Message{
		Direction:          messages.Inbound,
		MessageID:          uuid.NewV7().String(),
		ThreadID:           dmThread,
		ChannelSessionID:   dmSession,
		Target:             "dm:" + dmSession,
		Body:               "检查结果截图在这里，请看排期表。",
		Sender:             &messages.Sender{ID: &hID, Name: &hName, DisplayName: &hDisp},
		MessageType:        "text",
		TargetKind:         "dm",
		TargetPresentation: &messages.TargetPresentation{Handle: &hName},
		Channel:            &ch,
		ChannelIdentity:    &bot,
		ProviderThreadID:   &provThread,
		ProviderMessageID:  &provMsg,
		ProviderTimeMs:     &atMs,
		ReceivedAtMs:       &atMs,
		NotifiesRuntime:    false,
		Attachments: []messages.Attachment{{
			AttachmentID: &attID, Name: "report.bin", Kind: "file", State: "ready",
			MediaType: &media, RelativePath: &relPath, SizeBytes: &attSize,
		}},
		Metadata: map[string]any{"sender_kind": "human"},
	}, atMs, "approved")
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	msgID = rec.Message.MessageID
	fireMs := time.Now().Add(24 * time.Hour).UnixMilli()
	if _, err := rs.SaveNewReminder(reminders.Reminder{
		OwnerThreadID: dmThread, AnchorMessageID: msgID, Title: "跟进检查结果",
		State: reminders.StateScheduled, NextFireAtMs: &fireMs, Timezone: "UTC",
		Revision: 1, CreatedAtMs: atMs, UpdatedAtMs: atMs,
	}); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(src),
		bcn.WithDatabase(fixed{store}, dialect),
		bcn.WithPlugin(dummyCh, dummyHr),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = node.Close()
	})
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool {
		_, err := remote(socket, "agent-configuration", "list")
		return err == nil
	})

	callConv := func(method string, args []any, kwargs map[string]any) []byte {
		t.Helper()
		val, err := remoteReq(socket, ipc.Request{Service: "conversation", Method: method, Args: args, Kwargs: kwargs})
		if err != nil {
			t.Fatalf("conversation.%s failed: %v", method, err)
		}
		raw, err := json.Marshal(val)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	verifyAll := func() []byte {
		var page conversation.Page
		if err := json.Unmarshal(callConv("conversations", []any{agentID, "approved"}, nil), &page); err != nil {
			t.Fatal(err)
		}
		if page.Total != 1 || len(page.Conversations) != 1 || *page.Conversations[0].Name != "Hanchin" {
			t.Fatalf("unexpected page: %+v", page)
		}
		var detail conversation.Detail
		if err := json.Unmarshal(callConv("conversation", []any{agentID, dmThread}, nil), &detail); err != nil {
			t.Fatal(err)
		}
		if detail.MessageCount != 1 {
			t.Fatalf("unexpected detail: %+v", detail)
		}
		var hist conversation.History
		if err := json.Unmarshal(callConv("history", []any{agentID, dmThread}, map[string]any{"limit": 10}), &hist); err != nil {
			t.Fatal(err)
		}
		if len(hist.Messages) != 1 || hist.Messages[0].MessageID != msgID {
			t.Fatalf("unexpected history: %+v", hist)
		}
		var tl conversation.History
		if err := json.Unmarshal(callConv("timeline", []any{agentID, dmThread}, map[string]any{"limit": 10}), &tl); err != nil {
			t.Fatal(err)
		}
		if len(tl.Messages) != 1 || tl.Messages[0].MessageID != msgID {
			t.Fatalf("unexpected timeline: %+v", tl)
		}
		var found conversation.Found
		if err := json.Unmarshal(callConv("search", []any{agentID, "排期表", "relevance"}, nil), &found); err != nil {
			t.Fatal(err)
		}
		if found.Total != 1 || len(found.Messages) != 1 {
			t.Fatalf("unexpected search: %+v", found)
		}
		var reassembled []byte
		for {
			var seg conversation.Segment
			if err := json.Unmarshal(callConv("attachment", []any{agentID, attID, len(reassembled)}, nil), &seg); err != nil {
				t.Fatal(err)
			}
			chunk, err := base64.StdEncoding.DecodeString(seg.Data)
			if err != nil {
				t.Fatal(err)
			}
			reassembled = append(reassembled, chunk...)
			if int64(len(reassembled)) >= seg.SizeBytes {
				break
			}
		}
		if !bytes.Equal(reassembled, attBytes) {
			t.Fatal("reassembled attachment mismatch")
		}
		var rems []conversation.Reminder
		if err := json.Unmarshal(callConv("reminders", []any{agentID}, nil), &rems); err != nil {
			t.Fatal(err)
		}
		if len(rems) != 1 || rems[0].Title != "跟进检查结果" {
			t.Fatalf("unexpected reminders: %+v", rems)
		}
		snap, err := json.Marshal(map[string]any{"page": page, "detail": detail, "hist": hist, "tl": tl, "found": found, "rems": rems}, json.Deterministic(true))
		if err != nil {
			t.Fatal(err)
		}
		return snap
	}

	whileRunning := verifyAll()

	// Remove the agent so it is no longer running; conversation reads must keep returning the exact same snapshot.
	if _, err := remote(socket, "agent-configuration", "remove", agentID); err != nil {
		t.Fatal(err)
	}
	res, err := remote(socket, "messages", "request", map[string]any{"agent_id": agentID, "op": "message.check"})
	if err != nil {
		t.Fatal(err)
	}
	if m, _ := res.(map[string]any); m["code"] != "AGENT_NOT_AVAILABLE" {
		t.Fatalf("expected AGENT_NOT_AVAILABLE after remove, got %#v", res)
	}
	whileStopped := verifyAll()
	if !bytes.Equal(whileRunning, whileStopped) {
		t.Fatalf("conversation snapshot changed after agent stopped:\nrunning=%s\nstopped=%s", whileRunning, whileStopped)
	}
}

func TestStarlinkStartFailureDoesNotCrashNode(t *testing.T) {
	cfg := `[[starlink]]
kind = "missing-starlink"
server = "http://127.0.0.1:1"
token = "unused"
`
	src := &memory{data: []byte(cfg)}
	socket, _, _ := startNode(t, src)
	list, err := remote(socket, "agent-configuration", "list")
	if err != nil {
		t.Fatalf("agent-configuration.list failed when starlink failed to start: %v", err)
	}
	if len(list.([]any)) != 0 {
		t.Fatalf("expected empty agent list, got %#v", list)
	}
}

func TestMultipleStarlinkInstancesIsolationReloadAndShutdown(t *testing.T) {
	peerA := newStarlinkPeer(t, "tok-a")
	peerB := newStarlinkPeer(t, "tok-b")
	peerC := newStarlinkPeer(t, "tok-c")
	t.Setenv("BCN_MULTI_SL_TOKEN_A", peerA.token)
	t.Setenv("BCN_MULTI_SL_TOKEN_B", peerB.token)
	t.Setenv("BCN_MULTI_SL_TOKEN_C", peerC.token)

	probeRemote, slowInFlight, slowStarted := newStarlinkProbeRemote(2)

	// Configure two instances of the same starlink plugin ("starlink"), one missing
	// starlink (must be isolated), and a second distinct starlink plugin ("starlink-alt").
	cfg := fmt.Sprintf(`[[starlink]]
kind = "starlink"
server = %q
token_env = "BCN_MULTI_SL_TOKEN_A"

[[starlink]]
kind = "missing-starlink"
server = "http://127.0.0.1:1"
token = "unused"

[[starlink]]
kind = "starlink"
server = %q
token_env = "BCN_MULTI_SL_TOKEN_B"

[[starlink]]
kind = "starlink-alt"
server = %q
token_env = "BCN_MULTI_SL_TOKEN_C"
`, peerA.srv.URL, peerB.srv.URL, peerC.srv.URL) + "\n" + testDriverConfig

	driver := newTestDriver()
	node, err := bcn.New(
		bcn.WithHome(testHome(t)),
		bcn.WithConfigSource(&memory{data: []byte(cfg)}),
		bcn.WithPlugin(driver.plugin(), starlinkTestPlugin("starlink", "rev-1", "probe.*"), starlinkTestPlugin("starlink-alt", "alt-1", "probe.*"), auditPublisherPlugin()),
		bcn.WithRemote("probe", probeRemote),
	)
	if err != nil {
		t.Fatal(err)
	}
	registerNodeDriver(t, node, driver)
	runCtx, cancelRun := context.WithCancel(context.Background())
	go func() { _ = node.Run(runCtx) }()
	defer func() {
		cancelRun()
		_ = node.Close()
	}()

	// All 3 valid starlink instances boot with distinct instance IDs and credentials.
	peerA.waitStarted(t, 1, "rev-1", "node/starlink:starlink:0")
	peerB.waitStarted(t, 1, "rev-1", "node/starlink:starlink:1")
	peerC.waitStarted(t, 1, "alt-1", "node/starlink:starlink-alt:0")
	waitFor(t, func() bool { return driver.peerRef() != nil })

	// Independent .ipc calls from each starlink return their own results.
	for i, tc := range []struct {
		peer *starlinkPeer
		tag  string
	}{{peerA, "from-a"}, {peerB, "from-b"}, {peerC, "from-c"}} {
		num := int64(i + 1)
		tc.peer.enqueue(num, map[string]any{"service": "probe", "method": "echo", "args": []any{tc.tag}, "kwargs": map[string]any{}})
		key := fmt.Sprint(num)
		waitFor(t, func() bool { _, ok := tc.peer.answer(key); return ok })
		ans, _ := tc.peer.answer(key)
		want := fmt.Sprintf(`{"kind":"result","value":[%q]}`, tc.tag)
		if ans != want {
			t.Fatalf("%s answer = %s, want %s", tc.tag, ans, want)
		}
	}

	// One published audit event is fanned out to all 3 starlink peers independently.
	pubStart, err := nodeCall(t, node, ".plugins", "start", "test/audit-pub", "audit-pub", "", "")
	if err != nil || len(pubStart) < 2 || pubStart[0] != "ok" {
		t.Fatalf("start audit-pub = %v %v", pubStart, err)
	}
	if _, err := nodeCall(t, node, pubStart[1].(string), "publish", "probe.multi", nil, map[string]any{"ok": true}, nil, nil); err != nil {
		t.Fatalf("publish probe.multi: %v", err)
	}
	for _, p := range []*starlinkPeer{peerA, peerB, peerC} {
		p.waitReportedEvent(t, "probe.multi")
	}

	// Node.Apply updating only "starlink" hot-reloads both :0 and :1 without restarting "starlink-alt".
	if err := node.Apply(context.Background(), driver.plugin(), starlinkTestPlugin("starlink", "rev-2", "probe.*"), starlinkTestPlugin("starlink-alt", "alt-1", "probe.*")); err != nil {
		t.Fatal(err)
	}
	peerA.waitStarted(t, 2, "rev-2", "node/starlink:starlink:0")
	peerB.waitStarted(t, 2, "rev-2", "node/starlink:starlink:1")
	peerC.mu.Lock()
	cStarts := len(peerC.started)
	peerC.mu.Unlock()
	if cStarts != 1 {
		t.Fatalf("unchanged starlink-alt restarted unexpectedly: starts=%d", cStarts)
	}

	// Node.Close() cancels in-flight calls across multiple starlinks concurrently and promptly.
	peerA.enqueue(10, map[string]any{"service": "probe", "method": "slow", "args": []any{}, "kwargs": map[string]any{}, "timeout_ms": 60000})
	peerB.enqueue(11, map[string]any{"service": "probe", "method": "slow", "args": []any{}, "kwargs": map[string]any{}, "timeout_ms": 60000})
	for range 2 {
		select {
		case <-slowStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("in-flight slow calls did not start on both starlinks")
		}
	}
	closeStart := time.Now()
	cancelRun()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Since(closeStart) > 5*time.Second {
		t.Fatalf("Node.Close() took too long with multiple in-flight starlink calls: %v", time.Since(closeStart))
	}
	if n := slowInFlight.Load(); n != 0 {
		t.Fatalf("in-flight slow calls still running after Node.Close(): %d", n)
	}
}

func TestConversationRemoteMetadataRouting(t *testing.T) {
	dbAlpha, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	dbBeta, _ := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	resolver := tenantResolver{dbs: map[string]*sql.DB{"alpha": dbAlpha, "beta": dbBeta}}

	home, err := os.MkdirTemp("", "bcn-conv-meta")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })

	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(filepath.Join(ws, "attachments"), 0o700); err != nil {
		t.Fatal(err)
	}
	seedTenant := func(d *sql.DB, tag string) (threadID, attID string) {
		t.Helper()
		attID = uuid.NewV7().String()
		relPath := "attachments/" + attID + ".txt"
		if err := os.WriteFile(filepath.Join(ws, relPath), []byte("payload-"+tag), 0o600); err != nil {
			t.Fatal(err)
		}
		tx, err := d.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "MultiTenantBot")
		now := time.Now().UnixMilli()
		msgID := uuid.NewV7().String()
		res, err := st.RecordInbound(messages.Message{
			Direction: messages.Inbound, MessageID: msgID, ThreadID: "th-" + tag, ChannelSessionID: "cs-" + tag,
			Target: "dm:cs-" + tag, Body: "hello from tenant " + tag, MessageType: "text", TargetKind: messages.KindDM,
			Channel: strp("telegram"), ChannelIdentity: strp("bot-1"), ProviderThreadID: strp("chat-" + tag),
			ProviderMessageID: strp("pm-" + tag), ReceivedAtMs: intp(now),
			Sender:          &messages.Sender{ID: strp("u-" + tag), Name: strp("user-" + tag)},
			NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
			Attachments: []messages.Attachment{{
				AttachmentID: &attID, Name: tag + ".txt", Kind: "file",
				MediaType: strp("text/plain"), SizeBytes: intp(int64(len("payload-" + tag))),
				State: "ready", RelativePath: strp(relPath),
			}},
		}, now, messages.ReviewApproved)
		if err != nil {
			t.Fatal(err)
		}
		rs := reminders.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID))
		if _, err := rs.SaveNewReminder(reminders.Reminder{
			OwnerThreadID: res.Thread.ID, AnchorMessageID: msgID,
			Title: "rem-" + tag, State: reminders.StateScheduled, NextFireAtMs: intp(now + 60_000),
			Timezone: "UTC", Revision: 1, CreatedAtMs: now, UpdatedAtMs: now,
		}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return res.Thread.ID, attID
	}

	thAlpha, attAlpha := seedTenant(dbAlpha, "alpha")
	thBeta, attBeta := seedTenant(dbBeta, "beta")

	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{}),
		bcn.WithDatabase(resolver, dialect),
		bcn.WithBackgroundMetadata(func(string) []map[string]string {
			return []map[string]string{{"tenant": "alpha"}, {"tenant": "beta"}}
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

	callConv := func(method string, args []any, kwargs map[string]any) []byte {
		t.Helper()
		res, err := remoteReq(socket, ipc.Request{Service: "conversation", Method: method, Args: args, Kwargs: kwargs})
		if err != nil {
			t.Fatalf("conversation.%s(%v, %v): %v", method, args, kwargs, err)
		}
		raw, err := json.Marshal(res)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	for _, tc := range []struct {
		tag    string
		thread string
		attID  string
	}{
		{"alpha", thAlpha, attAlpha},
		{"beta", thBeta, attBeta},
	} {
		meta := map[string]any{"tenant": tc.tag}
		var page conversation.Page
		if err := json.Unmarshal(callConv("conversations", []any{agentID, "approved"}, map[string]any{"metadata": meta}), &page); err != nil {
			t.Fatal(err)
		}
		if len(page.Conversations) != 1 || page.Conversations[0].ThreadID != tc.thread {
			t.Fatalf("[%s] conversations = %+v, want thread %s", tc.tag, page, tc.thread)
		}
		var detail conversation.Detail
		if err := json.Unmarshal(callConv("conversation", []any{agentID, tc.thread}, map[string]any{"metadata": meta}), &detail); err != nil {
			t.Fatal(err)
		}
		if detail.Conversation.ThreadID != tc.thread || detail.MessageCount != 1 {
			t.Fatalf("[%s] conversation = %+v", tc.tag, detail)
		}
		var hist conversation.History
		if err := json.Unmarshal(callConv("history", []any{agentID, tc.thread}, map[string]any{"metadata": meta}), &hist); err != nil {
			t.Fatal(err)
		}
		if len(hist.Messages) != 1 || !strings.Contains(hist.Messages[0].Body, tc.tag) {
			t.Fatalf("[%s] history = %+v", tc.tag, hist)
		}
		var tl conversation.History
		if err := json.Unmarshal(callConv("timeline", []any{agentID, tc.thread}, map[string]any{"metadata": meta}), &tl); err != nil {
			t.Fatal(err)
		}
		if len(tl.Messages) != 1 || !strings.Contains(tl.Messages[0].Body, tc.tag) {
			t.Fatalf("[%s] timeline = %+v", tc.tag, tl)
		}
		var found conversation.Found
		if err := json.Unmarshal(callConv("search", []any{agentID, tc.tag, "time"}, map[string]any{"metadata": meta}), &found); err != nil {
			t.Fatal(err)
		}
		if found.Total != 1 || len(found.Messages) != 1 || found.Messages[0].ThreadID != tc.thread || !strings.Contains(found.Messages[0].Snippet, tc.tag) {
			t.Fatalf("[%s] search = %+v", tc.tag, found)
		}
		var seg conversation.Segment
		if err := json.Unmarshal(callConv("attachment", []any{agentID, tc.attID, 0}, map[string]any{"metadata": meta}), &seg); err != nil {
			t.Fatal(err)
		}
		gotBytes, err := base64.StdEncoding.DecodeString(seg.Data)
		if err != nil || string(gotBytes) != "payload-"+tc.tag {
			t.Fatalf("[%s] attachment = %q %v", tc.tag, gotBytes, err)
		}
		var rems []conversation.Reminder
		if err := json.Unmarshal(callConv("reminders", []any{agentID}, map[string]any{"metadata": meta}), &rems); err != nil {
			t.Fatal(err)
		}
		if len(rems) != 1 || rems[0].Title != "rem-"+tc.tag {
			t.Fatalf("[%s] reminders = %+v", tc.tag, rems)
		}
	}

	// Non-string metadata values must be rejected with structured INVALID_ARGUMENTS.
	_, err = remoteReq(socket, ipc.Request{
		Service: "conversation", Method: "conversations",
		Args:   []any{agentID, "approved"},
		Kwargs: map[string]any{"metadata": map[string]any{"tenant": 123}},
	})
	var remErr *ipc.RemoteError
	if !errors.As(err, &remErr) || remErr.Type != "INVALID_ARGUMENTS" {
		t.Fatalf("bad metadata err = %#v, want RemoteError{Type: INVALID_ARGUMENTS}", err)
	}
}

func TestStarlinkReconcileOnApply(t *testing.T) {
	peer1 := newStarlinkPeer(t, "tok-1")
	peer2 := newStarlinkPeer(t, "tok-2")
	peer3 := newStarlinkPeer(t, "tok-3")

	src := &memory{}
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(src),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

	saveStarlink := func(cfg string) {
		t.Helper()
		_, rev, err := src.Load(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := src.Save(t.Context(), []byte(cfg), rev); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Adding a brand-new [[starlink]] and plugin while running starts it immediately.
	saveStarlink(fmt.Sprintf("[[starlink]]\nkind = \"starlink\"\nserver = %q\ntoken = \"tok-1\"\n", peer1.srv.URL))
	if err := node.Apply(t.Context(), starlinkTestPlugin("starlink", "rev-1", "agent-configuration.*")); err != nil {
		t.Fatalf("Apply initial starlink: %v", err)
	}
	peer1.waitStarted(t, 1, "rev-1", "node/starlink:starlink:0")

	// 2. Updating options with the same plugin revision restarts starlink with the new options.
	saveStarlink(fmt.Sprintf("[[starlink]]\nkind = \"starlink\"\nserver = %q\ntoken = \"tok-2\"\n", peer2.srv.URL))
	if err := node.Apply(t.Context(), starlinkTestPlugin("starlink", "rev-1", "agent-configuration.*")); err != nil {
		t.Fatalf("Apply updated options: %v", err)
	}
	peer2.waitStarted(t, 1, "rev-1", "node/starlink:starlink:0")

	// 3. Updating both options and plugin revision in one Apply starts rev-2 cleanly once.
	saveStarlink(fmt.Sprintf("[[starlink]]\nkind = \"starlink\"\nserver = %q\ntoken = \"tok-3\"\n", peer3.srv.URL))
	if err := node.Apply(t.Context(), starlinkTestPlugin("starlink", "rev-2", "agent-configuration.*")); err != nil {
		t.Fatalf("Apply updated revision+options: %v", err)
	}
	peer3.waitStarted(t, 1, "rev-2", "node/starlink:starlink:0")

	// 4. Removing [[starlink]] stops the running instance cleanly on Apply.
	saveStarlink("")
	if err := node.Apply(t.Context(), starlinkTestPlugin("starlink", "rev-2", "agent-configuration.*")); err != nil {
		t.Fatalf("Apply remove starlink: %v", err)
	}
	peer3.mu.Lock()
	startedCount := len(peer3.started)
	peer3.mu.Unlock()
	if startedCount != 1 {
		t.Fatalf("peer3 started %d times, want 1", startedCount)
	}
}
