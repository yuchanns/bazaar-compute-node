package bcn_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
)

type accessCheckedPluginSource struct {
	bcn.PluginSource
	check func(req bcn.AccessRequest) error
}

func (s *accessCheckedPluginSource) CheckAccess(req bcn.AccessRequest) error {
	if s.check == nil {
		return nil
	}
	return s.check(req)
}

var _ bcn.PluginAccessChecker = (*accessCheckedPluginSource)(nil)

type multiTenantSQLiteSource struct {
	mu      sync.Mutex
	dbs     map[string]*bcn.DB
	closes  atomic.Int32
	scopes  map[bcn.DBScope]int
	dir     string
}

func newMultiTenantSQLiteSource(t *testing.T, tenants ...string) *multiTenantSQLiteSource {
	t.Helper()
	dir := t.TempDir()
	src := &multiTenantSQLiteSource{
		dbs:    make(map[string]*bcn.DB, len(tenants)),
		scopes: make(map[bcn.DBScope]int),
		dir:    dir,
	}
	for _, tenant := range tenants {
		stDB, err := sqlitetest.Open(t.Context(), filepath.Join(dir, tenant+".sqlite3"))
		if err != nil {
			t.Fatalf("open tenant %s db: %v", tenant, err)
		}
		t.Cleanup(func() { _ = stDB.Close() })
		// Wrap the already-migrated *sql.DB with sqlitetest.NewDialect() (caller-owned Dialect).
		pubDB := bcn.NewDB(stDB.SQL, sqlitetest.NewDialect())
		src.dbs[tenant] = pubDB
	}
	return src
}

func (s *multiTenantSQLiteSource) DB(ctx context.Context) (*bcn.DB, error) {
	meta := bcn.RouteMetaFromContext(ctx)
	tenant := meta["tenant"]
	if tenant == "" {
		return nil, bcn.ErrRouteRequired
	}
	s.mu.Lock()
	s.scopes[bcn.DBScopeFromContext(ctx)]++
	db := s.dbs[tenant]
	s.mu.Unlock()
	if db == nil {
		return nil, fmt.Errorf("unknown tenant %q", tenant)
	}
	return db, nil
}

func (s *multiTenantSQLiteSource) Close() error {
	s.closes.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	var firstErr error
	for _, db := range s.dbs {
		if err := db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestSDKMultiTenantEmbeddedChannelAndZeroExecHarness(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	dbSrc := newMultiTenantSQLiteSource(t, "alpha", "beta")

	// In-process message bus for the embedded Lua channel.
	inboundCh := make(chan map[string]any, 8)
	type outboundRecord struct {
		target string
		body   string
		tenant string
	}
	var outMu sync.Mutex
	var outbound []outboundRecord

	// Store per-session env captured by the zero-exec embedded Lua harness.
	var sessMu sync.Mutex
	sessionEnv := make(map[string]map[string]string)

	pluginSrc, err := bcn.MemoryPluginSource(
		bcn.PluginSpec{
			ID:           "app-channel",
			Name:         "In-Process App Channel",
			Kind:         bcn.KindChannel,
			Version:      "0.4.0",
			Capabilities: []string{"turn_events"},
			Collections:  map[string]map[string]string{"sent_log": {"body": "string"}},
			Files: map[string][]byte{
				"index.lua": []byte(`
local task = require("bazaar.task")
local kv = require("bazaar.kv")
local collections = require("bazaar.collections")
local bus = require("app.bus")
local M = {}

function M.connect(_ctx, _opts, emit)
	emit({ type = "connected", identity = { id = "app-bot", name = "AppBot" } })
	task.fork(function()
		while true do
			local ok, ev = pcall(bus.recv)
			if not ok or not ev then
				return
			end
			emit(ev)
		end
	end)
	return {}
end

function M.onTurnEvent(ev)
	if ev and ev.type == "turn_started" then
		kv.set("last_typing", ev.target)
	end
	return {}
end

function M.send(req)
	-- Exercise routed KV, collections, and contextual host module calls inside task.parallel
	-- so child coroutines are proven to inherit tenant RouteMeta across yields.
	local id
	for _, resp in task.parallel({
		{ function()
			kv.set("last_sent", req.body)
			local echoed = kv.get("last_sent")
			assert(echoed == req.body, "kv roundtrip mismatch: " .. tostring(echoed))
			return "kv"
		end },
		{ function()
			collections.put("sent_log", "latest", { body = req.body })
			local doc = collections.get("sent_log", "latest")
			assert(doc and doc.body == req.body, "collections roundtrip mismatch")
			return "collections"
		end },
		{ function()
			id = bus.deliver(req)
			return "bus"
		end },
	}) do
		if resp.error then
			resp:rethrow()
		end
	end
	assert(id ~= nil, "missing bus delivery id")
	return { status = "sent", ids = { id } }
end

function M.disconnect()
	return {}
end

return M
`),
			},
		},
		bcn.PluginSpec{
			ID:      "app-agent",
			Name:    "Zero-Exec In-Process Agent SDK Harness",
			Kind:    bcn.KindHarness,
			Version: "0.4.0",
			Files: map[string][]byte{
				"index.lua": []byte(`
local task = require("bazaar.task")
local kv = require("bazaar.kv")
local agent = require("app.agent")
local M = {}
local emitters = {}

function M.openSession(_ctx, _opts, req, emit)
	local sid = req.sessionId
	emitters[sid] = emit
	agent.register(sid, req.env or {})
	return { sessionId = sid, providerThreadId = "sdk-thread-" .. sid }
end

function M.startTurn(sid, input)
	local emit = emitters[sid]
	task.fork(function()
		if emit then
			emit({ type = "turn_started", sessionId = sid, turnId = input.turnId })
		end
		local ok, err = pcall(agent.runTurn, sid, input.turnId, input.inputText or "")
		if emit then
			if ok then
				emit({ type = "turn_completed", sessionId = sid, turnId = input.turnId })
			else
				emit({ type = "turn_failed", sessionId = sid, turnId = input.turnId, error = tostring(err) })
			end
		end
	end)
	return { accepted = true }
end

function M.cancelTurn(_sid, _turnId)
	return {}
end

function M.closeSession(sid)
	kv.set("closed_session", sid)
	emitters[sid] = nil
	return {}
end

return M
`),
			},
		},
	)
	if err != nil {
		t.Fatalf("MemoryPluginSource: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	agentID := bcn.NewAgentID()
	cfg := bcn.Config{
		Version: bcn.ConfigVersion,
		Agents: []bcn.AgentConfig{{
			ID:      agentID,
			Name:    "sdk_agent",
			Mode:    bcn.ModeDangerousIndividual,
			Sandbox: bcn.SandboxDangerFullAccess,
			Channels: []bcn.PluginConfig{{
				ID:       "ch-1",
				PluginID: "app-channel",
			}},
			Harnesses: []bcn.PluginConfig{{
				ID:       "harn-1",
				PluginID: "app-agent",
			}},
		}},
	}

	node, err := bcn.New(
		bcn.WithHomeDir(home),
		bcn.WithLogger(logger),
		bcn.WithConfigSource(bcn.StaticConfigSource(cfg)),
		bcn.WithDBSource(dbSrc),
		bcn.WithRouteEnumerator(func(context.Context) ([]map[string]string, error) {
			return []map[string]string{{"tenant": "alpha"}, {"tenant": "beta"}}, nil
		}),
		bcn.WithPluginSource(pluginSrc),
		bcn.WithHostModule("app.bus", bcn.HostModule{
			Sync: map[string]bcn.HostSyncFunc{
				"deliver": func(callCtx context.Context, _ bcn.PluginInfo, args []any) (any, error) {
					req, _ := args[0].(map[string]any)
					meta, _ := req["meta"].(map[string]any)
					tenant, _ := meta["tenant"].(string)
					ctxMeta := bcn.RouteMetaFromContext(callCtx)
					if ctxTenant := ctxMeta["tenant"]; ctxTenant != tenant {
						return nil, fmt.Errorf("app.bus.deliver lost routed context: got tenant=%q want=%q", ctxTenant, tenant)
					}
					outMu.Lock()
					outbound = append(outbound, outboundRecord{
						target: fmt.Sprint(req["target"]),
						body:   fmt.Sprint(req["body"]),
						tenant: tenant,
					})
					id := fmt.Sprintf("out-%d", len(outbound))
					outMu.Unlock()
					return id, nil
				},
			},
			Async: map[string]bcn.HostAsyncFunc{
				"recv": func(callCtx context.Context, _ bcn.PluginInfo, _ []any) (any, error) {
					select {
					case ev := <-inboundCh:
						return ev, nil
					case <-callCtx.Done():
						return nil, callCtx.Err()
					}
				},
			},
		}),
		bcn.WithHostModule("app.agent", bcn.HostModule{
			Sync: map[string]bcn.HostSyncFunc{
				"register": func(_ context.Context, _ bcn.PluginInfo, args []any) (any, error) {
					sid, _ := args[0].(string)
					rawEnv, _ := args[1].(map[string]any)
					envMap := make(map[string]string, len(rawEnv))
					for k, v := range rawEnv {
						if s, ok := v.(string); ok {
							envMap[k] = s
						}
					}
					sessMu.Lock()
					sessionEnv[sid] = envMap
					sessMu.Unlock()
					return true, nil
				},
			},
			Async: map[string]bcn.HostAsyncFunc{
				"runTurn": func(callCtx context.Context, _ bcn.PluginInfo, args []any) (any, error) {
					sid, _ := args[0].(string)
					sessMu.Lock()
					envMap := sessionEnv[sid]
					sessMu.Unlock()
					client := &bcc.Client{
						Endpoint: envMap["BCN_IPC_ENDPOINT"],
						Token:    envMap["BCN_SESSION_TOKEN"],
					}
					var chk conversation.CheckResult
					if err := client.Call(callCtx, bcc.MethodMessageCheck, map[string]any{}, &chk); err != nil {
						return nil, fmt.Errorf("bcc check: %w", err)
					}
					for _, m := range chk.Messages {
						if m.Body == "trigger-error" {
							return nil, fmt.Errorf("simulated harness error")
						}
						var sendRes bcc.MessageSendResult
						if err := client.Call(callCtx, bcc.MethodMessageSend, bcc.MessageSendParams{
							Target: m.Target,
							Body:   "echo:" + m.Body,
						}, &sendRes); err != nil {
							return nil, fmt.Errorf("bcc send: %w", err)
						}
					}
					return true, nil
				},
			},
		}),
	)
	if err != nil {
		t.Fatalf("bcn.New: %v", err)
	}

	if err := node.Start(ctx); err != nil {
		t.Fatalf("node.Start (multi-tenant ErrRouteRequired at boot): %v", err)
	}
	t.Cleanup(func() { _ = node.Close() })

	// Emit inbound messages for TWO distinct tenants sharing the SAME conversationKey!
	for _, tc := range []struct {
		tenant string
		body   string
		msgID  string
	}{
		{"alpha", "hello alpha tenant", "p-alpha-1"},
		{"beta", "hello beta tenant", "p-beta-1"},
	} {
		inboundCh <- map[string]any{
			"type":            "message",
			"target":          "dm:shared-user",
			"conversationKey": "app:dm:shared-user",
			"kind":            "dm",
			"providerMsgId":   tc.msgID,
			"senderId":        "u-shared",
			"senderHandle":    "shared_user",
			"senderName":      "Shared User",
			"senderType":      "human",
			"body":            tc.body,
			"meta":            map[string]any{"tenant": tc.tenant},
		}
	}

	// Approve both tenant conversations via HandleControl with tenant-scoped RouteMeta.
	for _, tenant := range []string{"alpha", "beta"} {
		tCtx := bcn.WithRouteMeta(ctx, map[string]string{"tenant": tenant})
		var convID string
		waitUntil(t, 5*time.Second, "pending conversation for "+tenant, func() bool {
			res, err := node.HandleControl(tCtx, "reviews.list", map[string]any{"status": "pending"})
			if err != nil {
				return false
			}
			m, _ := res.(map[string]any)
			list, _ := m["reviews"].([]conversation.Conversation)
			if len(list) == 1 {
				convID = list[0].ID
				return true
			}
			return false
		})
		if _, err := node.HandleControl(tCtx, "reviews.decide", map[string]any{
			"agentId":        agentID,
			"conversationId": convID,
			"decision":       "approved",
		}); err != nil {
			t.Fatalf("approve %s: %v", tenant, err)
		}
	}

	// Wait for BOTH tenants' outbound replies through the embedded channel plugin.
	waitUntil(t, 10*time.Second, "both tenant replies", func() bool {
		outMu.Lock()
		defer outMu.Unlock()
		return len(outbound) == 2
	})

	outMu.Lock()
	gotByTenant := make(map[string]outboundRecord, len(outbound))
	for _, rec := range outbound {
		gotByTenant[rec.tenant] = rec
	}
	outMu.Unlock()

	if gotByTenant["alpha"].body != "echo:hello alpha tenant" {
		t.Fatalf("unexpected alpha reply: %+v", gotByTenant["alpha"])
	}
	if gotByTenant["beta"].body != "echo:hello beta tenant" {
		t.Fatalf("unexpected beta reply: %+v", gotByTenant["beta"])
	}

	// Verify strict physical database isolation between tenant alpha and tenant beta.
	// Wait for the outbound message row because app.bus.deliver runs concurrently inside
	// M.send's task.parallel before M.send returns and conversation.Store persists the row.
	assertBodies := func(tenant string, wantSub, forbidSub string) {
		t.Helper()
		var joined string
		waitUntil(t, 5*time.Second, fmt.Sprintf("tenant %s db body %q", tenant, wantSub), func() bool {
			rows, err := dbSrc.dbs[tenant].SQL.QueryContext(ctx, `SELECT body FROM messages`)
			if err != nil {
				return false
			}
			defer rows.Close()
			var bodies []string
			for rows.Next() {
				var b string
				if err := rows.Scan(&b); err != nil {
					return false
				}
				bodies = append(bodies, b)
			}
			joined = strings.Join(bodies, "\n")
			return strings.Contains(joined, wantSub)
		})
		if strings.Contains(joined, forbidSub) {
			t.Fatalf("CROSS-TENANT DATA LEAK in %s db: found %q in %q", tenant, forbidSub, joined)
		}
	}
	assertBodies("alpha", "echo:hello alpha tenant", "beta")
	assertBodies("beta", "echo:hello beta tenant", "alpha")

	// Verify DBScope was propagated into DBSource.DB(ctx) for both conversation and plugin KV storage.
	dbSrc.mu.Lock()
	convHits := dbSrc.scopes[bcn.DBScopeConversation]
	pluginHits := dbSrc.scopes[bcn.DBScopePlugin]
	dbSrc.mu.Unlock()
	if convHits == 0 {
		t.Fatal("expected DBScopeConversation calls in DBSource")
	}
	if pluginHits == 0 {
		t.Fatal("expected DBScopePlugin calls in DBSource from channel bazaar.kv inside routed send()")
	}
	for tenant, wantBody := range map[string]string{
		"alpha": "echo:hello alpha tenant",
		"beta":  "echo:hello beta tenant",
	} {
		var kvVal string
		waitUntil(t, 5*time.Second, fmt.Sprintf("tenant %s plugin_kv last_sent", tenant), func() bool {
			return dbSrc.dbs[tenant].SQL.QueryRowContext(ctx, `SELECT v FROM plugin_kv WHERE k = 'last_sent'`).Scan(&kvVal) == nil && kvVal == wantBody
		})
		var docBody string
		waitUntil(t, 5*time.Second, fmt.Sprintf("tenant %s plugin_docs sent_log", tenant), func() bool {
			return dbSrc.dbs[tenant].SQL.QueryRowContext(ctx, `SELECT body FROM plugin_docs WHERE collection = 'sent_log' AND doc_id = 'latest'`).Scan(&docBody) == nil && strings.Contains(docBody, wantBody)
		})
		var typingVal string
		waitUntil(t, 5*time.Second, fmt.Sprintf("tenant %s plugin_kv last_typing", tenant), func() bool {
			return dbSrc.dbs[tenant].SQL.QueryRowContext(ctx, `SELECT v FROM plugin_kv WHERE k = 'last_typing'`).Scan(&typingVal) == nil && typingVal == "dm:shared-user"
		})
	}

	// Verify runtime error feedback (reportTurnError) ALSO attaches RouteMeta so channel send() can use bazaar.kv.
	inboundCh <- map[string]any{
		"type":            "message",
		"target":          "dm:shared-user",
		"conversationKey": "app:dm:shared-user",
		"kind":            "dm",
		"providerMsgId":   "p-alpha-err",
		"senderId":        "u-shared",
		"senderHandle":    "shared_user",
		"senderName":      "Shared User",
		"senderType":      "human",
		"body":            "trigger-error",
		"meta":            map[string]any{"tenant": "alpha"},
	}
	waitUntil(t, 10*time.Second, "alpha error feedback reply", func() bool {
		outMu.Lock()
		defer outMu.Unlock()
		return len(outbound) == 3
	})
	outMu.Lock()
	errRec := outbound[2]
	outMu.Unlock()
	if errRec.tenant != "alpha" || !strings.Contains(errRec.body, "simulated harness error") {
		t.Fatalf("unexpected error feedback record: %+v", errRec)
	}
	var errKV string
	waitUntil(t, 5*time.Second, "alpha plugin_kv last_sent error feedback", func() bool {
		return dbSrc.dbs["alpha"].SQL.QueryRowContext(ctx, `SELECT v FROM plugin_kv WHERE k = 'last_sent'`).Scan(&errKV) == nil && strings.Contains(errKV, "simulated harness error")
	})

	// Node.Stop must close active harness sessions with their tenant RouteMeta intact before DBs close.
	if err := node.Stop(ctx); err != nil {
		t.Fatalf("node.Stop: %v", err)
	}
	for _, tenant := range []string{"alpha", "beta"} {
		var closedSID string
		if err := dbSrc.dbs[tenant].SQL.QueryRowContext(ctx, `SELECT v FROM plugin_kv WHERE k = 'closed_session'`).Scan(&closedSID); err != nil || closedSID == "" {
			t.Fatalf("expected tenant %s plugin_kv closed_session written during routed closeSession, got %q err=%v", tenant, closedSID, err)
		}
	}

	// Node.Close must release DBSource exactly once.
	if err := node.Close(); err != nil {
		t.Fatalf("node.Close: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("second node.Close should be idempotent: %v", err)
	}
	if got := dbSrc.closes.Load(); got != 1 {
		t.Fatalf("expected DBSource.Close called once, got %d", got)
	}
}

func TestSDKValidationPluginAccessCheckerAndCustomSpaceNet(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	stDB, err := sqlitetest.Open(ctx, filepath.Join(home, "sdk.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stDB.Close() })
	pubDB := bcn.NewDB(stDB.SQL, sqlitetest.NewDialect())

	// Missing required options fail fast.
	if _, err := bcn.New(); err == nil {
		t.Fatal("expected error when HomeDir is missing")
	}
	if _, err := bcn.New(bcn.WithHomeDir(home)); err == nil {
		t.Fatal("expected error when ConfigSource is missing")
	}
	if _, err := bcn.New(bcn.WithHomeDir(home), bcn.WithConfigSource(bcn.StaticConfigSource(bcn.DefaultConfig()))); err == nil {
		t.Fatal("expected error when DBSource is missing")
	}

	// Reserved bazaar.* HostModule name rejected.
	if _, err := bcn.New(
		bcn.WithHomeDir(home),
		bcn.WithConfigSource(bcn.StaticConfigSource(bcn.DefaultConfig())),
		bcn.WithDBSource(pubDB),
		bcn.WithHostModule("bazaar.forbidden", bcn.HostModule{}),
	); err == nil {
		t.Fatal("expected reserved bazaar.* host module name to fail")
	}

	// FSPluginSource implementing PluginAccessChecker rejects unauthorized module import at plugin start.
	unauthFS := fstest.MapFS{
		"plugin.toml": {Data: []byte(`
id = "bad-bridge"
name = "Bad Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
`)},
		"index.lua": {Data: []byte(`
local priv = require("app.secret")
local M = {}
function M.start() return priv.read() end
function M.stop() end
return M
`)},
	}
	fsSrc, err := bcn.FSPluginSource(unauthFS)
	if err != nil {
		t.Fatalf("FSPluginSource: %v", err)
	}
	checkedSrc := &accessCheckedPluginSource{
		PluginSource: fsSrc,
		check: func(req bcn.AccessRequest) error {
			if req.Action == bcn.AccessModule && req.Target == "app.secret" && req.Plugin.ID != "other-plugin" {
				return errors.New("denied app.secret")
			}
			return nil
		},
	}
	bridgeCfg := bcn.DefaultConfig()
	bridgeCfg.Bridges = []bcn.PluginConfig{{ID: "b1", PluginID: "bad-bridge"}}
	deniedNode, err := bcn.New(
		bcn.WithHomeDir(t.TempDir()),
		bcn.WithConfigSource(bcn.StaticConfigSource(bridgeCfg)),
		bcn.WithDBSource(bcn.DBSourceFunc(func(context.Context) (*bcn.DB, error) { return pubDB, nil })),
		bcn.WithPluginSource(checkedSrc),
		bcn.WithHostModule("app.secret", bcn.HostModule{
			Sync: map[string]bcn.HostSyncFunc{
				"read": func(context.Context, bcn.PluginInfo, []any) (any, error) { return "secret", nil },
			},
		}),
	)
	if err != nil {
		t.Fatalf("bcn.New(deniedNode): %v", err)
	}
	if err := deniedNode.Start(ctx); err != nil {
		t.Fatalf("deniedNode.Start: %v", err)
	}
	bridges := deniedNode.Bridges()
	if len(bridges) != 1 || bridges[0].State != "error" {
		t.Fatalf("expected unauthorized bridge to enter error state under PluginAccessChecker, got %+v", bridges)
	}
	if err := deniedNode.Close(); err != nil {
		t.Fatalf("deniedNode.Close: %v", err)
	}

	// Custom SpaceNet + empty default PluginSource (never touches disk) + SetNotice API.
	contribs, err := bcn.SpaceNetContribs()
	if err != nil {
		t.Fatalf("SpaceNetContribs: %v", err)
	}
	snOpts := []spacenet.Option{
		spacenet.WithDisableOSFS(),
		spacenet.WithLogOutput(io.Discard),
	}
	for _, c := range contribs {
		snOpts = append(snOpts, spacenet.WithContrib(c))
	}
	snNode, err := spacenet.New(snOpts...)
	if err != nil {
		t.Fatalf("spacenet.New: %v", err)
	}
	defer snNode.Close()

	node, err := bcn.New(
		bcn.WithHomeDir(home),
		bcn.WithConfigSource(bcn.StaticConfigSource(bcn.DefaultConfig())),
		bcn.WithDBSource(pubDB),
		bcn.WithSpaceNet(snNode),
	)
	if err != nil {
		t.Fatalf("bcn.New with custom SpaceNet: %v", err)
	}
	if err := node.Start(ctx); err != nil {
		t.Fatalf("node.Start: %v", err)
	}
	if node.SpaceNet() != snNode {
		t.Fatal("expected node.SpaceNet() to return caller-provided SpaceNet node")
	}
	node.SetNotice("maintenance", "Planned maintenance tonight at 23:00.")
	node.SetNotice("maintenance", "")
	if err := node.Close(); err != nil {
		t.Fatalf("node.Close: %v", err)
	}
}

func TestSDKHandleControlConfigSaveEnforcesInt64ExpectedRevision(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	stDB, err := sqlitetest.Open(ctx, filepath.Join(home, "cfg.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stDB.Close() })
	pubDB := bcn.NewDB(stDB.SQL, sqlitetest.NewDialect())

	cfgPath := filepath.Join(home, "config.toml")
	node, err := bcn.New(
		bcn.WithHomeDir(home),
		bcn.WithConfigSource(bcn.NewFileConfigSource(cfgPath)),
		bcn.WithDBSource(pubDB),
	)
	if err != nil {
		t.Fatalf("bcn.New: %v", err)
	}
	defer func() { _ = node.Close() }()
	if err := node.Start(ctx); err != nil {
		t.Fatalf("node.Start: %v", err)
	}

	cfg := bcn.DefaultConfig()
	cfg.DiscoveryTopic = "rev-one"
	res, err := node.HandleControl(ctx, "config.save", map[string]any{
		"config":           cfg,
		"expectedRevision": int64(0),
	})
	if err != nil {
		t.Fatalf("initial config.save with int64(0) failed: %v", err)
	}
	rev1, _ := res.(map[string]any)["revision"].(int64)
	if rev1 != 1 {
		t.Fatalf("expected revision 1 after first save, got %#v", res)
	}

	// Re-saving with stale int64(0) MUST fail with ErrRevisionConflict (never silently bypassed to -1).
	cfg.DiscoveryTopic = "stale-overwrite"
	if _, err := node.HandleControl(ctx, "config.save", map[string]any{
		"config":           cfg,
		"expectedRevision": int64(0),
	}); !errors.Is(err, bcn.ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict on stale int64 expectedRevision, got err=%v", err)
	}

	// Non-integer expectedRevision must fail closed.
	if _, err := node.HandleControl(ctx, "config.save", map[string]any{
		"config":           cfg,
		"expectedRevision": "not-a-number",
	}); err == nil {
		t.Fatal("expected error for non-integer expectedRevision")
	}

	// Saving with current int64(1) succeeds.
	cfg.DiscoveryTopic = "rev-two"
	res2, err := node.HandleControl(ctx, "config.save", map[string]any{
		"config":           cfg,
		"expectedRevision": rev1,
	})
	if err != nil {
		t.Fatalf("config.save with current int64(%d) failed: %v", rev1, err)
	}
	if rev2, _ := res2.(map[string]any)["revision"].(int64); rev2 != 2 {
		t.Fatalf("expected revision 2, got %#v", res2)
	}
}

type failingPluginSource struct {
	listErr error
	loadErr error
	blockCh <-chan struct{}
	inner   bcn.PluginSource
}

func (f *failingPluginSource) LoadPlugin(ctx context.Context, id string) (*bcn.PluginSpec, error) {
	if f.blockCh != nil {
		select {
		case <-f.blockCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	return f.inner.LoadPlugin(ctx, id)
}

func (f *failingPluginSource) ListPlugins(ctx context.Context) ([]bcn.PluginSummary, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.inner.ListPlugins(ctx)
}

func TestSDKMemoryExecOverridesStartupCancellationAndSecretMaskFailClosed(t *testing.T) {
	ctx := t.Context()

	// 1. MemoryPluginSource preserves ExecOverrides across LoadPlugin roundtrip.
	memSrc, err := bcn.MemoryPluginSource(bcn.PluginSpec{
		ID:            "exec-bridge",
		Kind:          bcn.KindBridge,
		ExecOverrides: map[string]string{"mytool": "/opt/custom/mytool"},
		Files: map[string][]byte{
			"index.lua": []byte("local M = {}; function M.start() return {} end; function M.stop() return {} end; return M"),
		},
	})
	if err != nil {
		t.Fatalf("MemoryPluginSource: %v", err)
	}
	spec, err := memSrc.LoadPlugin(ctx, "exec-bridge")
	if err != nil {
		t.Fatalf("LoadPlugin(exec-bridge): %v", err)
	}
	if spec.ExecOverrides["mytool"] != "/opt/custom/mytool" {
		t.Fatalf("expected ExecOverrides preserved in MemoryPluginSource, got %#v", spec.ExecOverrides)
	}

	// 2. Startup cancellation aborts a blocked custom PluginSource.LoadPlugin during Node.Start.
	home1 := t.TempDir()
	stDB1, err := sqlitetest.Open(ctx, filepath.Join(home1, "cancel.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stDB1.Close() })
	blockCh := make(chan struct{})
	defer close(blockCh)
	cancelCfg := bcn.DefaultConfig()
	cancelCfg.Agents = []bcn.AgentConfig{{
		ID:      bcn.NewAgentID(),
		Name:    "slow_agent",
		Mode:    bcn.ModeSession,
		Sandbox: bcn.SandboxWorkspaceWrite,
		Channels: []bcn.PluginConfig{{
			ID:       "c1",
			PluginID: "slow-channel",
		}},
		Harnesses: []bcn.PluginConfig{{
			ID:       "h1",
			PluginID: "slow-harness",
		}},
	}}
	slowNode, err := bcn.New(
		bcn.WithHomeDir(home1),
		bcn.WithConfigSource(bcn.StaticConfigSource(cancelCfg)),
		bcn.WithDBSource(bcn.NewDB(stDB1.SQL, sqlitetest.NewDialect())),
		bcn.WithPluginSource(&failingPluginSource{blockCh: blockCh}),
	)
	if err != nil {
		t.Fatalf("bcn.New(slowNode): %v", err)
	}
	defer func() { _ = slowNode.Close() }()
	startCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	if err := slowNode.Start(startCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected Node.Start to abort with context.DeadlineExceeded when PluginSource blocks, got %v", err)
	}

	// 3. config.get fails closed when secret metadata cannot be resolved from PluginSource.
	home2 := t.TempDir()
	stDB2, err := sqlitetest.Open(ctx, filepath.Join(home2, "mask.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stDB2.Close() })
	var failLookups atomic.Bool
	baseSrc, err := bcn.MemoryPluginSource(bcn.PluginSpec{
		ID:        "secret-bridge",
		Kind:      bcn.KindBridge,
		WriteOnly: []string{"apiSecret"},
		Files: map[string][]byte{
			"index.lua": []byte("local M = {}; function M.start() return {} end; function M.stop() return {} end; return M"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dynSrc := &dynamicFailSource{base: baseSrc, fail: &failLookups}
	secCfg := bcn.DefaultConfig()
	secCfg.Bridges = []bcn.PluginConfig{{
		ID:       "b1",
		PluginID: "secret-bridge",
		Options:  map[string]any{"apiSecret": "super-secret-value"},
	}}
	secNode, err := bcn.New(
		bcn.WithHomeDir(home2),
		bcn.WithConfigSource(bcn.StaticConfigSource(secCfg)),
		bcn.WithDBSource(bcn.NewDB(stDB2.SQL, sqlitetest.NewDialect())),
		bcn.WithPluginSource(dynSrc),
	)
	if err != nil {
		t.Fatalf("bcn.New(secNode): %v", err)
	}
	defer func() { _ = secNode.Close() }()
	if err := secNode.Start(ctx); err != nil {
		t.Fatalf("secNode.Start: %v", err)
	}
	failLookups.Store(true)
	if _, err := secNode.HandleControl(ctx, "config.get", nil); err == nil {
		t.Fatal("expected config.get to fail closed when PluginSource metadata lookup fails")
	}

	// 4. FSPluginSource plugin with min_host_version newer than built-in bcn.Version is rejected at startup.
	futureFS := fstest.MapFS{
		"plugin.toml": {Data: []byte(`
id = "future-bridge"
name = "Future Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "9.9.0"
main = "index.lua"
[permissions]
`)},
		"index.lua": {Data: []byte("local M = {}; function M.start() return {} end; function M.stop() return {} end; return M")},
	}
	futureSrc, err := bcn.FSPluginSource(futureFS)
	if err != nil {
		t.Fatalf("FSPluginSource(futureFS): %v", err)
	}
	home3 := t.TempDir()
	stDB3, err := sqlitetest.Open(ctx, filepath.Join(home3, "ver.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stDB3.Close() })
	futureCfg := bcn.DefaultConfig()
	futureCfg.Bridges = []bcn.PluginConfig{{ID: "b-future", PluginID: "future-bridge"}}
	futureNode, err := bcn.New(
		bcn.WithHomeDir(home3),
		bcn.WithConfigSource(bcn.StaticConfigSource(futureCfg)),
		bcn.WithDBSource(bcn.NewDB(stDB3.SQL, sqlitetest.NewDialect())),
		bcn.WithPluginSource(futureSrc),
	)
	if err != nil {
		t.Fatalf("bcn.New(futureNode): %v", err)
	}
	defer func() { _ = futureNode.Close() }()
	if err := futureNode.Start(ctx); err != nil {
		t.Fatalf("futureNode.Start: %v", err)
	}
	brs := futureNode.Bridges()
	if len(brs) != 1 || brs[0].State != "error" || !strings.Contains(brs[0].Error, "requires host >= 9.9.0") {
		t.Fatalf("expected incompatible min_host_version bridge to fail startup, got %+v", brs)
	}
}

func TestSDKApplyConfigRestartsAfterInPlaceOptionsMutation(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	stDB, err := sqlitetest.Open(ctx, filepath.Join(home, "clone.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stDB.Close() })

	var mu sync.Mutex
	var seen []string

	pluginSrc, err := bcn.MemoryPluginSource(bcn.PluginSpec{
		ID:      "opt-bridge",
		Name:    "Options Bridge",
		Kind:    bcn.KindBridge,
		Version: "0.4.0",
		Files: map[string][]byte{
			"index.lua": []byte(`
local rec = require("test.rec")
local M = {}
function M.start(_ctx, opts)
	local nested = opts.nested or {}
	rec.record(tostring(opts.greeting) .. ":" .. tostring(nested.tag))
	return {}
end
function M.stop() return {} end
return M
`),
		},
	})
	if err != nil {
		t.Fatalf("MemoryPluginSource: %v", err)
	}

	optsMap := map[string]any{
		"greeting": "v1",
		"nested":   map[string]any{"tag": "a"},
	}
	cfg := bcn.DefaultConfig()
	cfg.Bridges = []bcn.PluginConfig{{
		ID:       "b-opt",
		PluginID: "opt-bridge",
		Options:  optsMap,
	}}

	node, err := bcn.New(
		bcn.WithHomeDir(home),
		bcn.WithConfigSource(bcn.StaticConfigSource(cfg)),
		bcn.WithDBSource(bcn.NewDB(stDB.SQL, sqlitetest.NewDialect())),
		bcn.WithPluginSource(pluginSrc),
		bcn.WithHostModule("test.rec", bcn.HostModule{
			Sync: map[string]bcn.HostSyncFunc{
				"record": func(_ context.Context, _ bcn.PluginInfo, args []any) (any, error) {
					mu.Lock()
					seen = append(seen, fmt.Sprint(args[0]))
					mu.Unlock()
					return true, nil
				},
			},
		}),
	)
	if err != nil {
		t.Fatalf("bcn.New: %v", err)
	}
	defer func() { _ = node.Close() }()
	if err := node.Start(ctx); err != nil {
		t.Fatalf("node.Start: %v", err)
	}

	// Mutate the EXACT same Options map (and nested map) in-place before calling ApplyConfig.
	optsMap["greeting"] = "v2"
	optsMap["nested"].(map[string]any)["tag"] = "b"
	if err := node.ApplyConfig(ctx, cfg); err != nil {
		t.Fatalf("node.ApplyConfig: %v", err)
	}

	mu.Lock()
	got := append([]string(nil), seen...)
	mu.Unlock()
	if len(got) != 2 || got[0] != "v1:a" || got[1] != "v2:b" {
		t.Fatalf("expected ApplyConfig to detect in-place mutated Options and restart bridge, got %v", got)
	}
}

type dynamicFailSource struct {
	base bcn.PluginSource
	fail *atomic.Bool
}

func (d *dynamicFailSource) LoadPlugin(ctx context.Context, id string) (*bcn.PluginSpec, error) {
	if d.fail.Load() {
		return nil, errors.New("transient plugin source failure")
	}
	return d.base.LoadPlugin(ctx, id)
}

func (d *dynamicFailSource) ListPlugins(ctx context.Context) ([]bcn.PluginSummary, error) {
	if d.fail.Load() {
		return nil, errors.New("transient plugin source failure")
	}
	return d.base.ListPlugins(ctx)
}
