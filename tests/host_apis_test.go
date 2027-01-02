package tests

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

func TestAgentConfigurationRevisionAndOptimisticLock(t *testing.T) {
	ch := &testChannel{prepared: map[string]map[any]any{}}
	socket, _, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("codex")),
	)

	rev0Raw, err := remote(socket, "agent-configuration", "revision")
	if err != nil {
		t.Fatalf("initial revision: %v", err)
	}
	rev0, ok := rev0Raw.(string)
	if !ok {
		t.Fatalf("initial revision = %#v, want string", rev0Raw)
	}

	addValues := map[string]any{
		"name":    "RevAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", addValues); err != nil {
		t.Fatalf("add: %v", err)
	}
	id := agentIDFor(t, socket)

	rev1Raw, err := remote(socket, "agent-configuration", "revision")
	if err != nil {
		t.Fatalf("revision after add: %v", err)
	}
	rev1, _ := rev1Raw.(string)
	if rev1 == "" || rev1 == rev0 {
		t.Fatalf("revision after add = %q, want non-empty change from %q", rev1, rev0)
	}

	// Stale expected_revision must fail with conflict.
	editValues := map[string]any{
		"id":      id,
		"name":    "RevAgentRenamed",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "edit", id, editValues, "stale-revision"); err == nil {
		t.Fatal("edit with stale revision unexpectedly succeeded")
	}

	// Current revision succeeds and advances revision again.
	if _, err := remote(socket, "agent-configuration", "edit", id, editValues, rev1); err != nil {
		t.Fatalf("edit with current revision: %v", err)
	}
	rev2Raw, err := remote(socket, "agent-configuration", "revision")
	if err != nil {
		t.Fatalf("revision after edit: %v", err)
	}
	rev2, _ := rev2Raw.(string)
	if rev2 == "" || rev2 == rev1 {
		t.Fatalf("revision after edit = %q, want non-empty change from %q", rev2, rev1)
	}
}

func TestAgentConfigurationInspectUnified(t *testing.T) {
	const inspectHarnessLua = `
local bcn = require "bcn"
local fs = require "bcn.fs"

bcn.start({
	start = function()
		return { steer = false, quota = false }
	end,
	inspect = function(workspace, timeout_ms)
		local target = workspace or bcn.instance.workspace
		local ok, marker = pcall(fs.read, target .. "/marker.txt")
		local skills = {}
		if ok and marker ~= "" then
			skills[1] = { name = marker, description = "from workspace", source = "workspace" }
		end
		return {
			available = true,
			version = "1.2.3",
			models = bcn.json.array({
				{ id = "m1", name = "Model 1", efforts = bcn.json.array({}) },
			}),
			skills = bcn.json.array(skills),
			mcp_servers = bcn.json.array({
				{ name = "srv1", tools = bcn.json.array({}) },
			}),
			error = nil,
			workspace = target,
			timeout_ms = timeout_ms,
		}
	end,
})
`
	inspectPlug := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "mockharness", Version: "1.0.0", Kind: bcn.KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(inspectHarnessLua)}},
		Revision: "1",
	}
	ch := &testChannel{prepared: map[string]map[any]any{}}
	socket, _, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("codex")),
		bcn.WithPlugin(inspectPlug),
	)

	// 1. No agent_id (nil/omitted): inspects an empty temporary workspace, preserves all
	//    nested JSON arrays, and removes the temporary directory once finished.
	rawEmpty, err := remote(socket, "agent-configuration", "inspect", "mockharness")
	if err != nil {
		t.Fatalf("inspect(no agent): %v", err)
	}
	emptyMap, ok := rawEmpty.(map[string]any)
	if !ok {
		t.Fatalf("inspect(no agent) = %#v", rawEmpty)
	}
	if emptyMap["available"] != true || emptyMap["version"] != "1.2.3" {
		t.Fatalf("inspect(no agent) = %#v", emptyMap)
	}
	skillsEmpty, ok := emptyMap["skills"].([]any)
	if !ok || len(skillsEmpty) != 0 {
		t.Fatalf("skills = %#v, want empty array", emptyMap["skills"])
	}
	models := emptyMap["models"].([]any)
	if efforts, ok := models[0].(map[string]any)["efforts"].([]any); !ok || len(efforts) != 0 {
		t.Fatalf("models[0].efforts = %#v, want empty array", models[0])
	}
	servers := emptyMap["mcp_servers"].([]any)
	if tools, ok := servers[0].(map[string]any)["tools"].([]any); !ok || len(tools) != 0 {
		t.Fatalf("mcp_servers[0].tools = %#v, want empty array", servers[0])
	}
	tempWS, _ := emptyMap["workspace"].(string)
	if tempWS == "" {
		t.Fatalf("temp workspace missing: %#v", emptyMap)
	}
	if _, err := os.Stat(tempWS); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary inspect workspace %q was not cleaned up: err=%v", tempWS, err)
	}

	// 2. With agent_id (even when the agent is configured with a different harness kind):
	//    inspects mockharness against that agent's workspace.
	addValues := map[string]any{
		"name":    "InspectAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", addValues); err != nil {
		t.Fatal(err)
	}
	list, _ := remote(socket, "agent-configuration", "list")
	ag := list.([]any)[0].(map[string]any)
	agentID := ag["id"].(string)
	ws := ag["workspace"].(string)
	// Remove ws if created by agent startup to verify inspect ensures the workspace exists.
	if err := os.RemoveAll(ws); err != nil {
		t.Fatal(err)
	}
	if _, err := remote(socket, "agent-configuration", "inspect", "mockharness", agentID); err != nil {
		t.Fatalf("inspect(agent_id, missing ws): %v", err)
	}
	if info, err := os.Stat(ws); err != nil || !info.IsDir() {
		t.Fatalf("workspace %q not created by inspect: err=%v", ws, err)
	}
	if err := os.WriteFile(filepath.Join(ws, "marker.txt"), []byte("ws-skill"), 0o600); err != nil {
		t.Fatal(err)
	}

	rawAgent, err := remote(socket, "agent-configuration", "inspect", "mockharness", agentID)
	if err != nil {
		t.Fatalf("inspect(agent_id): %v", err)
	}
	agentMap := rawAgent.(map[string]any)
	skillsAgent, _ := agentMap["skills"].([]any)
	if len(skillsAgent) != 1 || skillsAgent[0].(map[string]any)["name"] != "ws-skill" {
		t.Fatalf("inspect(agent_id) skills = %#v, want ws-skill", skillsAgent)
	}
	if agentMap["timeout_ms"] != int64(15000) {
		t.Fatalf("inspect(agent_id) timeout_ms = %#v, want 15000", agentMap["timeout_ms"])
	}

	// 3. Extra 3rd argument rejected (strict 2-arg signature); channel plugin rejected; unknown agent rejected.
	if _, err := remote(socket, "agent-configuration", "inspect", "mockharness", agentID, int64(15000)); err == nil {
		t.Fatal("inspect unexpectedly accepted a 3rd argument")
	}
	if _, err := remote(socket, "agent-configuration", "inspect", "telegram"); err == nil {
		t.Fatal("inspect(telegram) unexpectedly succeeded for channel plugin")
	}
	if _, err := remote(socket, "agent-configuration", "inspect", "mockharness", "no-such-agent"); err == nil {
		t.Fatal("inspect(unknown agent) unexpectedly succeeded")
	}
}

func TestAgentConfigurationInspectTimeoutGuard(t *testing.T) {
	t.Run("inner_timeout_returns_structured_result", func(t *testing.T) {
		t.Parallel()
		const slowGraceLua = `
local bcn = require "bcn"

bcn.start({
	start = function()
		return { steer = false, quota = false }
	end,
	inspect = function(workspace, timeout_ms)
		-- Simulate a plugin whose inner inspect hits timeout_ms and spends a short
		-- cleanup window inside INSPECT_GUARD_MS before returning a structured result.
		bcn.sleep(timeout_ms + 300)
		return {
			available = true,
			version = "1.2.3",
			models = bcn.json.array({}),
			skills = bcn.json.array({
				{ name = "local-skill", description = "preserved on partial timeout", source = "workspace" },
			}),
			mcp_servers = bcn.json.array({}),
			error = "models timed out",
			workspace = workspace,
			timeout_ms = timeout_ms,
		}
	end,
})
`
		plug := &bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "slowgrace", Version: "1.0.0", Kind: bcn.KindHarness, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(slowGraceLua)}},
			Revision: "1",
		}
		socket, _, _ := startNode(t, &memory{}, bcn.WithPlugin(plug))

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		raw, err := ipc.Call(ctx, socket, ipc.Request{
			Service: "agent-configuration",
			Method:  "inspect",
			Args:    []any{"slowgrace"},
		})
		if err != nil {
			t.Fatalf("inspect(slowgrace) failed instead of returning structured result: %v", err)
		}
		got, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("inspect(slowgrace) = %#v, want map", raw)
		}
		if got["available"] != true || got["version"] != "1.2.3" || got["error"] != "models timed out" {
			t.Fatalf("inspect(slowgrace) = %#v", got)
		}
		if got["timeout_ms"] != int64(15000) {
			t.Fatalf("inspect(slowgrace) timeout_ms = %#v, want 15000", got["timeout_ms"])
		}
		skills, ok := got["skills"].([]any)
		if !ok || len(skills) != 1 || skills[0].(map[string]any)["name"] != "local-skill" {
			t.Fatalf("inspect(slowgrace) skills = %#v, want local-skill", got["skills"])
		}
		tempWS, _ := got["workspace"].(string)
		if tempWS == "" {
			t.Fatalf("inspect(slowgrace) temp workspace missing: %#v", got)
		}
		if _, err := os.Stat(tempWS); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary inspect workspace %q was not cleaned up: err=%v", tempWS, err)
		}
	})

	t.Run("hard_hang_times_out_and_cleans_up", func(t *testing.T) {
		t.Parallel()
		const hardHangLua = `
local bcn = require "bcn"

local prev_quit = bcn.quit
bcn.quit = function()
	bcn.audit.publish("test.inspect.quit", nil, { id = bcn.instance.id })
	return prev_quit()
end

bcn.start({
	start = function()
		return { steer = false, quota = false }
	end,
	inspect = function(workspace, timeout_ms)
		bcn.audit.publish("test.inspect.started", nil, {
			workspace = workspace,
			timeout_ms = timeout_ms,
		})
		bcn.sleep(60000)
		return { available = true }
	end,
})
`
		auditLog := &auditEventCollector{}
		hangPlug := &bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "hardhang", Version: "1.0.0", Kind: bcn.KindHarness, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(hardHangLua)}},
			Revision: "1",
		}
		socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
			auditLog.plugin(),
			bcn.WithPlugin(hangPlug),
			bcn.WithPlugin(newTestHarness().plugin("healthy")),
		)

		ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
		defer cancel()
		start := time.Now()
		_, err := ipc.Call(ctx, socket, ipc.Request{
			Service: "agent-configuration",
			Method:  "inspect",
			Args:    []any{"hardhang"},
		})
		elapsed := time.Since(start)
		var remErr *ipc.RemoteError
		if !errors.As(err, &remErr) || remErr.Type != "INSPECT_TIMEOUT" {
			t.Fatalf("inspect(hardhang) err = %#v, want *ipc.RemoteError with Type=INSPECT_TIMEOUT", err)
		}
		if elapsed < 20*time.Second {
			t.Fatalf("inspect(hardhang) timed out too early after %v, want >= 20s (INSPECT_TIMEOUT_MS + INSPECT_GUARD_MS)", elapsed)
		}

		waitFor(t, func() bool {
			return len(auditLog.byName("test.inspect.started")) == 1 && len(auditLog.byName("test.inspect.quit")) == 1
		})
		started := auditLog.byName("test.inspect.started")
		payload, _ := started[0]["payload"].(map[string]any)
		if payload["timeout_ms"] != int64(15000) {
			t.Fatalf("hardhang timeout_ms = %#v, want 15000", payload["timeout_ms"])
		}
		tempWS, _ := payload["workspace"].(string)
		if tempWS == "" {
			t.Fatalf("hardhang workspace missing from audit payload: %#v", payload)
		}
		if _, err := os.Stat(tempWS); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary inspect workspace %q was not cleaned up after timeout: err=%v", tempWS, err)
		}

		// Supervisor must remain healthy for subsequent inspect calls after timeout cleanup.
		if _, err := remote(socket, "agent-configuration", "inspect", "healthy"); err != nil {
			t.Fatalf("subsequent inspect(healthy) failed after timeout: %v", err)
		}
	})
}

func TestConversationKeyHydrationRunningAndStoppedAgents(t *testing.T) {
	const keyChanLua = `
local bcn = require "bcn"

bcn.start({
	connect = function(_, options)
		if options.fail_connect then
			error("connect deliberately disabled")
		end
		return { id = "bot-key", name = "KeyBot" }
	end,
	conversation_key = function(target, configs)
		if type(target) ~= "table" or target.kind ~= "group" then
			return nil
		end
		local endpoints = {}
		local count = 0
		for _, cfg in ipairs(configs or {}) do
			if cfg.endpoint_env ~= nil then
				return nil
			end
			local ep = cfg.endpoint or "default"
			if not endpoints[ep] then
				endpoints[ep] = true
				count = count + 1
			end
		end
		if count ~= 1 then
			return nil
		end
		local only_ep = next(endpoints)
		return bcn.json.encode(bcn.json.array({ only_ep, target.thread_id }))
	end,
})
`
	const noKeyChanLua = `
local bcn = require "bcn"

bcn.start({
	connect = function()
		return { id = "bot-nokey", name = "NoKeyBot" }
	end,
})
`
	t.Setenv("BCN_TEST_KEYCHAN_ENDPOINT", "ep-from-env")
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{
		SQLite:   v03SQLite,
		Postgres: v03Postgres,
		MySQL:    v03MySQL,
	})
	home := testHome(t)
	cfgTOML := `
[[agents]]
id = "agent-running"
name = "Running"
mode = "session"

[[agents.channel]]
kind = "keychan"
endpoint = "ep-1"

[[agents.channel]]
kind = "nokeychan"

[[agents.harness]]
kind = "codex"

[[agents]]
id = "agent-offline"
name = "Offline"
mode = "session"

[[agents.channel]]
kind = "keychan"
endpoint = "ep-offline"
fail_connect = true

[[agents.harness]]
kind = "codex"

[[agents]]
id = "agent-env"
name = "EnvBacked"
mode = "session"

[[agents.channel]]
kind = "keychan"
endpoint_env = "BCN_TEST_KEYCHAN_ENDPOINT"
secret_env = "BCN_TEST_KEYCHAN_UNSET_SECRET"
fail_connect = true

[[agents.harness]]
kind = "codex"

[[agents]]
id = "agent-ambiguous"
name = "Ambiguous"
mode = "session"

[[agents.channel]]
kind = "keychan"
endpoint = "ep-a"
fail_connect = true

[[agents.channel]]
kind = "keychan"
endpoint = "ep-b"
fail_connect = true

[[agents.harness]]
kind = "codex"
`
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(fixed{storeDB}, dialect),
		bcn.WithPlugin(&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "keychan", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(keyChanLua)}},
			Revision: "1",
		}),
		bcn.WithPlugin(&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "nokeychan", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(noKeyChanLua)}},
			Revision: "1",
		}),
		bcn.WithPlugin(newTestHarness().plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = node.Close()
	})
	socket := ipc.Endpoint(home)
	waitForTimeout(t, 10*time.Second, func() bool {
		_, err := remote(socket, "agent-configuration", "list")
		return err == nil
	})

	// Seed approved group & dm threads for running, offline (never connected), and ambiguous agents.
	seedThread := func(agentID, channel, kind, providerThreadID string) string {
		t.Helper()
		tx, err := storeDB.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		store := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), agentID)
		now := time.Now().UnixMilli()
		sID, sName := "u1", "alice"
		pmID := "pm-" + providerThreadID
		thID := uuid.NewV7().String()
		csID := uuid.NewV7().String()
		res, err := store.RecordInbound(messages.Message{
			Direction:         messages.Inbound,
			MessageID:         uuid.NewV7().String(),
			ThreadID:          thID,
			ChannelSessionID:  csID,
			Target:            kind + ":" + csID,
			Body:              "hello",
			Sender:            &messages.Sender{ID: &sID, Name: &sName},
			MessageType:       "text",
			TargetKind:        kind,
			Channel:           &channel,
			ProviderThreadID:  &providerThreadID,
			ProviderMessageID: &pmID,
			ProviderTimeMs:    &now,
			ReceivedAtMs:      &now,
			Metadata:          map[string]any{"sender_kind": "human"},
		}, now, "approved")
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("seed %s/%s: %v", agentID, providerThreadID, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return res.Message.ThreadID
	}

	runGroupTh := seedThread("agent-running", "keychan", "group", "g-100")
	runDMTh := seedThread("agent-running", "keychan", "dm", "dm-100")
	runNoKeyTh := seedThread("agent-running", "nokeychan", "group", "g-nokey-1")
	runNoKeyTh2 := seedThread("agent-running", "nokeychan", "group", "g-nokey-2")
	offGroupTh := seedThread("agent-offline", "keychan", "group", "g-200")
	envGroupTh := seedThread("agent-env", "keychan", "group", "g-250")
	ambGroupTh := seedThread("agent-ambiguous", "keychan", "group", "g-300")

	getKeyFromPage := func(agentID, threadID string) any {
		t.Helper()
		raw, err := remote(socket, "conversation", "conversations", agentID, "approved", int64(0), int64(20))
		if err != nil {
			t.Fatalf("conversations(%s): %v", agentID, err)
		}
		page := raw.(map[string]any)
		for _, item := range page["conversations"].([]any) {
			c := item.(map[string]any)
			if c["thread_id"] == threadID {
				return c["conversation_key"]
			}
		}
		t.Fatalf("thread %s not found in page for %s: %#v", threadID, agentID, page)
		return nil
	}
	getKeyFromDetail := func(agentID, threadID string) any {
		t.Helper()
		raw, err := remote(socket, "conversation", "conversation", agentID, threadID)
		if err != nil {
			t.Fatalf("conversation(%s, %s): %v", agentID, threadID, err)
		}
		detail := raw.(map[string]any)
		if _, ok := detail["members"].([]any); !ok {
			t.Fatalf("detail.members lost array type: %#v", detail["members"])
		}
		return detail["conversation"].(map[string]any)["conversation_key"]
	}
	getKeyFromSync := func(agentID, threadID string) any {
		t.Helper()
		raw, err := remote(socket, "conversation", "sync", agentID, int64(0), "", int64(20))
		if err != nil {
			t.Fatalf("sync(%s): %v", agentID, err)
		}
		page := raw.(map[string]any)
		for _, item := range page["conversations"].([]any) {
			c := item.(map[string]any)
			if c["thread_id"] == threadID {
				return c["conversation_key"]
			}
		}
		t.Fatalf("thread %s not found in sync for %s: %#v", threadID, agentID, page)
		return nil
	}

	wantRun, _ := json.Marshal([]string{"ep-1", "g-100"})
	if got := getKeyFromPage("agent-running", runGroupTh); got != string(wantRun) {
		t.Fatalf("running page group key = %#v, want %s", got, wantRun)
	}
	if got := getKeyFromSync("agent-running", runGroupTh); got != string(wantRun) {
		t.Fatalf("running sync group key = %#v, want %s", got, wantRun)
	}
	if got := getKeyFromDetail("agent-running", runGroupTh); got != string(wantRun) {
		t.Fatalf("running detail group key = %#v, want %s", got, wantRun)
	}
	if got := getKeyFromPage("agent-running", runDMTh); got != nil {
		t.Fatalf("running dm key = %#v, want nil", got)
	}
	if got := getKeyFromPage("agent-running", runNoKeyTh); got != nil {
		t.Fatalf("nokeychan group key 1 = %#v, want nil", got)
	}
	if got := getKeyFromPage("agent-running", runNoKeyTh2); got != nil {
		t.Fatalf("nokeychan group key 2 = %#v, want nil", got)
	}

	// Offline channel (never connected -> uses ephemeral offline plugin instance).
	wantOff, _ := json.Marshal([]string{"ep-offline", "g-200"})
	if got := getKeyFromPage("agent-offline", offGroupTh); got != string(wantOff) {
		t.Fatalf("offline page group key = %#v, want %s", got, wantOff)
	}
	if got := getKeyFromDetail("agent-offline", offGroupTh); got != string(wantOff) {
		t.Fatalf("offline detail group key = %#v, want %s", got, wantOff)
	}

	// Offline channel with env-backed scope option + unset secret_env resolves the set
	// endpoint_env without failing on the unset secret_env.
	wantEnv, _ := json.Marshal([]string{"ep-from-env", "g-250"})
	if got := getKeyFromPage("agent-env", envGroupTh); got != string(wantEnv) {
		t.Fatalf("env-backed page group key = %#v, want %s", got, wantEnv)
	}
	if got := getKeyFromDetail("agent-env", envGroupTh); got != string(wantEnv) {
		t.Fatalf("env-backed detail group key = %#v, want %s", got, wantEnv)
	}

	// Conflicting endpoints across agent's configs -> returns nil cleanly.
	if got := getKeyFromPage("agent-ambiguous", ambGroupTh); got != nil {
		t.Fatalf("ambiguous group key = %#v, want nil", got)
	}

	// Verify lazy-resident key worker caches configs and hot-reloads on Node.Apply upgrades.
	keyChanLuaV2 := strings.Replace(keyChanLua, "{ only_ep, target.thread_id }", `{ "v2:" .. only_ep, target.thread_id }`, 1)
	if err := node.Apply(t.Context(),
		&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "keychan", Version: "1.0.1", Kind: bcn.KindChannel, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(keyChanLuaV2)}},
			Revision: "2",
		},
		&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "nokeychan", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(noKeyChanLua)}},
			Revision: "1",
		},
		newTestHarness().plugin("codex"),
	); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	wantRunV2, _ := json.Marshal([]string{"v2:ep-1", "g-100"})
	waitForTimeout(t, 5*time.Second, func() bool {
		return getKeyFromPage("agent-running", runGroupTh) == string(wantRunV2)
	})
}

// Verify a supervisor-started starlink plugin with approved fs_read can list(stat=true)
// and read agent workspaces directly.
func TestStarlinkFSReadWorkspaceAccess(t *testing.T) {
	home := testHome(t)
	realHome, err := filepath.EvalSymlinks(home)
	if err != nil {
		t.Fatal(err)
	}
	wsRoot := filepath.Join(realHome, "workspaces")
	agentWS := filepath.Join(wsRoot, "agent-fs")
	if err := os.MkdirAll(agentWS, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agentWS, "hello.txt"), []byte("workspace-body"), 0o600); err != nil {
		t.Fatal(err)
	}

	reported := make(chan map[string]any, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		if err := json.UnmarshalRead(r.Body, &payload); err == nil {
			select {
			case reported <- payload:
			default:
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	const slLua = `
local bcn = require "bcn"
local fs = require "bcn.fs"
local http = require "bcn.http"

bcn.start({
	start = function(opts)
		local entries = fs.list(opts.dir, { stat = true })
		local body = fs.read(opts.dir .. "/hello.txt", { max_bytes = 64 })
		http.request({
			method = "POST",
			url = opts.url,
			body = bcn.json.encode({ count = #entries, name = entries[1].name, size = entries[1].size, body = body }),
		})
	end,
})
`
	sl := grantedStarlink{
		LuaPlugin: &bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "sl-fs", Version: "1.0.0", Kind: bcn.KindStarlink, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(slLua)}},
			Revision: "1",
		},
		grant: starlinkGrant{readRoot: wsRoot},
	}

	cfg := "[[starlink]]\nkind = \"sl-fs\"\ndir = " + jsonString(agentWS) + "\nurl = " + jsonString(srv.URL) + "\n"
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfg)}),
		bcn.WithPlugin(sl),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = node.Close()
	})

	select {
	case got := <-reported:
		if got["count"] != float64(1) || got["name"] != "hello.txt" || got["size"] != float64(14) || got["body"] != "workspace-body" {
			t.Fatalf("starlink fs report = %#v", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for starlink fs report")
	}
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
