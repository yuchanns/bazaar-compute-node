package tests

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	nodeconfig "github.com/yuchanns/bazaar-compute-node/internal/config"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

func repoPath(elem ...string) string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		panic("cannot determine test source path")
	}
	return filepath.Join(append([]string{filepath.Dir(filepath.Dir(file))}, elem...)...)
}

func mustReadSchema(name string) string {
	data, err := os.ReadFile(repoPath("internal", "messages", "testdata", name))
	if err != nil {
		panic(err)
	}
	return string(data)
}

func auditPublisherPlugin() bcn.Plugin {
	const src = `
local bcn = require "bcn"
bcn.start({
	publish = function(name, ctx, payload, occurred_at_ms, err)
		bcn.audit.publish(name, ctx, payload, occurred_at_ms, err)
		return true
	end,
	publish_probe_spoke = function()
		bcn.audit.publish("probe.spoke", nil, {
			items = bcn.json.array({}),
			empty_obj = {},
			n = 7,
		})
		return true
	end,
})
`
	return &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "audit-pub", Version: "1.0.0", Kind: bcn.KindStarlink, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(src)}},
		Revision: "1",
	}
}

var (
	v03SQLite   = mustReadSchema("v03_schema.sql")
	v03Postgres = mustReadSchema("v03_schema_postgres.sql")
	v03MySQL    = mustReadSchema("v03_schema_mysql.sql")
)

// memory is a configuration source kept in memory; refuse makes Save fail.
type memory struct {
	mu       sync.Mutex
	data     []byte
	revision int
	refuse   error
}

func (m *memory) Load(context.Context) ([]byte, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data == nil {
		return nil, "", nil
	}
	return m.data, string(rune('a' + m.revision)), nil
}

func (m *memory) Save(_ context.Context, data []byte, expected string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refuse != nil {
		return "", m.refuse
	}
	current := ""
	if m.data != nil {
		current = string(rune('a' + m.revision))
	}
	if current != expected {
		return "", nodeconfig.ErrConflict
	}
	m.data, m.revision = data, m.revision+1
	return string(rune('a' + m.revision)), nil
}

type fixed struct{ db *sql.DB }

func (f fixed) Resolve(context.Context, map[string]string) (*sql.DB, error) { return f.db, nil }

func startNode(t *testing.T, source *memory, options ...bcn.Option) (string, *bcn.Node, func(fn func(*messages.Store))) {
	t.Helper()
	socket, node, seed, _ := startNodeDB(t, source, options...)
	return socket, node, seed
}

// startNodeDB is startNode that also hands back the node's database.
func startNodeDB(t *testing.T, source *memory, options ...bcn.Option) (string, *bcn.Node, func(fn func(*messages.Store)), *sql.DB) {
	t.Helper()
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	store, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	node, err := bcn.New(append([]bcn.Option{bcn.WithHome(home), bcn.WithConfigSource(source), bcn.WithDatabase(fixed{store}, dialect)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go node.Run(ctx)
	t.Cleanup(func() {
		cancel()
		node.Close()
	})
	socket := ipc.Endpoint(home)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := remote(socket, "agent-configuration", "list"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node did not answer on its socket")
		}
		time.Sleep(20 * time.Millisecond)
	}
	seed := func(fn func(*messages.Store)) {
		tx, err := store.Begin()
		if err != nil {
			t.Fatal(err)
		}
		fn(messages.NewStore(context.Background(), tx, dialect, db.DefaultTables(), actor.Agent(agentIDFor(t, socket)), "agent"))
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	return socket, node, seed, store
}

func agentIDFor(t *testing.T, socket string) string {
	list, err := remote(socket, "agent-configuration", "list")
	if err != nil || len(list.([]any)) == 0 {
		t.Fatalf("no agent to seed: %v %v", list, err)
	}
	return list.([]any)[0].(map[string]any)["id"].(string)
}

func remote(socket, service, method string, args ...any) (any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return ipc.Call(ctx, socket, ipc.Request{Service: service, Method: method, Args: args})
}

func remoteReq(socket string, req ipc.Request) (any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return ipc.Call(ctx, socket, req)
}

var agentValues = map[string]any{
	"name": "kana", "mode": "dangerous_individual", "idle_timeout": 0,
	"channel": []any{map[string]any{"kind": "telegram"}},
	"harness": []any{map[string]any{"kind": "claudecode", "model": "opus"}},
}

func TestAgentsAreConfiguredThroughTheSocket(t *testing.T) {
	source := &memory{}
	socket, _, _ := startNode(t, source,
		bcn.WithPlugin((&testChannel{prepared: map[string]map[any]any{}}).plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)

	added, err := remote(socket, "agent-configuration", "add", agentValues)
	if err != nil {
		t.Fatal(err)
	}
	id := added.(map[string]any)["id"].(string)
	if _, err := remote(socket, "agent-configuration", "add", agentValues); err == nil || !strings.Contains(err.Error(), "agents.name values must be unique") {
		t.Fatalf("duplicate name: %v", err)
	}
	list, _ := remote(socket, "agent-configuration", "list")
	if got := list.([]any); len(got) != 1 || got[0].(map[string]any)["name"] != "kana" {
		t.Fatalf("list = %v", list)
	}
	saved, err := nodeconfig.Parse(source.data)
	if err != nil || len(saved.Agents) != 1 || saved.Agents[0].ID != id || saved.Agents[0].Harness[0]["model"] != "opus" {
		t.Fatalf("saved %+v %v", saved, err)
	}

	edited := map[string]any{}
	for k, v := range agentValues {
		edited[k] = v
	}
	edited["name"] = "arima"
	if _, err := remote(socket, "agent-configuration", "edit", "kana", edited); err != nil {
		t.Fatal(err)
	}
	source.refuse = errors.New("read-only source")
	if _, err := remote(socket, "agent-configuration", "remove", "arima"); err == nil || !strings.Contains(err.Error(), "read-only source") {
		t.Fatalf("refused save: %v", err)
	}
	list, _ = remote(socket, "agent-configuration", "list")
	if got := list.([]any); len(got) != 1 || got[0].(map[string]any)["name"] != "arima" {
		t.Fatalf("a refused change was applied: %v", list)
	}
	source.refuse = nil
	if _, err := remote(socket, "agent-configuration", "remove", "arima"); err != nil {
		t.Fatal(err)
	}
	if list, _ = remote(socket, "agent-configuration", "list"); len(list.([]any)) != 0 {
		t.Fatalf("after remove: %v", list)
	}
}

func TestContactsAreReviewedThroughTheSocket(t *testing.T) {
	socket, _, seed := startNode(t, &memory{},
		bcn.WithPlugin((&testChannel{prepared: map[string]map[any]any{}}).plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)
	if _, err := remote(socket, "agent-configuration", "add", agentValues); err != nil {
		t.Fatal(err)
	}
	var thread string
	seed(func(s *messages.Store) {
		r, err := s.RecordInbound(messages.Message{
			Direction: messages.Inbound, MessageID: "m1", ThreadID: "t1", ChannelSessionID: "c1", Target: "dm:c1",
			Body: "hello", MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
			ProviderThreadID: strp("telegram:bot:1:0"), ProviderMessageID: strp("1"), ReceivedAtMs: intp(1),
			NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": "human"},
		}, 1, messages.ReviewPending)
		if err != nil {
			t.Fatal(err)
		}
		thread = r.Thread.ID
	})
	id := agentIDFor(t, socket)
	pending, err := remote(socket, "collaboration", "pending_contacts", id)
	if err != nil || len(pending.([]any)) != 1 || pending.([]any)[0].(map[string]any)["thread_id"] != thread {
		t.Fatalf("pending = %v %v", pending, err)
	}
	if review, err := remote(socket, "collaboration", "review_contact", thread, "approved"); err != nil || review != "approved" {
		t.Fatalf("review = %v %v", review, err)
	}
	if pending, err = remote(socket, "collaboration", "pending_contacts", id); err != nil || len(pending.([]any)) != 0 {
		t.Fatalf("still pending: %v %v", pending, err)
	}
	if _, err := remote(socket, "collaboration", "review_contact", "no-such-thread", "approved"); err == nil {
		t.Fatal("reviewed a conversation nobody owns")
	}
	if _, err := remote(socket, "collaboration", "set_setting", id, "review.reply", "稍等"); err != nil {
		t.Fatal(err)
	}
	if v, err := remote(socket, "collaboration", "setting", id, "review.reply"); err != nil || v != "稍等" {
		t.Fatalf("setting = %v %v", v, err)
	}
}

func TestRemoteKwargsIntegerOptionsAndEditRevision(t *testing.T) {
	source := &memory{}
	socket, _, seed := startNode(t, source,
		bcn.WithPlugin((&testChannel{prepared: map[string]map[any]any{}}).plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
		bcn.WithPlugin(newTestHarness().plugin("codex")),
	)

	const bigInt int64 = 9007199254740993 // 2^53 + 1: loses precision if decoded as float64
	withInts := map[string]any{
		"name": "kana", "mode": "dangerous_individual", "idle_timeout": int64(0),
		"channel": []any{map[string]any{"kind": "telegram", "poll_interval": int64(15)}},
		"harness": []any{map[string]any{
			"kind": "claudecode", "model": "opus", "max_tokens": int64(4096), "large_id": bigInt,
			"tags": []any{}, "env": map[string]any{},
		}},
	}
	if _, err := remoteReq(socket, ipc.Request{
		Service: "agent-configuration", Method: "add",
		Kwargs: map[string]any{"values": withInts},
	}); err != nil {
		t.Fatalf("keyword add: %v", err)
	}

	// Verify integer provider options and empty arrays vs empty maps survive IPC -> Lua -> TOML.
	saved, err := nodeconfig.Parse(source.data)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := saved.Agents[0].Harness[0]["max_tokens"].(int64); !ok || got != 4096 {
		t.Fatalf("max_tokens = %#v (%T), want int64(4096)", saved.Agents[0].Harness[0]["max_tokens"], saved.Agents[0].Harness[0]["max_tokens"])
	}
	if got, ok := saved.Agents[0].Harness[0]["large_id"].(int64); !ok || got != bigInt {
		t.Fatalf("large_id = %#v (%T), want int64(%d)", saved.Agents[0].Harness[0]["large_id"], saved.Agents[0].Harness[0]["large_id"], bigInt)
	}
	if tags, ok := saved.Agents[0].Harness[0]["tags"].([]any); !ok || len(tags) != 0 {
		t.Fatalf("tags in TOML = %#v (%T), want empty []any", saved.Agents[0].Harness[0]["tags"], saved.Agents[0].Harness[0]["tags"])
	}
	if env, ok := saved.Agents[0].Harness[0]["env"].(map[string]any); !ok || len(env) != 0 {
		t.Fatalf("env in TOML = %#v (%T), want empty map[string]any", saved.Agents[0].Harness[0]["env"], saved.Agents[0].Harness[0]["env"])
	}
	listed, err := remote(socket, "agent-configuration", "list")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	listedHarness := listed.([]any)[0].(map[string]any)["harness"].([]any)[0].(map[string]any)
	if tags, ok := listedHarness["tags"].([]any); !ok || len(tags) != 0 {
		t.Fatalf("tags in list = %#v (%T), want empty []any", listedHarness["tags"], listedHarness["tags"])
	}
	if env, ok := listedHarness["env"].(map[string]any); !ok || len(env) != 0 {
		t.Fatalf("env in list = %#v (%T), want empty map[string]any", listedHarness["env"], listedHarness["env"])
	}

	// Verify expected_revision rejects stale snapshot edits and accepts current revision.
	_, rev1, err := source.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	firstEdit := map[string]any{}
	for k, v := range withInts {
		firstEdit[k] = v
	}
	firstEdit["name"] = "arima"
	if _, err := remoteReq(socket, ipc.Request{
		Service: "agent-configuration", Method: "edit",
		Args:   []any{"kana", firstEdit},
		Kwargs: map[string]any{"expected_revision": rev1},
	}); err != nil {
		t.Fatalf("edit with matching revision: %v", err)
	}
	staleEdit := map[string]any{}
	for k, v := range withInts {
		staleEdit[k] = v
	}
	staleEdit["name"] = "stale-name"
	if _, err := remoteReq(socket, ipc.Request{
		Service: "agent-configuration", Method: "edit",
		Args:   []any{"arima", staleEdit},
		Kwargs: map[string]any{"expected_revision": rev1},
	}); err == nil || !strings.Contains(err.Error(), "source changed") {
		t.Fatalf("stale edit error = %v, want conflict", err)
	}
	saved, err = nodeconfig.Parse(source.data)
	if err != nil || saved.Agents[0].Name != "arima" {
		t.Fatalf("stale edit overwrote config: %+v %v", saved, err)
	}
	if got, ok := saved.Agents[0].Harness[0]["large_id"].(int64); !ok || got != bigInt {
		t.Fatalf("large_id after edit = %#v (%T), want int64(%d)", saved.Agents[0].Harness[0]["large_id"], saved.Agents[0].Harness[0]["large_id"], bigInt)
	}
	if tags, ok := saved.Agents[0].Harness[0]["tags"].([]any); !ok || len(tags) != 0 {
		t.Fatalf("tags after edit = %#v (%T), want empty []any", saved.Agents[0].Harness[0]["tags"], saved.Agents[0].Harness[0]["tags"])
	}
	if env, ok := saved.Agents[0].Harness[0]["env"].(map[string]any); !ok || len(env) != 0 {
		t.Fatalf("env after edit = %#v (%T), want empty map[string]any", saved.Agents[0].Harness[0]["env"], saved.Agents[0].Harness[0]["env"])
	}

	// Reject non-numeric idle_timeout over IPC instead of silently zeroing it.
	badTimeout := map[string]any{}
	for k, v := range withInts {
		badTimeout[k] = v
	}
	badTimeout["name"] = "arima"
	badTimeout["idle_timeout"] = "30s"
	if _, err := remoteReq(socket, ipc.Request{
		Service: "agent-configuration", Method: "edit",
		Args: []any{"arima", badTimeout},
	}); err == nil || !strings.Contains(err.Error(), "idle_timeout must be a number") {
		t.Fatalf("non-numeric idle_timeout edit err = %v", err)
	}

	// Verify concurrent agent additions and listing never observe nil/uninitialized metadata.
	var listWG sync.WaitGroup
	listErrs := make(chan error, 10)
	for range 8 {
		listWG.Add(1)
		go func() {
			defer listWG.Done()
			res, err := remote(socket, "agent-configuration", "list")
			if err != nil {
				listErrs <- err
				return
			}
			items, ok := res.([]any)
			if !ok {
				listErrs <- errors.New("list did not return array")
				return
			}
			for _, item := range items {
				m, ok := item.(map[string]any)
				if !ok || m["id"] == "" || m["name"] == "" {
					listErrs <- errors.New("list observed incomplete agent entry")
					return
				}
			}
		}()
	}
	second := map[string]any{
		"name": "ruby", "mode": "session", "idle_timeout": int64(10),
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", second); err != nil {
		t.Fatalf("concurrent add ruby: %v", err)
	}
	listWG.Wait()
	close(listErrs)
	for err := range listErrs {
		t.Fatalf("concurrent list error: %v", err)
	}

	// Verify mixed positional + keyword args and keyword-only calls on collaboration remotes.
	var thread string
	seed(func(s *messages.Store) {
		r, err := s.RecordInbound(messages.Message{
			Direction: messages.Inbound, MessageID: "m-kw", ThreadID: "t-kw", ChannelSessionID: "c-kw", Target: "dm:c-kw",
			Body: "hello", MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
			ProviderThreadID: strp("telegram:bot:kw:0"), ProviderMessageID: strp("kw1"), ReceivedAtMs: intp(1),
			NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": "human"},
		}, 1, messages.ReviewPending)
		if err != nil {
			t.Fatal(err)
		}
		thread = r.Thread.ID
	})
	id := agentIDFor(t, socket)
	if review, err := remoteReq(socket, ipc.Request{
		Service: "collaboration", Method: "review_contact",
		Args:   []any{thread},
		Kwargs: map[string]any{"decision": "approved"},
	}); err != nil || review != "approved" {
		t.Fatalf("mixed kwargs review_contact = %v, %v", review, err)
	}
	if _, err := remoteReq(socket, ipc.Request{
		Service: "collaboration", Method: "set_setting",
		Kwargs: map[string]any{"agent_id": id, "key": "review.reply", "value": "kwarg-val"},
	}); err != nil {
		t.Fatalf("keyword-only set_setting = %v", err)
	}
	if got, err := remoteReq(socket, ipc.Request{
		Service: "collaboration", Method: "setting",
		Kwargs: map[string]any{"agent_id": id, "key": "review.reply"},
	}); err != nil || got != "kwarg-val" {
		t.Fatalf("keyword-only setting = %v, %v", got, err)
	}
	if _, err := remoteReq(socket, ipc.Request{
		Service: "collaboration", Method: "setting",
		Args:   []any{id},
		Kwargs: map[string]any{"agent_id": id, "key": "review.reply"},
	}); err == nil || !strings.Contains(err.Error(), "multiple values") {
		t.Fatalf("duplicate positional+kwarg error = %v", err)
	}
}

func TestActivityAgentsEmptyMapAndStructuredRemoteErrors(t *testing.T) {
	ch := newBCCTestChannel("bot-empty-act")
	h := newTestHarness()
	socket, _, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)

	// With zero configured agents, agent-activity.agents must encode as JSON object {} (map[string]any), never [].
	res, err := remote(socket, "agent-activity", "agents")
	if err != nil {
		t.Fatalf("agent-activity.agents (empty): %v", err)
	}
	agentsMap, ok := res.(map[string]any)
	if !ok || len(agentsMap) != 0 {
		t.Fatalf("agent-activity.agents (empty) = %#v (%T), want empty map[string]any", res, res)
	}

	// Add an agent with no active channels/harnesses/turns and verify array fields stay JSON arrays [].
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "empty-arrays-bot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatalf("add agent: %v", err)
	}
	id := agentIDFor(t, socket)
	res, err = remote(socket, "agent-activity", "agents")
	if err != nil {
		t.Fatalf("agent-activity.agents (populated): %v", err)
	}
	agentsMap, ok = res.(map[string]any)
	if !ok {
		t.Fatalf("agent-activity.agents = %#v (%T), want map[string]any", res, res)
	}
	snap, ok := agentsMap[id].(map[string]any)
	if !ok {
		t.Fatalf("missing snapshot for %s in %#v", id, agentsMap)
	}
	for _, field := range []string{"turns", "channels", "runtimes"} {
		if _, isSlice := snap[field].([]any); !isSlice {
			t.Fatalf("activity snapshot.%s = %#v (%T), want []any", field, snap[field], snap[field])
		}
	}

	// Empty pending_contacts must remain a JSON array []any, not {}.
	pending, err := remote(socket, "collaboration", "pending_contacts", id)
	if err != nil {
		t.Fatalf("pending_contacts: %v", err)
	}
	if list, ok := pending.([]any); !ok || len(list) != 0 {
		t.Fatalf("pending_contacts = %#v (%T), want empty []any", pending, pending)
	}

	// Supervisor remote errors must preserve structured error codes in ipc.RemoteError.Type.
	_, err = remote(socket, "agent-configuration", "remove", "does-not-exist")
	var remErr *ipc.RemoteError
	if !errors.As(err, &remErr) || remErr.Type != "CONFIG_ERROR" {
		t.Fatalf("remove nonexistent err = %#v, want RemoteError{Type: CONFIG_ERROR}", err)
	}
	_, err = remote(socket, "collaboration", "review_contact", "does-not-exist", "approved")
	if !errors.As(err, &remErr) || remErr.Type != "NOT_FOUND" {
		t.Fatalf("review nonexistent err = %#v, want RemoteError{Type: NOT_FOUND}", err)
	}
	_, err = remote(socket, "conversation", "conversations", 12345)
	if !errors.As(err, &remErr) || remErr.Type != "INVALID_ARGUMENTS" {
		t.Fatalf("invalid conversation.conversations err = %#v, want RemoteError{Type: INVALID_ARGUMENTS}", err)
	}
}

func TestMessagesAndReminderIPCRequestsPreserveEmptyArrays(t *testing.T) {
	ch := newBCCTestChannel("bot-ipc-arrays")
	h := newTestHarness()
	socket, _, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name":    "ipc-empty-arrays",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatalf("add agent: %v", err)
	}
	id := agentIDFor(t, socket)
	waitFor(t, ch.ready)
	if _, err := peerCall(t, ch.peerRef(), ".agent."+id, "bind_session", "agent:"+id, map[string]any{
		"session_id": "sess-empty-arrays",
		"capability": "cap-empty-arrays",
	}); err != nil {
		t.Fatalf("bind_session: %v", err)
	}

	req := func(resource, command string, extra map[string]any) map[string]any {
		t.Helper()
		payload := map[string]any{
			"kind":               "command",
			"resource":           resource,
			"command":            command,
			"agent_id":           id,
			"actor_id":           id,
			"runtime_session_id": "sess-empty-arrays",
			"session_capability": "cap-empty-arrays",
		}
		for k, v := range extra {
			payload[k] = v
		}
		svc := "messages"
		if resource == "reminder" {
			svc = "reminder"
		}
		res, err := remote(socket, svc, "request", payload)
		if err != nil {
			t.Fatalf("%s.%s IPC error: %v", resource, command, err)
		}
		env, ok := res.(map[string]any)
		if !ok || env["ok"] != true {
			t.Fatalf("%s.%s response = %#v, want ok=true", resource, command, res)
		}
		body, ok := env["result"].(map[string]any)
		if !ok {
			t.Fatalf("%s.%s result = %#v (%T), want object", resource, command, env["result"], env["result"])
		}
		return body
	}

	assertEmptyArray := func(label string, v any) {
		t.Helper()
		list, ok := v.([]any)
		if !ok || len(list) != 0 {
			t.Fatalf("%s = %#v (%T), want empty []any", label, v, v)
		}
	}

	checkRes := req("message", "check", nil)
	assertEmptyArray("message.check.messages", checkRes["messages"])
	assertEmptyArray("message.check.referenced_messages", checkRes["referenced_messages"])

	inboxRes := req("inbox", "check", nil)
	assertEmptyArray("inbox.check.targets", inboxRes["targets"])

	searchRes := req("message", "search", map[string]any{"query": "nothing-matches"})
	assertEmptyArray("message.search.messages", searchRes["messages"])

	remRes := req("reminder", "list", nil)
	assertEmptyArray("reminder.list.reminders", remRes["reminders"])
}

func TestNodeStartIgnoresHostWorkingDirectoryOSFS(t *testing.T) {
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	runCase := func(t *testing.T, afterChdir func(t *testing.T, cwd string)) {
		t.Helper()
		cwd := t.TempDir()

		home, err := os.MkdirTemp("", "bcn-osfs-")
		if err != nil {
			t.Fatalf("MkdirTemp: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(home) })

		if err := os.Chdir(cwd); err != nil {
			t.Fatalf("Chdir(%q): %v", cwd, err)
		}
		defer func() {
			_ = os.Chmod(cwd, 0o700)
			_ = os.Chdir(origWD)
		}()
		afterChdir(t, cwd)

		node, err := bcn.New(bcn.WithHome(home), bcn.WithConfigSource(&memory{}))
		if err != nil {
			t.Fatalf("bcn.New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- node.Run(ctx) }()

		socket := ipc.Endpoint(home)
		deadline := time.Now().Add(15 * time.Second)
		for {
			if _, rpcErr := remote(socket, "agent-configuration", "list"); rpcErr == nil {
				break
			}
			select {
			case err := <-done:
				t.Fatalf("node exited before ready: %v", err)
			default:
			}
			if time.Now().After(deadline) {
				cancel()
				_ = node.Close()
				<-done
				t.Fatal("timed out waiting for node IPC ready")
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		_ = node.Close()
		if err := <-done; err != nil {
			t.Fatalf("node.Run shutdown error: %v", err)
		}
	}

	t.Run("service_is_regular_file", func(t *testing.T) {
		runCase(t, func(t *testing.T, cwd string) {
			if err := os.WriteFile(filepath.Join(cwd, "service"), []byte("not a directory"), 0o600); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("shadowing_lualib_and_service_files", func(t *testing.T) {
		runCase(t, func(t *testing.T, cwd string) {
			if err := os.MkdirAll(filepath.Join(cwd, "lualib"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(cwd, "service"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(cwd, "lualib", "loader.lua"), []byte(`error("cwd loader.lua leaked")`), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(cwd, "service", "bcn.lua"), []byte(`error("cwd bcn.lua leaked")`), 0o600); err != nil {
				t.Fatal(err)
			}
		})
	})

	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		t.Run("unreadable_lualib_dir", func(t *testing.T) {
			runCase(t, func(t *testing.T, cwd string) {
				lualib := filepath.Join(cwd, "lualib")
				if err := os.MkdirAll(lualib, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(lualib, 0o000); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(lualib, 0o700) })
			})
		})

		t.Run("unreadable_cwd", func(t *testing.T) {
			runCase(t, func(t *testing.T, cwd string) {
				if err := os.Chmod(cwd, 0o000); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(cwd, 0o700) })
			})
		})
	}
}

func strp(s string) *string { return &s }
func intp(i int64) *int64   { return &i }
