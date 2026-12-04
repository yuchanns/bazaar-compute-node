package bcn

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

// syncTestChannel is a Go channel plugin exercising DeliverInbound, gated attachment
// downloads, and startup/shutdown readiness semantics.
type syncTestChannel struct {
	mu               sync.Mutex
	botID            string
	peer             Peer
	instance         Instance
	onConnect        func(peer Peer, inst Instance)
	downloadGate     chan struct{}
	downloadStarted  chan struct{}
	downloadOnce     sync.Once
	prepared         map[string]map[any]any
	sentBodies       []string
	nextOutID        int
}

func newSyncTestChannel(botID string) *syncTestChannel {
	return &syncTestChannel{
		botID:    botID,
		prepared: map[string]map[any]any{},
	}
}

func (c *syncTestChannel) plugin(name string) Plugin {
	return &GoPlugin{
		Name: name, Kind: KindChannel, Revision: "1",
		New: func(ctx context.Context, instance Instance, peer Peer) (Handler, error) {
			c.mu.Lock()
			c.peer, c.instance = peer, instance
			c.mu.Unlock()
			return c, nil
		},
	}
}

func (c *syncTestChannel) Close() error { return nil }

func (c *syncTestChannel) peerInfo() (Peer, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer, c.instance.Agent
}

func (c *syncTestChannel) ready() bool {
	peer, agent := c.peerInfo()
	return peer != nil && agent != ""
}

func (c *syncTestChannel) Call(ctx context.Context, command string, args []any) ([]any, error) {
	switch command {
	case "connect":
		c.mu.Lock()
		hook := c.onConnect
		peer, inst := c.peer, c.instance
		c.mu.Unlock()
		if hook != nil {
			hook(peer, inst)
		}
		return []any{map[string]any{"id": c.botID, "name": "Sync Bot " + c.botID}}, nil
	case "attachment":
		c.mu.Lock()
		gate := c.downloadGate
		started := c.downloadStarted
		ws := c.instance.Workspace
		c.mu.Unlock()
		if started != nil {
			c.downloadOnce.Do(func() { close(started) })
		}
		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		opts := args[1].(map[any]any)
		rel := filepath.Join("attachments", opts["attachment_id"].(string)+".txt")
		if err := os.MkdirAll(filepath.Join(ws, "attachments"), 0o700); err != nil {
			return nil, err
		}
		payload := fmt.Sprint(args[0])
		if err := os.WriteFile(filepath.Join(ws, rel), []byte(payload), 0o600); err != nil {
			return nil, err
		}
		return []any{map[string]any{"relative_path": filepath.ToSlash(rel), "size_bytes": int64(len(payload))}}, nil
	case "prepare_send":
		c.mu.Lock()
		defer c.mu.Unlock()
		req := args[0].(map[any]any)
		id := fmt.Sprintf("send-%d", len(c.prepared)+1)
		c.prepared[id] = req
		return []any{id, []any{map[string]any{"kind": "message", "message": req}}}, nil
	case "send_part":
		c.mu.Lock()
		defer c.mu.Unlock()
		req := c.prepared[args[0].(string)]
		c.nextOutID++
		c.sentBodies = append(c.sentBodies, req["body"].(string))
		return []any{map[string]any{"status": "confirmed", "provider_message_id": fmt.Sprintf("out-%d", c.nextOutID)}}, nil
	case "release":
		c.mu.Lock()
		delete(c.prepared, args[0].(string))
		c.mu.Unlock()
		return nil, nil
	case "reviewed":
		return nil, nil
	}
	return nil, fmt.Errorf("syncTestChannel: unknown command %s", command)
}

func assertUUIDv7String(t *testing.T, s string) {
	t.Helper()
	u, err := uuid.Parse(s)
	if err != nil {
		t.Fatalf("seq %q is not a valid UUID: %v", s, err)
	}
	if u[6]>>4 != 7 || u[8]>>6 != 2 {
		t.Fatalf("seq %q is not RFC 9562 UUIDv7 (ver=%d var=%d)", s, u[6]>>4, u[8]>>6)
	}
}

type toggleResolver struct {
	db   *sql.DB
	fail atomic.Bool
}

func (r *toggleResolver) Resolve(context.Context, map[string]string) (*sql.DB, error) {
	if r.fail.Load() {
		return nil, errors.New("injected database failure")
	}
	return r.db, nil
}

func TestDeliverInboundReceiptDedupFailureAndDetachedPostCommit(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	resolver := &toggleResolver{db: storeDB}

	ch := newSyncTestChannel("bot-sync")
	ch.downloadGate = make(chan struct{})
	ch.downloadStarted = make(chan struct{})

	turnGate := make(chan struct{})
	turnEntered := make(chan struct{})
	var turnOnce sync.Once
	h := newTestHarness()
	h.onStartTurn = func(h *testHarness, inst Instance, peer Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		turnOnce.Do(func() { close(turnEntered) })
		go func() {
			<-turnGate
			sid, _ := session["id"].(string)
			tid, _ := turn["id"].(string)
			pt, _ := session["provider_thread_id"].(string)
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": inst.Plugin,
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{"type": "completed", "event_name": "test.turn.completed"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return map[string]any{"ok": true}, nil
	}

	// Capture startup readiness semantics inside connect:
	// - sync DeliverInbound MUST return CHANNEL_NOT_READY (never silently buffer).
	// - async peer.Send MUST still buffer and commit once connect completes.
	var earlySyncErr error
	earlyChecked := make(chan struct{})
	ch.onConnect = func(peer Peer, inst Instance) {
		defer close(earlyChecked)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, earlySyncErr = DeliverInbound(ctx, peer, inst.Agent, map[string]any{
			"id": "m-early-sync", "provider_message_id": "pm-early-sync",
			"channel_session_id": "cs-sync", "thread_id": "cs-sync",
			"target":   map[string]any{"kind": "dm", "thread_id": "dm:sync"},
			"sender":   map[string]any{"id": "u1", "name": "alice", "kind": "human"},
			"body":     "should fail while starting",
			"metadata": map[string]any{"review": "approved"},
		})
		_ = peer.Send(".agent."+inst.Agent, "inbound", map[string]any{
			"id": "m-early-async", "provider_message_id": "pm-early-async",
			"channel_session_id": "cs-early-async", "thread_id": "cs-early-async",
			"target":   map[string]any{"kind": "dm", "thread_id": "dm:early-async"},
			"sender":   map[string]any{"id": "u0", "name": "early", "kind": "human"},
			"body":     "buffered async message",
			"metadata": map[string]any{"review": "approved"},
		})
	}

	home, err := os.MkdirTemp("", "bcn-sync-inbound")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	node, err := New(
		WithHome(home),
		WithConfigSource(&memory{}),
		WithDatabase(resolver, dialect),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	nodeCtx, nodeCancel := context.WithCancel(context.Background())
	go node.Run(nodeCtx)
	t.Cleanup(func() {
		select {
		case <-ch.downloadGate:
		default:
			close(ch.downloadGate)
		}
		select {
		case <-turnGate:
		default:
			close(turnGate)
		}
		nodeCancel()
		_ = node.Close()
	})
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name":    "Ada",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	agentID := agentIDFor(t, socket)
	waitFor(t, ch.ready)
	<-earlyChecked

	var earlyInboundErr *InboundError
	if !errors.As(earlySyncErr, &earlyInboundErr) || earlyInboundErr.Code != ErrCodeChannelNotReady {
		t.Fatalf("sync inbound during connect = %v, want InboundError(%s)", earlySyncErr, ErrCodeChannelNotReady)
	}
	// Wait until the startup-buffered async message commits and flushes completely.
	waitFor(t, func() bool {
		var count int
		_ = storeDB.QueryRow(dialect.Rebind(`SELECT COUNT(*) FROM messages WHERE agent_id = ? AND provider_message_id = ?`),
			agentID, "pm-early-async").Scan(&count)
		return count == 1
	})

	peer, _ := ch.peerInfo()

	// Wait briefly until startup buffer flush finishes if still draining.
	var r1 InboundReceipt
	baseMsg := func(id, pmID, body string) map[string]any {
		return map[string]any{
			"id": id, "provider_message_id": pmID,
			"channel_session_id": "cs-sync", "thread_id": "cs-sync",
			"target":              map[string]any{"kind": "dm", "thread_id": "dm:sync"},
			"target_presentation": map[string]any{"handle": "alice"},
			"sender":              map[string]any{"id": "u1", "name": "alice", "kind": "human"},
			"body":                body,
			"attachments":         []any{map[string]any{"name": "spec.txt", "ref": "attachment-payload"}},
			"metadata":            map[string]any{"review": "approved"},
		}
	}

	// 1. Committed receipt returns immediately BEFORE blocked attachment download or model turn,
	//    and the persisted row is immediately queryable in the primary DB.
	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	for {
		r1, err = DeliverInbound(callCtx, peer, agentID, baseMsg("m-sync-1", "pm-sync-1", "hello sync"))
		var ie *InboundError
		if errors.As(err, &ie) && ie.Code == ErrCodeChannelNotReady {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		break
	}
	callCancel() // Caller disconnects immediately after getting receipt!
	if err != nil {
		t.Fatalf("DeliverInbound failed: %v", err)
	}
	if r1.MessageID != "m-sync-1" || !r1.Created || r1.ThreadID == "" || r1.ChannelSessionID == "" {
		t.Fatalf("unexpected receipt: %+v", r1)
	}
	assertUUIDv7String(t, r1.Seq)

	// Immediately query the primary DB: the committed row and downloading attachment must exist.
	var gotBody, gotSeq, gotAttState string
	if err := storeDB.QueryRow(dialect.Rebind(`SELECT body, seq FROM messages WHERE message_id = ?`), r1.MessageID).Scan(&gotBody, &gotSeq); err != nil {
		t.Fatalf("committed message not immediately readable in primary DB: %v", err)
	}
	if gotBody != "hello sync" || gotSeq != r1.Seq {
		t.Fatalf("DB row = (%q, %q), receipt = (%q)", gotBody, gotSeq, r1.Seq)
	}
	if err := storeDB.QueryRow(dialect.Rebind(`SELECT state FROM inbound_attachments WHERE message_id = ?`), r1.MessageID).Scan(&gotAttState); err != nil || gotAttState != "downloading" {
		t.Fatalf("attachment state right after receipt = %q, %v; want downloading", gotAttState, err)
	}

	// 2. Duplicate provider message / retry after lost receipt returns the exact original ID
	//    with Created=false (even if caller generated a different candidate id).
	rDup, err := DeliverInbound(context.Background(), peer, agentID, baseMsg("m-sync-1-retry", "pm-sync-1", "hello sync"))
	if err != nil {
		t.Fatalf("duplicate DeliverInbound failed: %v", err)
	}
	if rDup.MessageID != r1.MessageID || rDup.Seq != r1.Seq || rDup.Created {
		t.Fatalf("duplicate receipt = %+v, want MessageID=%q Seq=%q Created=false", rDup, r1.MessageID, r1.Seq)
	}

	// 3. Invalid inbound returns INVALID_INBOUND without writing.
	_, err = DeliverInbound(context.Background(), peer, agentID, map[string]any{"id": "missing-fields"})
	var ie *InboundError
	if !errors.As(err, &ie) || ie.Code != ErrCodeInvalidInbound {
		t.Fatalf("invalid inbound = %v, want %s", err, ErrCodeInvalidInbound)
	}

	// 4. Injected DB / transaction failures return recognizable *InboundError (never false success).
	// 4a. Transaction rollback error (non-existent reply_to_message_id fails inside tx).
	badReply := baseMsg("m-bad-reply", "pm-bad-reply", "bad reply")
	badReply["reply_to_message_id"] = "does-not-exist"
	badReply["attachments"] = []any{}
	if _, err := DeliverInbound(context.Background(), peer, agentID, badReply); !errors.As(err, &ie) {
		t.Fatalf("tx failure = %v, want *InboundError", err)
	}
	var badCount int
	if err := storeDB.QueryRow(dialect.Rebind(`SELECT COUNT(*) FROM messages WHERE message_id = ?`), "m-bad-reply").Scan(&badCount); err != nil || badCount != 0 {
		t.Fatalf("failed tx persisted %d rows (err=%v)", badCount, err)
	}

	// 4b. Resolver / DB connectivity failure.
	resolver.fail.Store(true)
	_, err = DeliverInbound(context.Background(), peer, agentID, baseMsg("m-db-down", "pm-db-down", "db down"))
	resolver.fail.Store(false)
	if !errors.As(err, &ie) {
		t.Fatalf("DB failure = %v, want *InboundError", err)
	}

	// 5. Detached post-commit attachment download and model execution still complete after
	//    the caller canceled its context right after receipt.
	select {
	case <-ch.downloadStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("detached attachment download did not start")
	}
	close(ch.downloadGate)
	select {
	case <-turnEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("detached model turn did not start after download completed")
	}
	close(turnGate)
	waitFor(t, func() bool {
		var st string
		_ = storeDB.QueryRow(dialect.Rebind(`SELECT state FROM inbound_attachments WHERE message_id = ?`), r1.MessageID).Scan(&st)
		return st == "ready" && h.turnsFinished() >= 1
	})

	// 6. After channel/node shutdown, DeliverInbound returns an error (never claims committed).
	nodeCancel()
	_ = node.Close()
	if _, err := DeliverInbound(context.Background(), peer, agentID, baseMsg("m-after-stop", "pm-after-stop", "stopped")); err == nil {
		t.Fatal("DeliverInbound succeeded after node shutdown")
	}
}

func TestTwoNodesConcurrentDifferentThreads(t *testing.T) {
	// Two independent bcn.Node instances sharing the same database (SQLite locally,
	// PostgreSQL and MySQL in CI) concurrently write to different threads without
	// shared MAX(seq)+1 contention, each maintaining strictly monotonic UUIDv7 seqs
	// and independent unread progress.
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})

	startPeerNode := func(name string) (*syncTestChannel, string) {
		home, err := os.MkdirTemp("", "bcn-two-"+name)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(home) })
		ch := newSyncTestChannel("bot-" + name)
		h := newTestHarness()
		node, err := New(
			WithHome(home),
			WithConfigSource(&memory{}),
			WithDatabase(fixed{storeDB}, dialect),
			WithPlugin(ch.plugin("telegram")),
			WithPlugin(h.plugin("codex")),
		)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go node.Run(ctx)
		t.Cleanup(func() {
			cancel()
			_ = node.Close()
		})
		socket := ipc.Endpoint(home)
		waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })
		if _, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name":    "Agent-" + name,
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}); err != nil {
			t.Fatal(err)
		}
		id := agentIDFor(t, socket)
		waitFor(t, ch.ready)
		return ch, id
	}

	chA, agentA := startPeerNode("a")
	chB, agentB := startPeerNode("b")

	const perThread = 12
	type result struct {
		receipts []InboundReceipt
		err      error
	}
	resA := make(chan result, 1)
	resB := make(chan result, 1)

	deliverMany := func(ch *syncTestChannel, agentID, tag string, out chan<- result) {
		peer, _ := ch.peerInfo()
		receipts := make([]InboundReceipt, 0, perThread)
		for i := range perThread {
			msg := map[string]any{
				"id":                  fmt.Sprintf("msg-%s-%d", tag, i),
				"provider_message_id": fmt.Sprintf("pm-%s-%d", tag, i),
				"channel_session_id":  "cs-" + tag,
				"thread_id":           "thread-" + tag,
				"target":              map[string]any{"kind": "dm", "thread_id": "dm:" + tag},
				"sender":              map[string]any{"id": "u-" + tag, "name": "user-" + tag, "kind": "human"},
				"body":                fmt.Sprintf("payload %s %d", tag, i),
				"metadata":            map[string]any{"review": "approved"},
			}
			r, err := DeliverInbound(context.Background(), peer, agentID, msg)
			if err != nil {
				out <- result{err: fmt.Errorf("%s[%d]: %w", tag, i, err)}
				return
			}
			receipts = append(receipts, r)
		}
		out <- result{receipts: receipts}
	}

	go deliverMany(chA, agentA, "a", resA)
	go deliverMany(chB, agentB, "b", resB)

	a := <-resA
	b := <-resB
	if a.err != nil {
		t.Fatalf("node A concurrent writes failed: %v", a.err)
	}
	if b.err != nil {
		t.Fatalf("node B concurrent writes failed: %v", b.err)
	}

	seenSeq := map[string]bool{}
	for label, list := range map[string][]InboundReceipt{"A": a.receipts, "B": b.receipts} {
		for i, r := range list {
			assertUUIDv7String(t, r.Seq)
			if seenSeq[r.Seq] {
				t.Fatalf("duplicate seq %q across threads", r.Seq)
			}
			seenSeq[r.Seq] = true
			if i > 0 && r.Seq <= list[i-1].Seq {
				t.Fatalf("thread %s seq[%d]=%q <= seq[%d]=%q", label, i, r.Seq, i-1, list[i-1].Seq)
			}
		}
	}

	// Verify independent unread progress: draining thread A must not move thread B's cursor.
	checkUnread := func(agentID, threadID string, want int64) {
		t.Helper()
		tx, err := storeDB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		st := messages.NewStore(context.Background(), tx, dialect, actor.Agent(agentID), "Agent")
		th := actor.Thread(threadID)
		summary, err := st.ReadUnreadSummary(&th, 50)
		if err != nil || summary.Total != want {
			t.Fatalf("unread(%s) = %d (err=%v), want %d", agentID, summary.Total, err, want)
		}
	}

	threadA := a.receipts[0].ThreadID
	threadB := b.receipts[0].ThreadID
	checkUnread(agentA, threadA, perThread)
	checkUnread(agentB, threadB, perThread)

	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stA := messages.NewStore(context.Background(), tx, dialect, actor.Agent(agentA), "Agent-a")
	if _, err := stA.CheckMessages([]actor.Thread{actor.Thread(threadA)}, time.Now().UnixMilli()); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	checkUnread(agentA, threadA, 0)
	checkUnread(agentB, threadB, perThread)
}

func TestNodeWithTablePrefixEndToEnd(t *testing.T) {
	// Invalid prefixes must fail fast at Node construction time.
	if _, err := New(WithHome(t.TempDir()), WithTablePrefix("1invalid_")); err == nil {
		t.Fatal("New accepted invalid table prefix")
	}

	const prefix = "app_"
	tables, err := CoreTables(prefix)
	if err != nil {
		t.Fatal(err)
	}
	// Open a database containing ONLY prefixed tables (no unprefixed Core tables exist),
	// and pass an unprefixed dialect to verify New binds PrefixedDialect automatically.
	storeDB, prefixedDialect := dbtest.OpenWithPrefix(t, dbtest.Schemas{
		SQLite:   v03SQLite,
		Postgres: v03Postgres,
		MySQL:    v03MySQL,
	}, prefix)
	// Strip prefix from dialect before passing to New to prove New invokes WithTablePrefix.
	rawDialect := prefixedDialect.(PrefixedDialect).WithTablePrefix("")

	ch := newSyncTestChannel("bot-pref")
	h := newTestHarness()
	home, err := os.MkdirTemp("", "bcn-prefix-e2e")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })

	node, err := New(
		WithHome(home),
		WithConfigSource(&memory{}),
		WithDatabase(fixed{storeDB}, rawDialect),
		WithTablePrefix(prefix),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go node.Run(ctx)
	t.Cleanup(func() {
		cancel()
		_ = node.Close()
	})
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name":    "Ada",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	agentID, workspace := findAgentByName(t, socket, "Ada")
	waitFor(t, ch.ready)

	peer, _ := ch.peerInfo()
	prefMsgID := uuid.NewV7().String()
	literalBody := "deploy messages reminders settings consumer_cursors"
	receipt, err := DeliverInbound(context.Background(), peer, agentID, map[string]any{
		"id": prefMsgID, "provider_message_id": "pm-pref-1",
		"channel_session_id": "cs-pref", "thread_id": "cs-pref",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:pref"},
		"target_presentation": map[string]any{"handle": "alice"},
		"sender":              map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":                literalBody,
		"metadata":            map[string]any{"review": "approved"},
	})
	if err != nil || !receipt.Created || receipt.MessageID != prefMsgID {
		t.Fatalf("DeliverInbound on prefixed tables = %+v, %v", receipt, err)
	}

	waitFor(t, func() bool {
		return h.sessionEnv(receipt.ThreadID) != nil && h.turnsFinished() >= 1
	})
	sessEnv := h.sessionEnv(receipt.ThreadID)
	env := map[string]string{
		"BCN_ENDPOINT":           socket,
		"BCN_ACTOR_ID":           receipt.ThreadID,
		"BCN_RUNTIME_SESSION_ID": sessEnv["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": sessEnv["BCN_COMMAND_CAPABILITY"],
		"TZ":                     "UTC",
	}

	// 1. bcc message check & read & search & send through prefixed Core tables.
	out, errOut, code := runShim(t, workspace, env, "", "message", "check")
	if code != 0 || errOut != "" || !strings.Contains(out, literalBody) {
		t.Fatalf("prefixed message check: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, env, "", "message", "read", "--target", "dm:@alice")
	if code != 0 || errOut != "" || !strings.Contains(out, literalBody) {
		t.Fatalf("prefixed message read: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, env, "", "message", "search", "--query", "deploy")
	if code != 0 || errOut != "" || !strings.Contains(out, prefMsgID) {
		t.Fatalf("prefixed message search: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, env, "acknowledged\n", "message", "send", "--target", "dm:@alice")
	if code != 0 || errOut != "" || !strings.HasPrefix(out, "Message sent to dm:@alice.") {
		t.Fatalf("prefixed message send: code=%d out=%q err=%q", code, out, errOut)
	}

	// 2. bcc reminder schedule + background .reminder frontier firing against app_reminders + app_messages.
	out, errOut, code = runShim(t, workspace, env, "", "reminder", "schedule",
		"--message-id", receipt.MessageID, "--delay-seconds", "1", "--title", "prefixed ping")
	if code != 0 || errOut != "" {
		t.Fatalf("prefixed reminder schedule: code=%d out=%q err=%q", code, out, errOut)
	}
	waitForTimeout(t, 8*time.Second, func() bool {
		var count int
		_ = storeDB.QueryRow(rawDialect.Rebind(`SELECT COUNT(*) FROM `+tables.Messages+` WHERE agent_id = ? AND body LIKE '%prefixed ping%'`), agentID).Scan(&count)
		return count >= 1
	})

	// 3. Conversation service queries work through prefixed Core tables.
	rawConv, err := nodeCall(t, node, ".db", "conversation.page", map[string]any{}, agentID, "approved", int64(0), int64(10))
	if err != nil || len(rawConv) < 2 || rawConv[0] != "ok" {
		t.Fatalf("prefixed conversation.page = %v, %v", rawConv, err)
	}
	var page map[string]any
	if err := json.Unmarshal([]byte(rawConv[1].(string)), &page); err != nil {
		t.Fatal(err)
	}
	if total, ok := page["total"].(float64); !ok || total != 1 {
		t.Fatalf("prefixed conversation page total = %v (full=%+v)", page["total"], page)
	}
}
