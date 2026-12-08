package tests

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

// testChannel stands in for a chat platform in tests: the test
// brings messages in through it and reads what the node sent out.
type testChannel struct {
	mu        sync.Mutex
	peer      bcn.Peer
	instance  bcn.Instance
	failures  int
	sends     int
	sent      []string
	reviewed  []map[any]any
	prepared  map[string]map[any]any
	approvals []map[any]any
}

func (c *testChannel) plugin(name string) bcn.Plugin {
	return &bcn.GoPlugin{Name: name, Kind: bcn.KindChannel, Revision: "1",
		New: func(ctx context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			c.mu.Lock()
			c.peer, c.instance = peer, instance
			c.mu.Unlock()
			return c, nil
		}}
}

func (c *testChannel) Close() error { return nil }

func (c *testChannel) Call(ctx context.Context, command string, args []any) ([]any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch command {
	case "connect":
		return []any{map[string]any{"id": "bot-1", "name": "Test Bot"}}, nil
	case "prepare_send":
		request := args[0].(map[any]any)
		id := fmt.Sprintf("send-%d", len(c.prepared))
		c.prepared[id] = request
		return []any{id, []any{map[string]any{"kind": "message", "message": request}}}, nil
	case "send_part":
		if c.failures > 0 {
			c.failures--
			return []any{nil, map[string]any{"kind": "channel_timeout", "message": "slow upstream", "phase": "send",
				"delivery": "not_sent", "retryable": true}}, nil
		}
		request := c.prepared[args[0].(string)]
		c.sends++
		c.sent = append(c.sent, request["body"].(string))
		return []any{map[string]any{"status": "confirmed", "provider_message_id": fmt.Sprintf("out-%d", c.sends)}}, nil
	case "release":
		delete(c.prepared, args[0].(string))
		return nil, nil
	case "attachment":
		if args[0] == "broken" {
			return nil, errors.New("test channel: broken attachment")
		}
		opts := args[1].(map[any]any)
		relative := filepath.Join("attachments", opts["attachment_id"].(string)+".txt")
		if err := os.MkdirAll(filepath.Join(c.instance.Workspace, "attachments"), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(c.instance.Workspace, relative), []byte(args[0].(string)), 0o600); err != nil {
			return nil, err
		}
		return []any{map[string]any{"relative_path": filepath.ToSlash(relative), "size_bytes": int64(len(args[0].(string)))}}, nil
	case "request_approval":
		request := args[0].(map[any]any)
		c.approvals = append(c.approvals, request)
		return []any{map[string]any{"request_id": request["approval"].(map[any]any)["request_id"], "decision": "approved"}}, nil
	case "reviewed":
		c.reviewed = append(c.reviewed, args[0].(map[any]any))
		return nil, nil
	}
	return nil, fmt.Errorf("test channel: unknown command %s", command)
}

// bring sends message in as the channel would.
func (c *testChannel) bring(t *testing.T, message map[string]any) {
	t.Helper()
	c.mu.Lock()
	peer, agent := c.peer, c.instance.Agent
	c.mu.Unlock()
	if err := peer.Send(".agent."+agent, "inbound", message); err != nil {
		t.Fatal(err)
	}
}

func (c *testChannel) ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer != nil
}

func (c *testChannel) state() ([]string, []map[string]any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var reviewed []map[string]any
	for _, r := range c.reviewed {
		reviewed = append(reviewed, map[string]any{"thread_id": r["thread_id"], "review": r["review"]})
	}
	return append([]string(nil), c.sent...), reviewed
}

// platform is the chat platform a test channel plugin speaks for.
type platform interface {
	plugin(name string) bcn.Plugin
	options() map[string]any
	ready() bool
	bring(t *testing.T, message map[string]any)
	state() (sent []string, reviewed []map[string]any)
}

func (c *testChannel) options() map[string]any { return map[string]any{} }

// luaChannel is the same platform behind an HTTP server, which a Lua test channel
// polls and reports to through bcn.http.
const luaChannel = `
local bcn = require "bcn"
local http = require "bcn.http"
local attachments = require "bcn.attachments"

local server
local prepared, count = {}, 0

local function post(path, value)
	return http.request { method = "POST", url = server .. path, body = bcn.json.encode(value) }
end

bcn.start({
	connect = function(_, options)
		server = options.server
		bcn.fork(function()
			while true do
				local res = http.request { url = server .. "/updates", timeout_ms = 2000 }
				for _, message in ipairs(bcn.json.decode(res.body)) do
					bcn.send(".agent." .. bcn.instance.agent, "inbound", message)
				end
				bcn.sleep(20)
			end
		end)
		post("/connected", {})
		return { id = "bot-1", name = "Test Bot" }
	end,
	prepare_send = function(request)
		count = count + 1
		local id = "send-" .. count
		prepared[id] = request
		return id, { { kind = "message", message = request } }
	end,
	send_part = function(id)
		local res = post("/send", { body = prepared[id].body })
		if res.status == 503 then
			return nil, { kind = "channel_timeout", message = "slow upstream", phase = "send", delivery = "not_sent", retryable = true }
		end
		return { status = "confirmed", provider_message_id = res.body }
	end,
	release = function(id)
		prepared[id] = nil
	end,
	attachment = function(ref, opts)
		if ref == "broken" then
			error "test channel: broken attachment"
		end
		return attachments.download {
			url = server .. "/files/" .. ref, attachment_id = opts.attachment_id, name = opts.name, media_type = opts.media_type,
		}
	end,
	request_approval = function(request)
		return { request_id = request.approval.request_id, decision = post("/approval", request).body }
	end,
	reviewed = function(event)
		post("/reviewed", event)
	end,
})
`

type luaPlatform struct {
	mu        sync.Mutex
	server    *httptest.Server
	failures  int
	connected bool
	updates   []map[string]any
	sent      []string
	reviewed  []map[string]any
	files     map[string]string // what /files/<ref> serves; the ref itself when unset
	held      chan struct{}     // /files/held answers once this closes
}

func newLuaPlatform(t *testing.T, failures int) *luaPlatform {
	p := &luaPlatform{failures: failures, files: map[string]string{}, held: make(chan struct{})}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/held":
			<-p.held
			return
		case "/files/fail":
			w.WriteHeader(http.StatusInternalServerError)
			return
		case "/files/drop":
			// promise more than is sent, then hang up
			w.Header().Set("Content-Length", "1024")
			w.WriteHeader(http.StatusOK)
			io.WriteString(w, "partial")
			conn, _, _ := http.NewResponseController(w).Hijack()
			conn.Close()
			return
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		var body map[string]any
		_ = json.UnmarshalRead(r.Body, &body)
		switch {
		case r.URL.Path == "/connected":
			p.connected = true
		case r.URL.Path == "/updates":
			data, _ := json.Marshal(append([]map[string]any{}, p.updates...))
			p.updates = nil
			w.Write(data)
		case r.URL.Path == "/send":
			if p.failures > 0 {
				p.failures--
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			p.sent = append(p.sent, body["body"].(string))
			fmt.Fprintf(w, "out-%d", len(p.sent))
		case strings.HasPrefix(r.URL.Path, "/files/"):
			ref := strings.TrimPrefix(r.URL.Path, "/files/")
			if content, ok := p.files[ref]; ok {
				io.WriteString(w, content)
			} else {
				io.WriteString(w, ref)
			}
		case r.URL.Path == "/approval":
			io.WriteString(w, "approved")
		case r.URL.Path == "/reviewed":
			p.reviewed = append(p.reviewed, map[string]any{"thread_id": body["thread_id"], "review": body["review"]})
		}
	}))
	t.Cleanup(p.server.Close)
	t.Cleanup(func() {
		select {
		case <-p.held:
		default:
			close(p.held)
		}
	})
	return p
}

func (p *luaPlatform) plugin(name string) bcn.Plugin {
	return &bcn.LuaPlugin{Manifest: bcn.Manifest{Name: name, Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files: fstest.MapFS{"main.lua": {Data: []byte(luaChannel)}}, Revision: "1"}
}

func (p *luaPlatform) options() map[string]any { return map[string]any{"server": p.server.URL} }

func (p *luaPlatform) ready() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.connected
}

func (p *luaPlatform) bring(_ *testing.T, message map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.updates = append(p.updates, message)
}

func (p *luaPlatform) state() ([]string, []map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.sent...), append([]map[string]any(nil), p.reviewed...)
}

func inbound(id, body string, attachments ...map[string]any) map[string]any {
	list := []any{}
	for _, a := range attachments {
		list = append(list, a)
	}
	return map[string]any{
		"id": id, "provider_message_id": id, "channel_session_id": "dm-erin", "thread_id": "dm-erin",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:erin"},
		"sender": map[string]any{"id": "erin", "name": "erin", "kind": "human"},
		"body":   body, "received_at_ms": time.Now().UnixMilli(), "attachments": list,
		"metadata": map[string]any{},
	}
}

func TestChannelInboundReviewAndAutoReply(t *testing.T) {
	for name, channel := range map[string]platform{
		"go":  &testChannel{failures: 1, prepared: map[string]map[any]any{}},
		"lua": newLuaPlatform(t, 1),
	} {
		t.Run(name, func(t *testing.T) { channelScenario(t, channel) })
	}
}

func channelScenario(t *testing.T, channel platform) {
	driver := newTestDriver()
	socket, _, seed := startNode(t, &memory{data: []byte(testDriverConfig)},
		bcn.WithPlugin(driver.plugin()),
		bcn.WithPlugin(channel.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)
	values := map[string]any{}
	for k, v := range agentValues {
		values[k] = v
	}
	provider := map[string]any{"kind": "telegram"}
	for k, v := range channel.options() {
		provider[k] = v
	}
	values["channel"] = []any{provider}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	list, _ := remote(socket, "agent-configuration", "list")
	workspace := list.([]any)[0].(map[string]any)["workspace"].(string)
	waitFor(t, channel.ready)
	if _, err := remote(socket, "collaboration", "set_setting", id, "review.reply", "稍等"); err != nil {
		t.Fatal(err)
	}

	// a conversation not let in is recorded quietly, answered once, and its
	// attachments are not fetched
	channel.bring(t, inbound("m1", "hello", map[string]any{"name": "a.txt", "ref": "first"}))
	waitFor(t, func() bool { sent, _ := channel.state(); return len(sent) == 1 })
	if sent, _ := channel.state(); sent[0] != "稍等" {
		t.Fatalf("auto reply = %v", sent)
	}
	var thread string
	seed(func(s *messages.Store) {
		m, ok, err := s.FindMessage("telegram", "dm:erin", "m1", nil, messages.Inbound)
		if err != nil || !ok || m.NotifiesRuntime || m.Attachments[0].State != "failed" ||
			*m.Attachments[0].Error != "Attachment download requires an approved conversation." {
			t.Fatalf("m1 = %+v %v %v", m, ok, err)
		}
		thread = m.ThreadID
	})

	if review, err := remote(socket, "collaboration", "review_contact", thread, "approved"); err != nil || review != "approved" {
		t.Fatalf("review = %v %v", review, err)
	}
	waitFor(t, func() bool { _, reviewed := channel.state(); return len(reviewed) == 1 })
	if _, reviewed := channel.state(); reviewed[0]["thread_id"] != thread || reviewed[0]["review"] != "approved" {
		t.Fatalf("reviewed = %v", reviewed)
	}

	// a conversation let in gets its attachments; one the channel cannot fetch
	// fails alone
	channel.bring(t, inbound("m2", "with a file", map[string]any{"name": "b.txt", "ref": "second"},
		map[string]any{"name": "c.txt", "ref": "broken"}))
	var path string
	waitFor(t, func() bool {
		ready := false
		seed(func(s *messages.Store) {
			m, ok, _ := s.FindMessage("telegram", "dm:erin", "m2", nil, messages.Inbound)
			if ok && m.Attachments[0].State == "ready" && m.Attachments[1].State == "failed" {
				ready, path = true, *m.Attachments[0].RelativePath
			}
		})
		return ready
	})
	if data, err := os.ReadFile(filepath.Join(workspace, filepath.FromSlash(path))); err != nil || string(data) != "second" {
		t.Fatalf("attachment %s = %q %v", path, data, err)
	}

	// an approval reaches the channel the conversation's bot speaks through
	waitFor(t, func() bool { return driver.peerRef() != nil })
	res, err := peerCall(t, driver.peerRef(), ".agent."+id, "request_approval", map[string]any{
		"approval": map[string]any{"request_id": "r1"}, "channel": "telegram", "channel_identity": "bot-1",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:erin"}, "sender_id": "erin",
	}, int64(1000))
	if err != nil || res[0].(map[any]any)["decision"] != "approved" {
		t.Fatalf("approval = %v %v", res, err)
	}
	if res, err := peerCall(t, driver.peerRef(), ".agent."+id, "request_approval", map[string]any{
		"approval": map[string]any{"request_id": "r2"}, "channel": "telegram", "channel_identity": "bot-9",
	}, int64(1000)); err != nil || res[0].(map[any]any)["reason"] != "channel_unavailable" {
		t.Fatalf("unrouted approval = %v %v", res, err)
	}
}

// letIn starts a node whose agent speaks through the Lua test channel and lets the
// conversation with erin in.
func letIn(t *testing.T, p *luaPlatform) (string, func(fn func(*messages.Store)), *sql.DB) {
	t.Helper()
	socket, _, seed, db := startNodeDB(t, &memory{},
		bcn.WithPlugin(p.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)
	values := map[string]any{}
	for k, v := range agentValues {
		values[k] = v
	}
	// the server comes through the environment, as a token does
	t.Setenv("BCN_TEST_CHANNEL_SERVER", p.server.URL)
	values["channel"] = []any{map[string]any{"kind": "telegram", "server_env": "BCN_TEST_CHANNEL_SERVER"}}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	list, _ := remote(socket, "agent-configuration", "list")
	workspace := list.([]any)[0].(map[string]any)["workspace"].(string)
	waitFor(t, p.ready)
	p.bring(t, inbound("m0", "hello"))
	var thread string
	waitFor(t, func() bool {
		seed(func(s *messages.Store) {
			if m, ok, _ := s.FindMessage("telegram", "dm:erin", "m0", nil, messages.Inbound); ok {
				thread = m.ThreadID
			}
		})
		return thread != ""
	})
	if review, err := remote(socket, "collaboration", "review_contact", thread, "approved"); err != nil || review != "approved" {
		t.Fatalf("review = %v %v", review, err)
	}
	return workspace, seed, db
}

// attachmentsOf waits until no attachment of the inbound message id is still
// downloading and returns them.
func attachmentsOf(t *testing.T, seed func(fn func(*messages.Store)), id string) []messages.Attachment {
	t.Helper()
	var atts []messages.Attachment
	waitFor(t, func() bool {
		done := false
		seed(func(s *messages.Store) {
			m, ok, _ := s.FindMessage("telegram", "dm:erin", id, nil, messages.Inbound)
			if !ok {
				return
			}
			atts, done = m.Attachments, true
			for _, a := range m.Attachments {
				if a.State == "downloading" {
					done = false
				}
			}
		})
		return done
	})
	return atts
}

// A server that fails one download, or hangs up halfway through it, fails that
// attachment alone; the rest arrive whole.
func TestChannelAttachmentServerFailures(t *testing.T) {
	p := newLuaPlatform(t, 0)
	refs := []map[string]any{}
	p.mu.Lock()
	for i := range 5 {
		ref := fmt.Sprintf("random-%d", i)
		p.files[ref] = rand.Text()
		refs = append(refs, map[string]any{"name": ref + ".txt", "ref": ref})
	}
	p.mu.Unlock()
	refs = append(refs[:2], append([]map[string]any{{"name": "fail.txt", "ref": "fail"}, {"name": "drop.txt", "ref": "drop"}}, refs[2:]...)...)
	workspace, seed, _ := letIn(t, p)

	p.bring(t, inbound("m1", "files", refs...))
	atts := attachmentsOf(t, seed, "m1")
	for i, a := range atts {
		ref := refs[i]["ref"].(string)
		if slices.Contains([]string{"fail", "drop"}, ref) {
			if a.State != "failed" {
				t.Fatalf("%s = %+v", ref, a)
			}
			continue
		}
		if a.State != "ready" {
			t.Fatalf("%s = %+v", ref, a)
		}
		data, err := os.ReadFile(filepath.Join(workspace, filepath.FromSlash(*a.RelativePath)))
		if p.mu.Lock(); err != nil || string(data) != p.files[ref] {
			p.mu.Unlock()
			t.Fatalf("%s = %q %v", ref, data, err)
		}
		p.mu.Unlock()
	}
}

// When storing a download fails, the downloads still out are dropped, what is left
// fails, and the conversation carries on.
func TestChannelAttachmentStoreFailure(t *testing.T) {
	if os.Getenv("BCN_TEST_POSTGRES") != "" || os.Getenv("BCN_TEST_MYSQL") != "" {
		t.Skip("the refusing trigger is SQLite's")
	}
	p := newLuaPlatform(t, 0)
	_, seed, db := letIn(t, p)
	if _, err := db.Exec(`CREATE TRIGGER refuse BEFORE UPDATE ON inbound_attachments
		WHEN NEW.name = 'refused.txt' AND NEW.state = 'ready'
		BEGIN SELECT RAISE(ABORT, 'test: refused'); END`); err != nil {
		t.Fatal(err)
	}

	p.bring(t, inbound("m1", "files",
		map[string]any{"name": "refused.txt", "ref": "refused"}, map[string]any{"name": "held.txt", "ref": "held"}))
	atts := attachmentsOf(t, seed, "m1")
	if atts[0].State != "failed" || !strings.Contains(*atts[0].Error, "test: refused") {
		t.Fatalf("refused = %+v", atts[0])
	}
	if atts[1].State != "failed" || !strings.Contains(*atts[1].Error, "test: refused") {
		t.Fatalf("held = %+v", atts[1])
	}

	// the conversation's queue is not stuck behind it
	p.bring(t, inbound("m2", "next", map[string]any{"name": "next.txt", "ref": "next"}))
	if atts := attachmentsOf(t, seed, "m2"); atts[0].State != "ready" {
		t.Fatalf("next = %+v", atts[0])
	}
}

func TestChannelFailedOpenStopsInstanceAndAllowsRecovery(t *testing.T) {
	ch := &testChannel{prepared: map[string]map[any]any{}}
	socket, _, seed := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)

	// Failing open on add via an unset *_env variable must stop the started instance so
	// fixing the configuration can reuse the same instance ID cleanly.
	badEnv := map[string]any{
		"name": "kana", "mode": "dangerous_individual", "idle_timeout": 0,
		"channel": []any{map[string]any{"kind": "telegram", "token_env": "BCN_MISSING_RECOVER_TOKEN"}},
		"harness": []any{map[string]any{"kind": "claudecode", "model": "opus"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", badEnv); err == nil {
		t.Fatal("expected add with unset token_env to fail apply")
	}

	// Duplicate bot identity on position 1 must also stop the second started instance.
	dup := map[string]any{
		"name": "kana", "mode": "dangerous_individual", "idle_timeout": 0,
		"channel": []any{
			map[string]any{"kind": "telegram", "tag": "a"},
			map[string]any{"kind": "telegram", "tag": "b"},
		},
		"harness": []any{map[string]any{"kind": "claudecode", "model": "opus"}},
	}
	if _, err := remote(socket, "agent-configuration", "edit", "kana", dup); err == nil {
		t.Fatal("expected edit with duplicate channel identity to fail apply")
	}

	// Now configure a valid single telegram channel on the same slot (telegram:0).
	t.Setenv("BCN_MISSING_RECOVER_TOKEN", "ok-token")
	good := map[string]any{
		"name": "kana", "mode": "dangerous_individual", "idle_timeout": 0,
		"channel": []any{map[string]any{"kind": "telegram", "token_env": "BCN_MISSING_RECOVER_TOKEN"}},
		"harness": []any{map[string]any{"kind": "claudecode", "model": "opus"}},
	}
	if _, err := remote(socket, "agent-configuration", "edit", "kana", good); err != nil {
		t.Fatalf("recovery edit failed: %v", err)
	}
	waitFor(t, ch.ready)
	ch.bring(t, inbound("m-recovered", "back online"))
	waitFor(t, func() bool {
		found := false
		seed(func(s *messages.Store) {
			_, ok, _ := s.FindMessage("telegram", "dm:erin", "m-recovered", nil, messages.Inbound)
			found = ok
		})
		return found
	})
}

func TestChannelBuffersInboundDuringConnect(t *testing.T) {
	const earlyChannel = `
local bcn = require "bcn"

bcn.start({
	connect = function()
		bcn.send(".agent." .. bcn.instance.agent, "inbound", {
			id = "m-early-1", provider_message_id = "m-early-1",
			channel_session_id = "dm-erin", thread_id = "dm-erin",
			target = { kind = "dm", thread_id = "dm:erin" },
			sender = { id = "erin", name = "erin", kind = "human" },
			body = "first early", received_at_ms = bcn.now(), attachments = {}, metadata = {},
		})
		bcn.sleep(30)
		-- Send a follow-up right as flush_buffered yields persisting m-early-1.
		bcn.fork(function()
			bcn.send(".agent." .. bcn.instance.agent, "inbound", {
				id = "m-during-flush", provider_message_id = "m-during-flush",
				channel_session_id = "dm-erin", thread_id = "dm-erin",
				target = { kind = "dm", thread_id = "dm:erin" },
				sender = { id = "erin", name = "erin", kind = "human" },
				body = "during flush", received_at_ms = bcn.now(), attachments = {}, metadata = {},
			})
			bcn.send(".agent." .. bcn.instance.agent, "inbound", {
				id = "m-after-flush", provider_message_id = "m-after-flush",
				channel_session_id = "dm-erin", thread_id = "dm-erin",
				target = { kind = "dm", thread_id = "dm:erin" },
				sender = { id = "erin", name = "erin", kind = "human" },
				body = "after flush", received_at_ms = bcn.now(), attachments = {}, metadata = {},
			})
		end)
		return { id = "bot-early", name = "Early Bot" }
	end,
})
`
	pkg := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "telegram", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(earlyChannel)}},
		Revision: "1",
	}
	socket, _, seed := startNode(t, &memory{},
		bcn.WithPlugin(pkg),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)
	if _, err := remote(socket, "agent-configuration", "add", agentValues); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		var seq1, seq2, seq3 int64
		var identity string
		seed(func(s *messages.Store) {
			if m1, ok, _ := s.FindMessage("telegram", "dm:erin", "m-early-1", nil, messages.Inbound); ok {
				seq1 = m1.Seq
				if cs, found, _ := s.GetChannelSession(m1.ChannelSessionID); found && cs.ChannelIdentity != nil {
					identity = *cs.ChannelIdentity
				}
			}
			if m2, ok, _ := s.FindMessage("telegram", "dm:erin", "m-during-flush", nil, messages.Inbound); ok {
				seq2 = m2.Seq
			}
			if m3, ok, _ := s.FindMessage("telegram", "dm:erin", "m-after-flush", nil, messages.Inbound); ok {
				seq3 = m3.Seq
			}
		})
		return seq1 > 0 && seq2 > seq1 && seq3 > seq2 && identity == "bot-early"
	})
}

func TestSenderErrorHandlingAndRelease(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	resolver := &flakyResolver{db: storeDB}

	var (
		mu        sync.Mutex
		released  []string
		partCalls atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/arm-fail":
			partCalls.Add(1)
			resolver.remaining.Store(1)
			w.WriteHeader(http.StatusOK)
		case "/released":
			mu.Lock()
			released = append(released, r.URL.Query().Get("id"))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	const senderLua = `
local bcn = require "bcn"
local http = require "bcn.http"
local server_url

bcn.start({
	connect = function(_, opts)
		server_url = opts.server
		return { id = "bot-sender", name = "SenderBot" }
	end,
	prepare_send = function(req)
		if req.body == "boom" then
			error("boom")
		elseif req.body == "timeout_str" then
			error("timeout", 0)
		elseif req.body == "bcn_err" then
			bcn.error("CHANNEL_STOPPING", "Channel is stopping")
		elseif req.body == "persist_fail" then
			return "send-cb-err", { { kind = "message", message = { body = "persist_fail" } } }
		end
		return "send-ok", { { kind = "message", message = { body = req.body } } }
	end,
	send_part = function(send_id, index, attempt)
		if send_id == "send-cb-err" then
			http.request { method = "POST", url = server_url .. "/arm-fail", timeout_ms = 2000 }
			return { status = "confirmed", provider_message_id = "out-1" }
		end
		return { status = "confirmed", provider_message_id = "out-ok" }
	end,
	release = function(send_id)
		pcall(http.request, { method = "POST", url = server_url .. "/released?id=" .. bcn.url.quote(tostring(send_id)), timeout_ms = 2000 })
	end,
})
`
	auditLog := &auditEventCollector{}
	driver := newTestDriver()
	h := newTestHarness()
	home := testHome(t)
	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgTOML := fmt.Sprintf(`%s%s
[[agents]]
id = %q
name = "SenderAgent"
mode = "dangerous_individual"
workspace = %q

[[agents.channel]]
kind = "telegram"
server = %q

[[agents.harness]]
kind = "codex"
`, auditTapConfig, testDriverConfig, agentID, ws, srv.URL)

	// Seed an approved conversation so outbound sends route directly to bot-sender.
	now := time.Now().UnixMilli()
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "SenderAgent")
	if _, err := st.RecordInbound(messages.Message{
		Direction: messages.Inbound, MessageID: uuid.NewV7().String(), ThreadID: "th-sender",
		ChannelSessionID: "cs-sender", Target: "dm:cs-sender", Body: "seed",
		MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
		ChannelIdentity: strp("bot-sender"), ProviderThreadID: strp("dm:sender"),
		ProviderMessageID: strp("pm-seed"), ReceivedAtMs: intp(now),
		Sender:          &messages.Sender{ID: strp("u1"), Name: strp("alice")},
		NotifiesRuntime: false, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
	}, now, messages.ReviewApproved); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	luaCh := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "telegram", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(senderLua)}},
		Revision: "1",
	}
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(resolver, dialect),
		bcn.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		auditLog.plugin(),
		bcn.WithPlugin(driver.plugin(), luaCh, h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	waitForTimeout(t, 10*time.Second, func() bool {
		if driver.peerRef() == nil {
			return false
		}
		raw, err := node.Call(t.Context(), bcn.Request{Service: "agent-activity", Method: "agents"})
		if err != nil {
			return false
		}
		act, _ := raw.(map[string]any)[agentID].(map[string]any)
		chs, _ := act["channels"].([]any)
		return len(chs) == 1 && chs[0].(map[string]any)["state"] == "running"
	})
	if _, err := peerCall(t, driver.peerRef(), ".agent."+agentID, "bind_session", "agent:"+agentID, map[string]any{
		"session_id": "sess-sender", "capability": "cap-sender",
	}); err != nil {
		t.Fatalf("bind_session: %v", err)
	}

	sendBody := func(body string) map[string]any {
		t.Helper()
		res, err := node.Call(t.Context(), bcn.Request{
			Service: "messages",
			Method:  "request",
			Args: []any{map[string]any{
				"kind": "command", "resource": "message", "command": "send",
				"agent_id": agentID, "actor_id": agentID,
				"runtime_session_id": "sess-sender", "session_capability": "cap-sender",
				"target": "dm:cs-sender", "body": body,
			}},
		})
		if err != nil {
			t.Fatalf("send(%q) call err: %v", body, err)
		}
		return res.(map[string]any)
	}

	// 1. Plain error in prepare_send fails without calling release.
	if env := sendBody("boom"); env["ok"] != false {
		t.Fatalf("boom send = %#v, want failure", env)
	}
	// 2. String "timeout" error in prepare_send classifies as channel_error, not channel_timeout.
	if env := sendBody("timeout_str"); env["ok"] != false {
		t.Fatalf("timeout_str send = %#v, want failure", env)
	}
	// 3. Structured bcn.error in prepare_send preserves phase/delivery/retryable on failed receipt.
	if env := sendBody("bcn_err"); env["ok"] != false {
		t.Fatalf("bcn_err send = %#v, want failure", env)
	}
	auditLog.flush(t)
	failedRecs := auditLog.byName("channel.outbound.failed")
	if len(failedRecs) != 3 {
		t.Fatalf("channel.outbound.failed count = %d, want 3", len(failedRecs))
	}
	for i, wantText := range []string{"boom", "timeout_str", "bcn_err"} {
		pay, _ := failedRecs[i]["payload"].(map[string]any)
		meta, _ := pay["metadata"].(map[string]any)
		errDetail, _ := meta["error"].(map[string]any)
		if meta["text"] != wantText {
			t.Fatalf("failed[%d] text = %v, want %s", i, meta["text"], wantText)
		}
		if errDetail["kind"] != "channel_error" || errDetail["phase"] != "prepare" || errDetail["delivery"] != "not_sent" || errDetail["retryable"] != false {
			t.Fatalf("failed[%d] error detail = %#v, want channel_error/prepare/not_sent/false", i, errDetail)
		}
	}
	mu.Lock()
	releasedBefore := len(released)
	mu.Unlock()
	if releasedBefore != 0 {
		t.Fatalf("release called after failed prepare_send: %v", released)
	}

	// 4. Persistence failure inside on_message after send_part confirms must NOT replay
	//    send_part and MUST still release the prepared send_id via release_guard.
	if env := sendBody("persist_fail"); env["ok"] != false {
		t.Fatalf("persist_fail send = %#v, want failure", env)
	}
	if got := partCalls.Load(); got != 1 {
		t.Fatalf("send_part calls on persistence error = %d, want 1 (no replay)", got)
	}
	waitForTimeout(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.Contains(released, "send-cb-err")
	})
}

type tenantResolver struct {
	dbs map[string]*sql.DB
}

func (r tenantResolver) Resolve(_ context.Context, meta map[string]string) (*sql.DB, error) {
	tenant := meta["tenant"]
	if tenant == "" {
		return nil, errors.New("tenant metadata required")
	}
	db, ok := r.dbs[tenant]
	if !ok {
		return nil, fmt.Errorf("unknown tenant %q", tenant)
	}
	return db, nil
}

func TestScopedInboundContactListAndReview(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	tenantDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	ch := &testChannel{prepared: map[string]map[any]any{}}
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{}),
		bcn.WithDatabase(tenantResolver{dbs: map[string]*sql.DB{"acme": tenantDB}}, dialect),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

	if _, err := remote(socket, "agent-configuration", "add", agentValues); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	waitFor(t, ch.ready)

	msg := inbound("m-scoped", "hello from tenant")
	msg["channel_metadata"] = map[string]any{"tenant": "acme"}
	ch.bring(t, msg)

	var threadID string
	waitFor(t, func() bool {
		pending, err := remote(socket, "collaboration", "pending_contacts", id)
		if err != nil {
			return false
		}
		list, ok := pending.([]any)
		if !ok || len(list) != 1 {
			return false
		}
		threadID, _ = list[0].(map[string]any)["thread_id"].(string)
		return threadID != ""
	})

	review, err := remote(socket, "collaboration", "review_contact", threadID, "approved")
	if err != nil || review != "approved" {
		t.Fatalf("review_contact = %v %v", review, err)
	}
	waitFor(t, func() bool { _, reviewed := ch.state(); return len(reviewed) == 1 })
	pendingAfter, err := remote(socket, "collaboration", "pending_contacts", id)
	if err != nil || len(pendingAfter.([]any)) != 0 {
		t.Fatalf("pending_contacts after review = %v %v", pendingAfter, err)
	}

	tx, err := tenantDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	store := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(id), "kana")
	m, ok, err := store.FindMessage("telegram", "dm:erin", "m-scoped", nil, messages.Inbound)
	if err != nil || !ok {
		t.Fatalf("FindMessage = %+v %v %v", m, ok, err)
	}
	cs, ok, err := store.GetChannelSession(m.ChannelSessionID)
	if err != nil || !ok || cs.Review != "approved" {
		t.Fatalf("channel session after review = %+v %v %v", cs, ok, err)
	}
}

func TestStartupAttachmentReconciliationMultiScope(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-reconcile")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })

	dbAlpha, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	dbBeta, _ := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})

	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	attDir := filepath.Join(ws, "attachments")
	if err := os.MkdirAll(attDir, 0o700); err != nil {
		t.Fatal(err)
	}

	alphaAtt := uuid.NewV7().String()
	betaAtt := uuid.NewV7().String()
	orphanAtt := uuid.NewV7().String()
	alphaFile := alphaAtt + ".png"
	betaFile := betaAtt + ".pdf"
	orphanFile := orphanAtt + ".bin"
	partFile := ".bcn-abandoned.part"
	userFile := "keep-notes.txt"
	for _, name := range []string{alphaFile, betaFile, orphanFile, partFile, userFile} {
		if err := os.WriteFile(filepath.Join(attDir, name), []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	seedReady := func(d *sql.DB, attID, filename, tag string) {
		t.Helper()
		tx, err := d.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "ReconcileBot")
		now := time.Now().UnixMilli()
		relPath := "attachments/" + filename
		size := int64(4)
		if _, err := st.RecordInbound(messages.Message{
			Direction: messages.Inbound, MessageID: uuid.NewV7().String(), ThreadID: "th-" + tag,
			ChannelSessionID: "cs-" + tag, Target: "dm:cs-" + tag, Body: "att " + tag,
			MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
			ChannelIdentity: strp("bot-r"), ProviderThreadID: strp("chat-" + tag),
			ProviderMessageID: strp("pm-" + tag), ReceivedAtMs: intp(now),
			NotifiesRuntime: false, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
			Attachments: []messages.Attachment{{
				AttachmentID: &attID, Name: filename, Kind: "file", State: "ready",
				RelativePath: &relPath, SizeBytes: &size,
			}},
		}, now, messages.ReviewApproved); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	seedReady(dbAlpha, alphaAtt, alphaFile, "alpha")
	seedReady(dbBeta, betaAtt, betaFile, "beta")

	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "ReconcileBot"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	ch := &testChannel{prepared: map[string]map[any]any{}}
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(tenantResolver{dbs: map[string]*sql.DB{"alpha": dbAlpha, "beta": dbBeta}}, dialect),
		bcn.WithBackgroundMetadata(func(string) []map[string]string {
			return []map[string]string{{"tenant": "alpha"}, {"tenant": "beta"}}
		}),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()
	waitFor(t, ch.ready)

	for _, name := range []string{alphaFile, betaFile, userFile} {
		if _, err := os.Lstat(filepath.Join(attDir, name)); err != nil {
			t.Fatalf("expected %s to survive multi-scope startup reconcile: %v", name, err)
		}
	}
	for _, name := range []string{orphanFile, partFile} {
		if _, err := os.Lstat(filepath.Join(attDir, name)); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be deleted by startup reconcile, err=%v", name, err)
		}
	}

	// Subsequent hot-reload configure after channels started must NOT run reconciliation
	// or delete an active .bcn-*.part download staging file.
	livePart := filepath.Join(attDir, ".bcn-inflight.part")
	if err := os.WriteFile(livePart, []byte("downloading"), 0o600); err != nil {
		t.Fatal(err)
	}
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })
	if _, err := remote(socket, "agent-configuration", "edit", agentID, map[string]any{
		"name": "ReconcileBotRenamed", "mode": "session", "workspace": ws,
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatalf("hot-reload edit: %v", err)
	}
	if _, err := os.Lstat(livePart); err != nil {
		t.Fatalf("in-flight staging file deleted by post-startup configure: %v", err)
	}
}

func TestMultiScopeAmbiguousContactReviewRequiresMetadata(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-ambig-review")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	dbAlpha, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	dbBeta, _ := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	ch := &testChannel{prepared: map[string]map[any]any{}}
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{}),
		bcn.WithDatabase(tenantResolver{dbs: map[string]*sql.DB{"alpha": dbAlpha, "beta": dbBeta}}, dialect),
		bcn.WithBackgroundMetadata(func(string) []map[string]string {
			return []map[string]string{{"tenant": "alpha"}, {"tenant": "beta"}}
		}),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

	if _, err := remote(socket, "agent-configuration", "add", agentValues); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	waitFor(t, ch.ready)

	// Same provider thread arrives in both alpha and beta scopes.
	for _, tenant := range []string{"alpha", "beta"} {
		msg := inbound("m-"+tenant, "pending from "+tenant)
		msg["channel_metadata"] = map[string]any{"tenant": tenant}
		ch.bring(t, msg)
	}

	var threadID string
	var seenTenants map[string]bool
	waitFor(t, func() bool {
		pending, err := remote(socket, "collaboration", "pending_contacts", id)
		if err != nil {
			return false
		}
		list, ok := pending.([]any)
		if !ok || len(list) != 2 {
			return false
		}
		seenTenants = map[string]bool{}
		for _, item := range list {
			m, ok := item.(map[string]any)
			if !ok {
				return false
			}
			tid, _ := m["thread_id"].(string)
			meta, _ := m["metadata"].(map[string]any)
			tenant, _ := meta["tenant"].(string)
			if tid == "" || tenant == "" {
				return false
			}
			threadID = tid
			seenTenants[tenant] = true
		}
		return seenTenants["alpha"] && seenTenants["beta"]
	})

	// Unscoped review_contact on an ambiguous thread must be rejected without mutating either DB.
	_, err = remote(socket, "collaboration", "review_contact", threadID, "approved")
	var remErr *ipc.RemoteError
	if !errors.As(err, &remErr) || remErr.Type != "AMBIGUOUS_THREAD" {
		t.Fatalf("ambiguous review_contact err = %#v, want RemoteError{Type: AMBIGUOUS_THREAD}", err)
	}

	// Scoped review_contact approves ONLY beta, leaving alpha pending.
	review, err := remoteReq(socket, ipc.Request{
		Service: "collaboration", Method: "review_contact",
		Args:   []any{threadID, "approved"},
		Kwargs: map[string]any{"metadata": map[string]any{"tenant": "beta"}},
	})
	if err != nil || review != "approved" {
		t.Fatalf("scoped review_contact(beta) = %v %v", review, err)
	}
	pendingAfter, err := remote(socket, "collaboration", "pending_contacts", id)
	if err != nil {
		t.Fatal(err)
	}
	listAfter := pendingAfter.([]any)
	if len(listAfter) != 1 || listAfter[0].(map[string]any)["metadata"].(map[string]any)["tenant"] != "alpha" {
		t.Fatalf("pending_contacts after reviewing beta = %#v, want only alpha", listAfter)
	}

	// Explicitly deny alpha via metadata and verify DB states independently.
	review, err = remoteReq(socket, ipc.Request{
		Service: "collaboration", Method: "review_contact",
		Args:   []any{threadID, "denied"},
		Kwargs: map[string]any{"metadata": map[string]any{"tenant": "alpha"}},
	})
	if err != nil || review != "denied" {
		t.Fatalf("scoped review_contact(alpha) = %v %v", review, err)
	}
	checkReview := func(d *sql.DB, msgID, want string) {
		t.Helper()
		tx, err := d.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(id), "kana")
		m, ok, err := st.FindMessage("telegram", "dm:erin", msgID, nil, messages.Inbound)
		if err != nil || !ok {
			t.Fatalf("FindMessage(%s) = %+v %v %v", msgID, m, ok, err)
		}
		cs, ok, err := st.GetChannelSession(m.ChannelSessionID)
		if err != nil || !ok || cs.Review != want {
			t.Fatalf("channel session(%s) review = %+v %v %v, want %q", msgID, cs, ok, err, want)
		}
	}
	checkReview(dbAlpha, "m-alpha", "denied")
	checkReview(dbBeta, "m-beta", "approved")
}

type auditSubChannel struct {
	mu        sync.Mutex
	peer      bcn.Peer
	instance  bcn.Instance
	connected bool
	waiters   map[string]chan map[any]any
	events    []map[any]any
	downloads int
}

func newAuditSubChannel() *auditSubChannel {
	return &auditSubChannel{waiters: map[string]chan map[any]any{}}
}

func (c *auditSubChannel) plugin(name string) bcn.Plugin {
	return &bcn.GoPlugin{
		Name: name, Kind: bcn.KindChannel, Revision: "1",
		New: func(ctx context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			c.mu.Lock()
			c.peer, c.instance = peer, instance
			c.mu.Unlock()
			return c, nil
		},
	}
}

func (c *auditSubChannel) Close() error { return nil }

func (c *auditSubChannel) ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer != nil && c.connected
}

func (c *auditSubChannel) peerRef() bcn.Peer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer
}

func (c *auditSubChannel) Call(ctx context.Context, command string, args []any) ([]any, error) {
	switch command {
	case "connect":
		c.mu.Lock()
		peer, agentID := c.peer, c.instance.Agent
		c.mu.Unlock()
		if _, err := peer.Call(ctx, ".audit", "subscribe", "record", agentID); err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.connected = true
		c.mu.Unlock()
		return []any{map[string]any{"id": "bot-audit", "name": "AuditBot"}}, nil
	case "attachment":
		c.mu.Lock()
		c.downloads++
		c.mu.Unlock()
		if len(args) > 0 && args[0] == "att-fail-post" {
			return nil, errors.New("attachment download failed")
		}
		return []any{map[string]any{
			"relative_path": "attachments/sample.txt",
			"size_bytes":    int64(5),
			"name":          "sample.txt",
			"media_type":    "text/plain",
		}}, nil
	case "audit":
		if len(args) == 0 {
			return nil, nil
		}
		rec, ok := args[0].(map[any]any)
		if !ok {
			return nil, nil
		}
		name, _ := rec["event_name"].(string)
		if name != "channel.inbound.persisted" && name != "channel.inbound.failed" {
			return nil, nil
		}
		payload, _ := rec["payload"].(map[any]any)
		corr, _ := payload["correlation"].(map[any]any)
		inboundID, _ := corr["inbound_id"].(string)
		c.mu.Lock()
		c.events = append(c.events, rec)
		ch := c.waiters[inboundID]
		delete(c.waiters, inboundID)
		c.mu.Unlock()
		if ch != nil {
			ch <- rec
		}
		return nil, nil
	default:
		return nil, nil
	}
}

func (c *auditSubChannel) submitAndWait(t *testing.T, inbound map[string]any) map[any]any {
	t.Helper()
	inboundID, _ := inbound["id"].(string)
	waitCh := make(chan map[any]any, 1)
	c.mu.Lock()
	c.waiters[inboundID] = waitCh
	peer, agentID := c.peer, c.instance.Agent
	c.mu.Unlock()

	if err := peer.Send(".agent."+agentID, "inbound", inbound); err != nil {
		t.Fatalf("peer.Send inbound(%s): %v", inboundID, err)
	}
	select {
	case rec := <-waitCh:
		return rec
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for inbound audit event for %s", inboundID)
		return nil
	}
}

type conditionalFailResolver struct {
	db *sql.DB
}

func (r *conditionalFailResolver) Resolve(_ context.Context, metadata map[string]string) (*sql.DB, error) {
	if metadata["fail"] == "yes" {
		return nil, errors.New("db unavailable for tenant")
	}
	return r.db, nil
}

func TestGoChannelInboundAuditEventsSuccessDuplicateAndFailure(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{
		SQLite:   v03SQLite,
		Postgres: v03Postgres,
		MySQL:    v03MySQL,
	})
	home := testHome(t)
	ch := newAuditSubChannel()
	h := newTestHarness()
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(`version = 6
lang = "en"

[[agents]]
id = "agent-inbound-audit"
name = "AuditAgent"
mode = "session"

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`)}),
		bcn.WithDatabase(&conditionalFailResolver{db: storeDB}, dialect),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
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
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()

	// 1. Success path: new approved message with attachment persists, notifies subscriber with
	//    stored message_id + correlation, downloads attachment once, and wakes runtime once.
	msgID1 := uuid.NewV7().String()
	rec1 := ch.submitAndWait(t, map[string]any{
		"id": msgID1, "provider_message_id": "pm-audit-1",
		"channel_session_id": "cs-audit-1", "thread_id": "th-audit-1",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:audit-1"},
		"target_presentation": map[string]any{"handle": "alice"},
		"sender":              map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":                "hello audit", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{map[string]any{
			"name": "sample.txt", "kind": "file", "state": "ready", "media_type": "text/plain", "ref": "att-ref-1",
		}},
		"metadata": map[string]any{"review": "approved"},
	})
	if rec1["event_name"] != "channel.inbound.persisted" || rec1["level"] != "info" {
		t.Fatalf("new inbound audit = %#v", rec1)
	}
	ctx1 := rec1["context"].(map[any]any)
	pay1 := rec1["payload"].(map[any]any)
	corr1 := pay1["correlation"].(map[any]any)
	meta1 := pay1["metadata"].(map[any]any)
	if ctx1["message_id"] != msgID1 || corr1["inbound_id"] != msgID1 || corr1["provider_message_id"] != "pm-audit-1" {
		t.Fatalf("new inbound correlation/context mismatch: ctx=%#v corr=%#v", ctx1, corr1)
	}
	if pay1["state"] != "completed" || meta1["message_mapping"] != "created" {
		t.Fatalf("new inbound state/mapping = %v / %v", pay1["state"], meta1["message_mapping"])
	}
	seq1, _ := corr1["inbound_seq"].(int64)
	if seq1 <= 0 {
		t.Fatalf("new inbound_seq = %#v, want > 0", corr1["inbound_seq"])
	}
	waitForTimeout(t, 10*time.Second, func() bool { return h.turnsFinished() == 1 })
	ch.mu.Lock()
	dlAfterFirst := ch.downloads
	ch.mu.Unlock()
	if dlAfterFirst != 1 {
		t.Fatalf("downloads after first message = %d, want 1", dlAfterFirst)
	}

	// 2. Duplicate path: different submitted inbound.id with same provider_message_id emits
	//    channel.inbound.persisted referencing the original stored message_id, correlated by
	//    the new inbound_id, without re-downloading attachments or re-waking the harness.
	msgID2 := uuid.NewV7().String()
	rec2 := ch.submitAndWait(t, map[string]any{
		"id": msgID2, "provider_message_id": "pm-audit-1",
		"channel_session_id": "cs-audit-1", "thread_id": "th-audit-1",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:audit-1"},
		"target_presentation": map[string]any{"handle": "alice"},
		"sender":              map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":                "hello audit", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{map[string]any{
			"name": "sample.txt", "kind": "file", "state": "ready", "media_type": "text/plain", "ref": "att-ref-1",
		}},
		"metadata": map[string]any{"review": "approved"},
	})
	if rec2["event_name"] != "channel.inbound.persisted" || rec2["level"] != "info" {
		t.Fatalf("duplicate inbound audit = %#v", rec2)
	}
	ctx2 := rec2["context"].(map[any]any)
	pay2 := rec2["payload"].(map[any]any)
	corr2 := pay2["correlation"].(map[any]any)
	meta2 := pay2["metadata"].(map[any]any)
	if ctx2["message_id"] != msgID1 {
		t.Fatalf("duplicate context.message_id = %v, want original stored id %s", ctx2["message_id"], msgID1)
	}
	if corr2["inbound_id"] != msgID2 || corr2["provider_message_id"] != "pm-audit-1" || corr2["inbound_seq"] != seq1 {
		t.Fatalf("duplicate correlation mismatch: %#v", corr2)
	}
	if pay2["state"] != "completed" || meta2["message_mapping"] != "reused" {
		t.Fatalf("duplicate state/mapping = %v / %v", pay2["state"], meta2["message_mapping"])
	}
	ch.mu.Lock()
	dlAfterDup := ch.downloads
	ch.mu.Unlock()
	if dlAfterDup != 1 || h.turnsFinished() != 1 {
		t.Fatalf("duplicate re-triggered side effects: downloads=%d turns=%d", dlAfterDup, h.turnsFinished())
	}

	// 3a. Failure path (DB resolver error): emits channel.inbound.failed with error and correlation.
	msgIDFailDB := uuid.NewV7().String()
	recFailDB := ch.submitAndWait(t, map[string]any{
		"id": msgIDFailDB, "provider_message_id": "pm-fail-db",
		"channel_session_id": "cs-fail-db", "thread_id": "th-fail-db",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:fail-db"},
		"sender": map[string]any{"id": "u-bob", "name": "bob", "kind": "human"},
		"body":   "should fail db", "occurred_at_ms": now, "received_at_ms": now,
		"attachments":      []any{},
		"metadata":         map[string]any{"review": "approved"},
		"channel_metadata": map[string]any{"fail": "yes"},
	})
	if recFailDB["event_name"] != "channel.inbound.failed" || recFailDB["level"] != "error" {
		t.Fatalf("db failure audit = %#v", recFailDB)
	}
	ctxFailDB := recFailDB["context"].(map[any]any)
	payFailDB := recFailDB["payload"].(map[any]any)
	corrFailDB := payFailDB["correlation"].(map[any]any)
	errFailDB := recFailDB["error"].(map[any]any)
	if ctxFailDB["message_id"] != msgIDFailDB || corrFailDB["inbound_id"] != msgIDFailDB || corrFailDB["provider_message_id"] != "pm-fail-db" {
		t.Fatalf("db failure correlation mismatch: ctx=%#v corr=%#v", ctxFailDB, corrFailDB)
	}
	if payFailDB["state"] != "failed" || errFailDB["message"] != "db unavailable for tenant" {
		t.Fatalf("db failure state/error = %v / %#v", payFailDB["state"], errFailDB)
	}

	// 3b. Failure path (incomplete provider identity inside record_inbound): emits channel.inbound.failed.
	msgIDFailIdentity := uuid.NewV7().String()
	recFailID := ch.submitAndWait(t, map[string]any{
		"id":                 msgIDFailIdentity,
		"channel_session_id": "cs-fail-id", "thread_id": "th-fail-id",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:fail-id"},
		"sender": map[string]any{"id": "u-carol", "name": "carol", "kind": "human"},
		"body":   "missing provider_message_id", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{},
		"metadata":    map[string]any{"review": "approved"},
	})
	if recFailID["event_name"] != "channel.inbound.failed" || recFailID["level"] != "error" {
		t.Fatalf("identity failure audit = %#v", recFailID)
	}
	errFailID := recFailID["error"].(map[any]any)
	if errFailID["message"] != "messages: inbound message identity is incomplete" {
		t.Fatalf("identity failure error = %#v", errFailID)
	}

	// 3c. Failure path (missing thread_id at dispatch_inbound): emits channel.inbound.failed.
	msgIDFailDispatch := uuid.NewV7().String()
	recFailDisp := ch.submitAndWait(t, map[string]any{
		"id": msgIDFailDispatch, "provider_message_id": "pm-fail-disp",
		"channel_session_id": "cs-fail-disp",
		"target":             map[string]any{"kind": "dm", "thread_id": "dm:fail-disp"},
		"sender":             map[string]any{"id": "u-dave", "name": "dave", "kind": "human"},
		"body":               "missing thread_id",
	})
	if recFailDisp["event_name"] != "channel.inbound.failed" || recFailDisp["level"] != "error" {
		t.Fatalf("dispatch failure audit = %#v", recFailDisp)
	}
	corrFailDisp := recFailDisp["payload"].(map[any]any)["correlation"].(map[any]any)
	if corrFailDisp["inbound_id"] != msgIDFailDispatch || corrFailDisp["provider_message_id"] != "pm-fail-disp" {
		t.Fatalf("dispatch failure correlation = %#v", corrFailDisp)
	}

	// 4. Unreviewed conversation still persists and notifies without downloading attachments or waking runtime.
	msgIDPending := uuid.NewV7().String()
	recPending := ch.submitAndWait(t, map[string]any{
		"id": msgIDPending, "provider_message_id": "pm-pending-1",
		"channel_session_id": "cs-pending-1", "thread_id": "th-pending-1",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:pending-1"},
		"sender": map[string]any{"id": "u-eve", "name": "eve", "kind": "human"},
		"body":   "pending contact", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{map[string]any{"name": "blocked.txt", "kind": "file", "state": "ready", "ref": "att-ref-2"}},
		"metadata":    map[string]any{"review": "pending"},
	})
	if recPending["event_name"] != "channel.inbound.persisted" {
		t.Fatalf("pending inbound audit = %#v", recPending)
	}
	metaPending := recPending["payload"].(map[any]any)["metadata"].(map[any]any)
	if metaPending["review"] != "pending" || metaPending["message_mapping"] != "created" {
		t.Fatalf("pending metadata = %#v", metaPending)
	}
	ch.mu.Lock()
	finalDownloads := ch.downloads
	ch.mu.Unlock()
	if finalDownloads != 1 || h.turnsFinished() != 1 {
		t.Fatalf("unreviewed message unexpectedly downloaded or woke runtime: downloads=%d turns=%d", finalDownloads, h.turnsFinished())
	}

	// 5. Post-persistence attachment failure must NOT emit a contradicting channel.inbound.failed.
	postFailID := uuid.NewV7().String()
	recPostFail := ch.submitAndWait(t, map[string]any{
		"id": postFailID, "provider_message_id": "pm-post-fail-1",
		"channel_session_id": "cs-audit-1", "thread_id": "th-audit-1",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:audit-1"},
		"sender": map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":   "attachment fails after persist", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{map[string]any{"name": "bad.txt", "kind": "file", "state": "ready", "ref": "att-fail-post"}},
		"metadata":    map[string]any{"review": "approved"},
	})
	if recPostFail["event_name"] != "channel.inbound.persisted" {
		t.Fatalf("post-fail message audit = %#v", recPostFail)
	}
	waitForTimeout(t, 10*time.Second, func() bool { return h.turnsFinished() == 2 })
	if _, err := ch.peerRef().Call(t.Context(), ".audit", "flush"); err != nil {
		t.Fatalf("audit flush: %v", err)
	}
	ch.mu.Lock()
	for _, ev := range ch.events {
		if ev["event_name"] == "channel.inbound.failed" {
			corr, _ := ev["payload"].(map[any]any)["correlation"].(map[any]any)
			if corr["inbound_id"] == postFailID {
				ch.mu.Unlock()
				t.Fatalf("unexpected channel.inbound.failed after persistence for %s: %#v", postFailID, ev)
			}
		}
	}
	ch.mu.Unlock()
}

func TestLuaChannelConnectionAuditPopulatesActivity(t *testing.T) {
	const connLua = `
local bcn = require "bcn"
local http = require "bcn.http"

local shared_ctx = { channel = "telegram" }

local function check_unmutated()
	return shared_ctx.connection == nil and shared_ctx.agent_id == nil
end

local function post(server, path, body)
	pcall(http.request, { method = "POST", url = server .. path, body = body, timeout_ms = 2000 })
end

bcn.start({
	connect = function(_, options)
		local server = options.server
		bcn.audit.publish("channel.connection.connected", shared_ctx, {})
		post(server, "/ack", check_unmutated() and "connected:ok" or "connected:mutated")
		bcn.fork(function()
			while true do
				local ok, res = pcall(http.request, { url = server .. "/next", timeout_ms = 5000 })
				if not ok or res.status ~= 200 or res.body == "stop" then
					return
				end
				if res.body == "fail_retry" then
					bcn.audit.publish("channel.connection.failed", shared_ctx, { retry_in_ms = 500 }, nil, {
						kind = "network", message = "dial reset",
					})
					post(server, "/ack", check_unmutated() and "fail_retry:ok" or "fail_retry:mutated")
				elseif res.body == "fail_fatal" then
					bcn.audit.publish("channel.connection.failed", shared_ctx, { retry_in_ms = bcn.json.null }, nil, {
						kind = "auth", message = "invalid token",
					})
					post(server, "/ack", check_unmutated() and "fail_fatal:ok" or "fail_fatal:mutated")
				elseif res.body == "reconnect" then
					bcn.audit.publish("channel.connection.connected", shared_ctx, {})
					post(server, "/ack", check_unmutated() and "reconnect:ok" or "reconnect:mutated")
				end
			end
		end)
		return { id = "bot-lua", name = "LuaConnBot" }
	end,
})
`
	steps := make(chan string, 4)
	acks := make(chan string, 8)
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/next":
			select {
			case step := <-steps:
				io.WriteString(w, step)
			case <-done:
				io.WriteString(w, "stop")
			case <-r.Context().Done():
			}
		case "/ack":
			body, _ := io.ReadAll(r.Body)
			acks <- string(body)
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(func() {
		close(done)
		srv.Close()
	})

	auditLog := &auditEventCollector{}
	luaPlug := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "telegram", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(connLua)}},
		Revision: "1",
	}
	socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(luaPlug),
		bcn.WithPlugin(newTestHarness().plugin("codex")),
	)
	values := map[string]any{
		"name":    "ConnAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram", "server": srv.URL}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)

	waitAck := func(want string) {
		t.Helper()
		select {
		case got := <-acks:
			if got != want {
				t.Fatalf("ack = %q, want %q", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for ack %q", want)
		}
	}
	readChan := func() map[string]any {
		t.Helper()
		raw, err := remote(socket, "agent-activity", "agents")
		if err != nil {
			t.Fatalf("agent-activity.agents: %v", err)
		}
		act, ok := raw.(map[string]any)[id].(map[string]any)
		if !ok {
			return nil
		}
		chs, _ := act["channels"].([]any)
		if len(chs) == 0 {
			return nil
		}
		ch, _ := chs[0].(map[string]any)
		return ch
	}

	// 1. Initial connect: plugin.lua injects agent_id + connection without mutating shared_ctx.
	waitAck("connected:ok")
	auditLog.flush(t)
	waitForTimeout(t, 5*time.Second, func() bool {
		ch := readChan()
		return ch != nil && ch["state"] == "running" && ch["connected_at_ms"] != nil
	})
	ch := readChan()
	if ch["connection"] != "telegram:0" || ch["failures"].(int64) != 0 || ch["error"] != nil {
		t.Fatalf("after connect channel = %#v", ch)
	}
	connectedEvents := auditLog.byName("channel.connection.connected")
	if len(connectedEvents) == 0 {
		t.Fatal("missing channel.connection.connected audit record")
	}
	connCtx, _ := connectedEvents[0]["context"].(map[string]any)
	if connCtx["agent_id"] != id || connCtx["channel"] != "telegram" || connCtx["connection"] != "telegram:0" {
		t.Fatalf("connected audit context = %#v, want agent_id=%s channel=telegram connection=telegram:0", connCtx, id)
	}

	// 2. Retryable failure -> state transitions to reconnecting.
	steps <- "fail_retry"
	waitAck("fail_retry:ok")
	auditLog.flush(t)
	waitForTimeout(t, 5*time.Second, func() bool {
		ch := readChan()
		return ch != nil && ch["state"] == "reconnecting" && ch["failures"].(int64) == 1
	})
	if ch := readChan(); ch["error"] != "dial reset" {
		t.Fatalf("after retryable failure channel = %#v", ch)
	}

	// 3. Non-retryable failure (retry_in_ms = bcn.json.null) -> state transitions to disconnected.
	steps <- "fail_fatal"
	waitAck("fail_fatal:ok")
	auditLog.flush(t)
	waitForTimeout(t, 5*time.Second, func() bool {
		ch := readChan()
		return ch != nil && ch["state"] == "disconnected" && ch["failures"].(int64) == 2
	})
	if ch := readChan(); ch["error"] != "invalid token" {
		t.Fatalf("after fatal failure channel = %#v", ch)
	}

	// 4. Reconnect -> state returns to running and clears failures/error.
	steps <- "reconnect"
	waitAck("reconnect:ok")
	auditLog.flush(t)
	waitForTimeout(t, 5*time.Second, func() bool {
		ch := readChan()
		return ch != nil && ch["state"] == "running" && ch["failures"].(int64) == 0 && ch["error"] == nil
	})
}

func TestChannelOutboundAuditCarriesSessionTurnAndMessageContext(t *testing.T) {
	auditLog := &auditEventCollector{}
	ch := newBCCTestChannel("bot-1")
	h := newTestHarness()
	var (
		turnWG        sync.WaitGroup
		mu            sync.Mutex
		wantSessionID string
		wantTurnID    string
	)
	t.Cleanup(turnWG.Wait)

	h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		pt, _ := session["provider_thread_id"].(string)
		mu.Lock()
		wantSessionID, wantTurnID = sid, tid
		mu.Unlock()
		h.mu.Lock()
		var env map[string]string
		for _, s := range h.sessions {
			if s.ID == sid {
				env = s.Environment
				break
			}
		}
		h.mu.Unlock()
		turnWG.Add(1)
		go func() {
			defer turnWG.Done()
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{"type": "started", "event_name": "codex.turn.started"},
			})
			if _, errOut, code := runShim(t, inst.Workspace, env, "", "message", "check"); code != 0 || errOut != "" {
				t.Errorf("bcc message check failed: code=%d err=%q", code, errOut)
			}
			if _, errOut, code := runShim(t, inst.Workspace, env, "hello outbound audit", "message", "send", "--target", "dm:@erin"); code != 0 || errOut != "" {
				t.Errorf("bcc message send failed: code=%d err=%q", code, errOut)
			}
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{"type": "completed", "event_name": "codex.turn.completed"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return map[string]any{"ok": true}, nil
	}

	socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	values := map[string]any{
		"name":    "OutboundAuditAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "pm-out-1",
		"channel_session_id": "dm-erin", "thread_id": "dm-erin",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:erin"},
		"target_presentation": map[string]any{"handle": "erin"},
		"sender":              map[string]any{"id": "u-erin", "name": "erin", "kind": "human"},
		"body":                "ping", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitForTimeout(t, 10*time.Second, func() bool { return h.turnsFinished() == 1 })
	auditLog.flush(t)

	mu.Lock()
	sid, tid := wantSessionID, wantTurnID
	mu.Unlock()
	if sid == "" || tid == "" {
		t.Fatalf("captured session/turn empty: sid=%q tid=%q", sid, tid)
	}

	for _, eventName := range []string{"channel.outbound.pending", "channel.outbound.sent"} {
		recs := auditLog.byName(eventName)
		if len(recs) != 1 {
			t.Fatalf("%s count = %d, want 1", eventName, len(recs))
		}
		ctxMap, _ := recs[0]["context"].(map[string]any)
		payMap, _ := recs[0]["payload"].(map[string]any)
		corr, _ := payMap["correlation"].(map[string]any)
		outMsgID, _ := corr["outbound_message_id"].(string)
		threadID, _ := corr["thread_id"].(string)
		if outMsgID == "" || threadID == "" {
			t.Fatalf("%s missing correlation ids: %#v", eventName, corr)
		}
		if ctxMap["agent_id"] != id || ctxMap["channel"] != "telegram" ||
			ctxMap["thread_id"] != threadID || ctxMap["message_id"] != outMsgID ||
			ctxMap["session_id"] != sid || ctxMap["turn_id"] != tid {
			t.Fatalf("%s context = %#v, want agent_id=%s channel=telegram thread_id=%s message_id=%s session_id=%s turn_id=%s",
				eventName, ctxMap, id, threadID, outMsgID, sid, tid)
		}
	}
}
