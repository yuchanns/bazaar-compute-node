package tests

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

// bccTestChannel is a Go test channel supporting DM opening, multi-bot identity,
// attachment capture, and configurable delivery statuses (confirmed/partial/failed/unknown).
type bccTestChannel struct {
	mu           sync.Mutex
	botID        string
	peer         bcn.Peer
	instance     bcn.Instance
	prepared     map[string]map[any]any
	nextID       int
	nextStatus   string // default "confirmed"
	nextError    string
	failOpening  bool
	blockBody    string
	enteredBlock chan struct{}
	releaseBlock chan struct{}
	sentBodies   []string
	sentAtts     [][]map[any]any
	sentReplyTos []string
}

func newBCCTestChannel(botID string) *bccTestChannel {
	return &bccTestChannel{botID: botID, prepared: map[string]map[any]any{}}
}

func (c *bccTestChannel) plugin(name string) bcn.Plugin {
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

func (c *bccTestChannel) Close() error { return nil }

func (c *bccTestChannel) ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer != nil
}

func (c *bccTestChannel) peerRef() bcn.Peer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer
}

func (c *bccTestChannel) bring(t *testing.T, msg map[string]any) {
	t.Helper()
	c.mu.Lock()
	peer, agent := c.peer, c.instance.Agent
	c.mu.Unlock()
	if err := peer.Send(".agent."+agent, "inbound", msg); err != nil {
		t.Fatal(err)
	}
}

func (c *bccTestChannel) setNextOutcome(status, errMsg string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextStatus, c.nextError = status, errMsg
}

func (c *bccTestChannel) Call(_ context.Context, command string, args []any) ([]any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch command {
	case "connect":
		return []any{map[string]any{"id": c.botID, "name": "Bot " + c.botID}}, nil
	case "dm_address":
		req := args[0].(map[any]any)
		senderID, _ := req["sender_id"].(string)
		if senderID == "" {
			return []any{nil}, nil
		}
		return []any{map[string]any{
			"channel_session_id": "dm-opened-" + senderID,
			"thread_id":          "dm-opened-" + senderID,
			"provider_thread_id": "dm:" + senderID,
			"delivery_handle":    "handle:" + senderID,
		}}, nil
	case "prepare_send":
		req := args[0].(map[any]any)
		c.nextID++
		id := fmt.Sprintf("send-%d", c.nextID)
		c.prepared[id] = req
		return []any{id, []any{map[string]any{"kind": "message", "message": req}}}, nil
	case "send_part":
		req := c.prepared[args[0].(string)]
		body, _ := req["body"].(string)
		if c.blockBody != "" && body == c.blockBody {
			entered, release := c.enteredBlock, c.releaseBlock
			c.blockBody = ""
			c.mu.Unlock()
			close(entered)
			<-release
			c.mu.Lock()
		}
		status := c.nextStatus
		errMsg := c.nextError
		c.nextStatus, c.nextError = "", ""
		if status == "" {
			status = "confirmed"
		}
		if c.failOpening && req["delivery_handle"] != nil {
			status, errMsg = "failed", "peer blocked DMs"
		}
		if slices.Contains([]string{"failed", "unknown"}, status) {
			delivery := "not_sent"
			if status == "unknown" {
				delivery = "unknown"
			}
			return []any{nil, map[string]any{
				"kind": "channel_error", "message": errMsg, "phase": "send",
				"delivery": delivery, "retryable": false,
			}}, nil
		}
		body, _ = req["body"].(string)
		c.sentBodies = append(c.sentBodies, body)
		var atts []map[any]any
		if rawAtts, ok := req["attachments"].(map[any]any); ok {
			for i := int64(1); ; i++ {
				item, ok := rawAtts[i].(map[any]any)
				if !ok {
					break
				}
				atts = append(atts, item)
			}
		}
		c.sentAtts = append(c.sentAtts, atts)
		if target, ok := req["target"].(map[any]any); ok {
			rt, _ := target["reply_to_message_id"].(string)
			c.sentReplyTos = append(c.sentReplyTos, rt)
		}
		c.nextID++
		receipt := map[string]any{"status": status, "provider_message_id": fmt.Sprintf("%s-out-%d", c.botID, c.nextID)}
		if status == "partial" {
			receipt["error"] = errMsg
		}
		return []any{receipt}, nil
	case "release":
		delete(c.prepared, args[0].(string))
		return nil, nil
	case "attachment":
		opts := args[1].(map[any]any)
		rel := filepath.Join("attachments", opts["attachment_id"].(string)+".txt")
		if err := os.MkdirAll(filepath.Join(c.instance.Workspace, "attachments"), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(c.instance.Workspace, rel), []byte(fmt.Sprint(args[0])), 0o600); err != nil {
			return nil, err
		}
		return []any{map[string]any{"relative_path": filepath.ToSlash(rel), "size_bytes": int64(len(fmt.Sprint(args[0])))}}, nil
	case "reviewed":
		return nil, nil
	}
	return nil, fmt.Errorf("bccTestChannel: unknown command %s", command)
}

func runShim(t *testing.T, workspace string, env map[string]string, stdin string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	binDir := filepath.Join(workspace, ".bcn", "bin")
	wrapper := filepath.Join(binDir, "bcc")
	if runtime.GOOS == "windows" {
		wrapper = filepath.Join(binDir, "bcc.cmd")
	}
	cmd := exec.Command(wrapper, args...)
	cmd.Dir = workspace
	// Start from inherited OS env minus any BCN_* variables so tests stay isolated.
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "BCN_") {
			continue
		}
		cmd.Env = append(cmd.Env, kv)
	}
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stdin = strings.NewReader(stdin)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
	err := cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			code = exitErr.ExitCode()
		} else {
			t.Fatalf("exec %s %v: %v (stderr=%q)", wrapper, args, err, errBuf.String())
		}
	}
	return outBuf.String(), errBuf.String(), code
}

func TestBCCRealShimEndToEnd(t *testing.T) {
	bot1 := newBCCTestChannel("bot-1")
	bot2 := newBCCTestChannel("bot-2")
	h := newTestHarness()
	socket, _, seed := startNode(t, &memory{},
		bcn.WithPlugin(bot1.plugin("telegram")),
		bcn.WithPlugin(bot2.plugin("lark")),
		bcn.WithPlugin(h.plugin("codex")),
	)

	values := map[string]any{
		"name":    "Ada",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}, map[string]any{"kind": "lark"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	list, _ := remote(socket, "agent-configuration", "list")
	workspace := list.([]any)[0].(map[string]any)["workspace"].(string)
	waitFor(t, func() bool { return bot1.ready() && bot2.ready() })

	// Wrapper script exists in <workspace>/.bcn/bin/
	wrapperPath := filepath.Join(workspace, ".bcn", "bin", "bcc")
	if runtime.GOOS == "windows" {
		wrapperPath = filepath.Join(workspace, ".bcn", "bin", "bcc.cmd")
	}
	if _, err := os.Stat(wrapperPath); err != nil {
		t.Fatalf("wrapper not installed at %s: %v", wrapperPath, err)
	}

	// 1. Help works even without BCN_ENDPOINT (dangerous_individual shows inbox)
	out, errOut, code := runShim(t, workspace, nil, "", "--help")
	if code != 0 || errOut != "" || !strings.Contains(out, "inbox") || !strings.Contains(out, "message") || !strings.Contains(out, "thread") {
		t.Fatalf("help: code=%d out=%q err=%q", code, out, errOut)
	}

	// 2. Missing BCN_ENDPOINT -> LOCAL_ENDPOINT_REQUIRED (exit 1)
	_, errOut, code = runShim(t, workspace, nil, "", "message", "check")
	if code != 1 || errOut != "Error: BCN_ENDPOINT is not set\nCode: LOCAL_ENDPOINT_REQUIRED\n" {
		t.Fatalf("missing endpoint: code=%d err=%q", code, errOut)
	}

	// 3. Missing BCN_ACTOR_ID -> SESSION_REQUIRED (exit 1)
	_, errOut, code = runShim(t, workspace, map[string]string{"BCN_ENDPOINT": socket}, "", "message", "check")
	if code != 1 || !strings.Contains(errOut, "Code: SESSION_REQUIRED") {
		t.Fatalf("missing actor: code=%d err=%q", code, errOut)
	}

	// 4. Unbound session -> SESSION_BINDING_FAILED (exit 1)
	env := map[string]string{
		"BCN_ENDPOINT":           socket,
		"BCN_ACTOR_ID":           id,
		"BCN_RUNTIME_SESSION_ID": "sess-1",
		"BCN_COMMAND_CAPABILITY": "cap-secret-123",
		"TZ":                     "UTC",
	}
	_, errOut, code = runShim(t, workspace, env, "", "message", "check")
	if code != 1 || !strings.Contains(errOut, "Code: SESSION_BINDING_FAILED") {
		t.Fatalf("unbound session: code=%d err=%q", code, errOut)
	}

	// Bring in an approved DM with erin (on bot-1) and an approved group #dev with alice + erin
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	bot1.bring(t, map[string]any{
		"id": "m-erin-1", "provider_message_id": "p-erin-1", "channel_session_id": "dm-erin-1", "thread_id": "dm-erin-1",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:erin"},
		"target_presentation": map[string]any{"handle": "erin"},
		"sender":              map[string]any{"id": "u-erin", "name": "erin", "display_name": "Erin", "kind": "human"},
		"body":                "hello <result> @erin #dev dm:@bob task #42",
		"occurred_at_ms":      t0, "received_at_ms": t0,
		"attachments": []any{map[string]any{"name": "note.txt", "ref": "note-data"}},
		"metadata":    map[string]any{"review": "approved"},
	})
	bot1.bring(t, map[string]any{
		"id": "m-grp-1", "provider_message_id": "p-grp-1", "channel_session_id": "grp-dev", "thread_id": "grp-dev",
		"target":              map[string]any{"kind": "group", "thread_id": "grp:dev"},
		"target_presentation": map[string]any{"display_name": "dev"},
		"sender":              map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":                "group hello", "mentions_agent": true,
		"occurred_at_ms": t0 + 1000, "received_at_ms": t0 + 1000,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	var grpTarget string
	waitFor(t, func() bool {
		ok1, ok2 := false, false
		seed(func(s *messages.Store) {
			if m, ok, _ := s.FindMessage("telegram", "dm:erin", "p-erin-1", nil, messages.Inbound); ok && len(m.Attachments) == 1 && m.Attachments[0].State == "ready" {
				ok1 = true
			}
			if m, ok, _ := s.FindMessage("telegram", "grp:dev", "p-grp-1", nil, messages.Inbound); ok {
				ok2 = true
				grpTarget = "#dev:" + m.ChannelSessionID
			}
		})
		return ok1 && ok2 && h.sessionEnv(id) != nil && h.turnsFinished() >= 1
	})
	sessEnv := h.sessionEnv(id)
	env["BCN_RUNTIME_SESSION_ID"] = sessEnv["BCN_RUNTIME_SESSION_ID"]
	env["BCN_COMMAND_CAPABILITY"] = sessEnv["BCN_COMMAND_CAPABILITY"]

	// 5. inbox check (non-draining)
	out, errOut, code = runShim(t, workspace, env, "", "inbox", "check")
	if code != 0 || errOut != "" || !strings.Contains(out, "Pending inbox targets: 2.") ||
		!strings.Contains(out, "[target=dm:@erin pending=1 latest-msg=m-erin-1]") ||
		!strings.Contains(out, "[target="+grpTarget+" pending=1 latest-msg=m-grp-1]") {
		t.Fatalf("inbox check: code=%d out=%q err=%q", code, out, errOut)
	}

	// 6. message send BEFORE check/read -> freshness hold (exit 0) + draft saved
	out, errOut, code = runShim(t, workspace, env, "reply body\n", "message", "send", "--target", "dm:@erin")
	if code != 0 || errOut != "" ||
		!strings.Contains(out, "Unreviewed synced context for this target: 1 message.") ||
		!strings.Contains(out, "Your message has been saved as a draft.") ||
		!strings.Contains(out, `bcc message send --send-draft --target "dm:@erin"`) {
		t.Fatalf("freshness hold: code=%d out=%q err=%q", code, out, errOut)
	}

	// 7. --send-draft delivers saved draft unchanged (preserving trailing newline)
	out, errOut, code = runShim(t, workspace, env, "", "message", "send", "--send-draft", "--target", "dm:@erin")
	if code != 0 || errOut != "" || !strings.HasPrefix(out, "Message sent to dm:@erin. Message ID: ") {
		t.Fatalf("send-draft: code=%d out=%q err=%q", code, out, errOut)
	}
	bot1.mu.Lock()
	if len(bot1.sentBodies) != 1 || bot1.sentBodies[0] != "reply body\n" {
		t.Fatalf("sentBodies = %q", bot1.sentBodies)
	}
	bot1.mu.Unlock()

	// 8. Re-sending draft after clear fails with INVALID_COMMAND
	_, errOut, code = runShim(t, workspace, env, "", "message", "send", "--send-draft", "--target", "dm:@erin")
	if code != 1 || !strings.Contains(errOut, "Code: INVALID_COMMAND") || !strings.Contains(errOut, "no active draft for target: dm:@erin") {
		t.Fatalf("empty draft: code=%d err=%q", code, errOut)
	}

	// 9. --send-draft + --reply-to -> client-side INVALID_SEND_DRAFT
	_, errOut, code = runShim(t, workspace, env, "", "message", "send", "--send-draft", "--reply-to", "m-erin-1", "--target", "dm:@erin")
	if code != 1 || !strings.Contains(errOut, "Code: INVALID_SEND_DRAFT") {
		t.Fatalf("invalid send-draft combo: code=%d err=%q", code, errOut)
	}

	// 10. message check drains unread messages with exact formatting & attachment suffix
	out, errOut, code = runShim(t, workspace, env, "", "message", "check")
	if code != 0 || errOut != "" ||
		!strings.Contains(out, "[target=dm:@erin msg=m-erin-1 time=2026-12-01 10:00:00 type=human] @erin(Erin): hello <result> @erin #dev dm:@bob task #42 [1 attachment: note.txt (id:") ||
		!strings.Contains(out, "[target="+grpTarget+" msg=m-grp-1 time=2026-12-01 10:00:01 type=human] @alice: group hello") {
		t.Fatalf("message check: code=%d out=%q err=%q", code, out, errOut)
	}
	out, _, code = runShim(t, workspace, env, "", "message", "check")
	if code != 0 || out != "No more new messages.\n" {
		t.Fatalf("second check: code=%d out=%q", code, out)
	}

	// 11. Reply referencing earlier message triggers Referenced messages section on check
	bot1.bring(t, map[string]any{
		"id": "m-erin-2", "provider_message_id": "p-erin-2", "channel_session_id": "dm-erin-1", "thread_id": "dm-erin-1",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:erin", "reply_to_message_id": "p-erin-1"},
		"target_presentation": map[string]any{"handle": "erin"},
		"sender":              map[string]any{"id": "u-erin", "name": "erin", "kind": "human"},
		"body":                "follow-up", "occurred_at_ms": t0 + 2000, "received_at_ms": t0 + 2000,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool {
		found := false
		seed(func(s *messages.Store) {
			_, found, _ = s.FindMessage("telegram", "dm:erin", "p-erin-2", nil, messages.Inbound)
		})
		return found
	})
	out, errOut, code = runShim(t, workspace, env, "", "message", "check")
	if code != 0 || errOut != "" || !strings.Contains(out, "Referenced messages: 1\n[1/1 seq=") ||
		!strings.Contains(out, "New messages:\n[target=dm:@erin msg=m-erin-2") ||
		!strings.Contains(out, "reply_to=m-erin-1]") {
		t.Fatalf("referenced check: code=%d out=%q err=%q", code, out, errOut)
	}

	// 12. message read (oldest first, --around, and --limit 0 server error)
	out, errOut, code = runShim(t, workspace, env, "", "message", "read", "--target", "dm:@erin", "--limit", "2")
	if code != 0 || errOut != "" || !strings.Contains(out, "Read window: 2 returned, seq ") || !strings.Contains(out, "msg=m-erin-1") {
		t.Fatalf("read: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, env, "", "message", "read", "--target", "dm:@erin", "--around", "m-erin-2", "--limit", "2")
	if code != 0 || errOut != "" || !strings.Contains(out, "msg=m-erin-2") {
		t.Fatalf("read around: code=%d out=%q err=%q", code, out, errOut)
	}
	_, errOut, code = runShim(t, workspace, env, "", "message", "read", "--target", "dm:@erin", "--limit", "0")
	if code != 1 || !strings.Contains(errOut, "Code: INVALID_LIMIT") {
		t.Fatalf("read limit 0: code=%d err=%q", code, errOut)
	}
	_, errOut, code = runShim(t, workspace, env, "", "message", "read", "--target", "dm:@erin", "--around", "no-such-msg")
	if code != 1 || !strings.Contains(errOut, "Code: INVALID_COMMAND") || !strings.Contains(errOut, "message not found in requested history: no-such-msg") {
		t.Fatalf("read missing around: code=%d err=%q", code, errOut)
	}
	_, errOut, code = runShim(t, workspace, env, "hello", "message", "send", "--target", "dm:@nobody")
	if code != 1 || !strings.Contains(errOut, "Code: INVALID_COMMAND") || !strings.Contains(errOut, "inbox target does not resolve to an owned session") {
		t.Fatalf("send unknown target: code=%d err=%q", code, errOut)
	}

	// 13. message search: highlighting, HTML tag escape, reference rewrite, filters, usage errors
	out, errOut, code = runShim(t, workspace, env, "", "message", "search", "--query", "hello", "--after", "2026-12-01", "--before", "2026-12-01", "--sort", "relevance")
	if code != 0 || errOut != "" ||
		!strings.Contains(out, `Search results for: "hello" (2 results)`) ||
		!strings.Contains(out, "<match>hello</match> &lt;result&gt; user:erin channel:dev dm:user:bob task:42") ||
		!strings.Contains(out, "Time: 2026-12-01 10:00:00 +00:00") ||
		!strings.Contains(out, "Search: shown=2 offset=0 sort=relevance has_more=false") {
		t.Fatalf("search: code=%d out=%q err=%q", code, out, errOut)
	}
	_, errOut, code = runShim(t, workspace, env, "", "message", "search")
	if code != 1 || !strings.Contains(errOut, "Code: SEARCH_FILTER_REQUIRED") {
		t.Fatalf("search no filter: code=%d err=%q", code, errOut)
	}
	_, errOut, code = runShim(t, workspace, env, "", "message", "search", "--limit", "99", "--query", "hello")
	if code != 2 || !strings.Contains(errOut, "1<=x<=50") {
		t.Fatalf("search bad limit: code=%d err=%q", code, errOut)
	}
	_, errOut, code = runShim(t, workspace, env, "", "message", "search", "--after", "not-a-date")
	if code != 2 || !strings.Contains(errOut, "Use an ISO 8601 date or datetime.") {
		t.Fatalf("search bad after: code=%d err=%q", code, errOut)
	}

	// 14. Outbound attachments (relative path, reply-to, outside workspace refused)
	attFile := filepath.Join(workspace, "report.txt")
	if err := os.WriteFile(attFile, []byte("report content"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, errOut, code = runShim(t, workspace, env, "see attached", "message", "send",
		"--target", "dm:@erin", "--reply-to", "m-erin-2", "--attachment", "report.txt")
	if code != 0 || errOut != "" || !strings.HasPrefix(out, "Message sent to dm:@erin. Message ID: ") {
		t.Fatalf("send attachment: code=%d out=%q err=%q", code, out, errOut)
	}
	bot1.mu.Lock()
	lastAtts := bot1.sentAtts[len(bot1.sentAtts)-1]
	lastReply := bot1.sentReplyTos[len(bot1.sentReplyTos)-1]
	bot1.mu.Unlock()
	if len(lastAtts) != 1 || lastAtts[0]["name"] != "report.txt" || lastReply != "p-erin-2" {
		t.Fatalf("sent attachment/reply = %v / %q", lastAtts, lastReply)
	}
	outside := filepath.Join(t.TempDir(), "escape.txt")
	_ = os.WriteFile(outside, []byte("no"), 0o600)
	_, errOut, code = runShim(t, workspace, env, "bad", "message", "send", "--target", "dm:@erin", "--attachment", outside)
	if code != 1 || !strings.Contains(errOut, "Code: INVALID_COMMAND") || !strings.Contains(errOut, "must stay within the workspace") {
		t.Fatalf("outside attachment: code=%d err=%q", code, errOut)
	}

	// 15. thread unfollow (group changes once then already unfollowed; DM always already unfollowed)
	out, errOut, code = runShim(t, workspace, env, "", "thread", "unfollow", "--target", grpTarget)
	if code != 0 || errOut != "" || out != "Thread unfollowed: "+grpTarget+"\n" {
		t.Fatalf("unfollow 1: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, env, "", "thread", "unfollow", "--target", grpTarget)
	if code != 0 || errOut != "" || out != "Thread was already unfollowed: "+grpTarget+"\n" {
		t.Fatalf("unfollow 2: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, env, "", "thread", "unfollow", "--target", "dm:@erin")
	if code != 0 || errOut != "" || out != "Thread was already unfollowed: dm:@erin\n" {
		t.Fatalf("unfollow dm: code=%d out=%q err=%q", code, out, errOut)
	}

	// 16. First-contact DM opening (_open_dm): alice only spoke in group
	// Failed opening must NOT create a channel session or thread.
	bot1.mu.Lock()
	bot1.failOpening = true
	bot1.mu.Unlock()
	_, errOut, code = runShim(t, workspace, env, "hi alice", "message", "send", "--target", "dm:@alice")
	if code != 1 || !strings.Contains(errOut, "Code: SEND_FAILED") || !strings.Contains(errOut, "peer blocked DMs") {
		t.Fatalf("failed dm open: code=%d err=%q", code, errOut)
	}
	seed(func(s *messages.Store) {
		if _, err := s.ResolveTargets("dm:@alice"); err == nil {
			t.Fatal("failed DM open persisted channel session")
		}
	})
	bot1.mu.Lock()
	bot1.failOpening = false
	bot1.mu.Unlock()
	out, errOut, code = runShim(t, workspace, env, "hi alice", "message", "send", "--target", "dm:@alice")
	if code != 0 || errOut != "" || !strings.HasPrefix(out, "Message sent to dm:@alice. Message ID: ") {
		t.Fatalf("dm open: code=%d out=%q err=%q", code, out, errOut)
	}

	// 17. Multi-bot dm:@erin broadcast + partial failure "Already reached ..."
	bot2.bring(t, map[string]any{
		"id": "m-erin-lark-1", "provider_message_id": "p-lark-1", "channel_session_id": "dm-erin-lark", "thread_id": "dm-erin-lark",
		"target":              map[string]any{"kind": "dm", "thread_id": "lark-dm:erin"},
		"target_presentation": map[string]any{"handle": "erin"},
		"sender":              map[string]any{"id": "u-erin", "name": "erin", "kind": "human"},
		"body":                "hello from lark", "occurred_at_ms": t0 + 3000, "received_at_ms": t0 + 3000,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool {
		found := false
		seed(func(s *messages.Store) {
			_, found, _ = s.FindMessage("lark", "lark-dm:erin", "p-lark-1", nil, messages.Inbound)
		})
		return found
	})
	// Check to advance freshness for both erin conversations
	if _, errOut, code := runShim(t, workspace, env, "", "message", "check"); code != 0 {
		t.Fatalf("check before broadcast: code=%d err=%q", code, errOut)
	}
	// Make bot2 fail while bot1 succeeds
	bot2.setNextOutcome("failed", "lark down")
	_, errOut, code = runShim(t, workspace, env, "broadcast hello", "message", "send", "--target", "dm:@erin")
	if code != 1 || !strings.Contains(errOut, "Code: SEND_FAILED") ||
		!strings.Contains(errOut, "lark down Already reached ") ||
		!strings.Contains(errOut, "A resend reaches the conversations already reached again.") {
		t.Fatalf("partial broadcast failure: code=%d err=%q", code, errOut)
	}
	// Draft was kept because broadcast did not fully settle; retrying with --send-draft delivers to both!
	out, errOut, code = runShim(t, workspace, env, "", "message", "send", "--send-draft", "--target", "dm:@erin")
	if code != 0 || errOut != "" || !strings.Contains(out, "Message sent to ") {
		t.Fatalf("broadcast retry: code=%d out=%q err=%q", code, out, errOut)
	}

	// 18. Single-target PARTIAL (counts as reached -> Already reached suffix) and UNKNOWN outcomes
	bot1.setNextOutcome("partial", "second chunk lost")
	_, errOut, code = runShim(t, workspace, env, "partial msg", "message", "send", "--target", "dm:@alice")
	if code != 1 || !strings.Contains(errOut, "Code: SEND_PARTIAL") ||
		!strings.Contains(errOut, "second chunk lost Already reached dm:@alice.") ||
		!strings.Contains(errOut, "A resend reaches the conversations already reached again.") {
		t.Fatalf("single partial: code=%d err=%q", code, errOut)
	}
	bot1.setNextOutcome("unknown", "socket dropped mid-send")
	_, errOut, code = runShim(t, workspace, env, "unknown msg", "message", "send", "--target", "dm:@alice")
	if code != 1 || !strings.Contains(errOut, "Code: SEND_UNKNOWN") ||
		!strings.Contains(errOut, "Next action: Reconcile channel delivery before retrying.") ||
		strings.Contains(errOut, "Already reached") {
		t.Fatalf("single unknown: code=%d err=%q", code, errOut)
	}

	// 19. Edited inbound message renders edit_of= and empty --query "" survives shim encoding
	bot1.bring(t, map[string]any{
		"id": "m-erin-2", "provider_message_id": "p-erin-2", "edit_version": "1",
		"channel_session_id": "dm-erin-1", "thread_id": "dm-erin-1",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:erin"},
		"target_presentation": map[string]any{"handle": "erin"},
		"sender":              map[string]any{"id": "u-erin", "name": "erin", "kind": "human"},
		"body":                "follow-up edited", "occurred_at_ms": t0 + 4000, "received_at_ms": t0 + 4000,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool {
		found := false
		seed(func(s *messages.Store) {
			ev := "1"
			_, found, _ = s.FindMessage("telegram", "dm:erin", "p-erin-2", &ev, messages.Inbound)
		})
		return found
	})
	out, errOut, code = runShim(t, workspace, env, "", "message", "check")
	if code != 0 || errOut != "" || !strings.Contains(out, "edit_of=m-erin-2]") || !strings.Contains(out, "follow-up edited") {
		t.Fatalf("edited check: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, env, "", "message", "search", "--query", "", "--target", "dm:@alice")
	if code != 0 || errOut != "" || !strings.Contains(out, "Filtered message results") {
		t.Fatalf("empty query arg: code=%d out=%q err=%q", code, out, errOut)
	}

	// 20. NDJSON bcc.run remote (used by Windows PowerShell named-pipe shim) works identically,
	// including PowerShell's 1-element string unwrap on args_b64.
	ndjsonRes, err := ipc.Call(context.Background(), socket, ipc.Request{
		Service: "bcc", Method: "run", Args: []any{map[string]any{
			"args_b64": "LS1oZWxw", // "--help" as unwrapped single string
			"cwd":      workspace,
			"env":      map[string]any{"BCN_AGENT_ID": id, "BCN_AGENT_MODE": "dangerous_individual"},
		}},
	})
	if err != nil {
		t.Fatalf("bcc.run ndjson: %v", err)
	}
	ndjsonMap := ndjsonRes.(map[string]any)
	if ndjsonMap["exit_code"] != int64(0) || ndjsonMap["stdout_b64"] == "" {
		t.Fatalf("bcc.run ndjson result = %v", ndjsonMap)
	}

	// 21. Removing the agent cleans up the workspace wrapper script
	if _, err := remote(socket, "agent-configuration", "remove", id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		_, err := os.Stat(wrapperPath)
		return os.IsNotExist(err)
	})
}

func TestBCCSessionModeAndBindingIsolation(t *testing.T) {
	bot := newBCCTestChannel("bot-1")
	h := newTestHarness()
	socket, _, seed := startNode(t, &memory{}, bcn.WithPlugin(bot.plugin("telegram")), bcn.WithPlugin(h.plugin("codex")))
	values := map[string]any{
		"name":    "SessionAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	list, _ := remote(socket, "agent-configuration", "list")
	workspace := list.([]any)[0].(map[string]any)["workspace"].(string)
	waitFor(t, bot.ready)

	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC).UnixMilli()
	bot.bring(t, map[string]any{
		"id": "s-m1", "provider_message_id": "sp1", "channel_session_id": "dm-a", "thread_id": "dm-a",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:a"},
		"target_presentation": map[string]any{"handle": "alice"},
		"sender":              map[string]any{"id": "a", "name": "alice", "kind": "human"},
		"body":                "from alice", "occurred_at_ms": t0, "received_at_ms": t0,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	bot.bring(t, map[string]any{
		"id": "s-m2", "provider_message_id": "sp2", "channel_session_id": "dm-b", "thread_id": "dm-b",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:b"},
		"target_presentation": map[string]any{"handle": "bob"},
		"sender":              map[string]any{"id": "b", "name": "bob", "kind": "human"},
		"body":                "from bob", "occurred_at_ms": t0 + 1000, "received_at_ms": t0 + 1000,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	var threadA string
	waitFor(t, func() bool {
		ok1, ok2 := false, false
		seed(func(s *messages.Store) {
			if m, ok, _ := s.FindMessage("telegram", "dm:a", "sp1", nil, messages.Inbound); ok {
				ok1, threadA = true, m.ThreadID
			}
			_, ok2, _ = s.FindMessage("telegram", "dm:b", "sp2", nil, messages.Inbound)
		})
		return ok1 && ok2 && h.sessionEnv(threadA) != nil && h.turnsFinished() >= 2
	})
	sessEnv := h.sessionEnv(threadA)
	env := map[string]string{
		"BCN_ENDPOINT":           socket,
		"BCN_ACTOR_ID":           threadA,
		"BCN_RUNTIME_SESSION_ID": sessEnv["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": sessEnv["BCN_COMMAND_CAPABILITY"],
		"TZ":                     "UTC",
	}

	// inbox command is NOT registered in session mode -> exit 2
	out, errOut, code := runShim(t, workspace, env, "", "--help")
	if code != 0 || strings.Contains(out, "inbox") {
		t.Fatalf("session help should hide inbox: code=%d out=%q err=%q", code, out, errOut)
	}
	_, errOut, code = runShim(t, workspace, env, "", "inbox", "check")
	if code != 2 || !strings.Contains(errOut, `unknown command "inbox"`) {
		t.Fatalf("session inbox: code=%d err=%q", code, errOut)
	}

	// Thread actor can search with NO filters, scoped only to its own thread
	out, errOut, code = runShim(t, workspace, env, "", "message", "search")
	if code != 0 || errOut != "" || !strings.Contains(out, "from alice") || strings.Contains(out, "from bob") {
		t.Fatalf("session filterless search: code=%d out=%q err=%q", code, out, errOut)
	}

	// Reading another conversation's target is refused
	_, errOut, code = runShim(t, workspace, env, "", "message", "read", "--target", "dm:@bob")
	if code != 1 || !strings.Contains(errOut, "Code: INVALID_COMMAND") || !strings.Contains(errOut, "inbox target is not this conversation: dm:@bob") {
		t.Fatalf("cross-thread read: code=%d err=%q", code, errOut)
	}

	// Wrong capability -> SESSION_BINDING_FAILED
	badCap := map[string]string{}
	for k, v := range env {
		badCap[k] = v
	}
	badCap["BCN_COMMAND_CAPABILITY"] = "wrong"
	_, errOut, code = runShim(t, workspace, badCap, "", "message", "check")
	if code != 1 || !strings.Contains(errOut, "Code: SESSION_BINDING_FAILED") {
		t.Fatalf("wrong cap: code=%d err=%q", code, errOut)
	}

	// Unknown thread -> SESSION_NOT_FOUND
	badThread := map[string]string{}
	for k, v := range env {
		badThread[k] = v
	}
	badThread["BCN_ACTOR_ID"] = "no-such-thread"
	_, errOut, code = runShim(t, workspace, badThread, "", "message", "check")
	if code != 1 || !strings.Contains(errOut, "Code: SESSION_NOT_FOUND") {
		t.Fatalf("unknown thread: code=%d err=%q", code, errOut)
	}

	// Direct NDJSON call to messages.request with missing/unknown agent_id returns the expected error codes
	res, err := ipc.Call(context.Background(), socket, ipc.Request{
		Service: "messages", Method: "request", Args: []any{map[string]any{}},
	})
	if err != nil || res.(map[string]any)["code"] != "AGENT_REQUIRED" {
		t.Fatalf("missing agent_id = %v %v", res, err)
	}
	res, err = ipc.Call(context.Background(), socket, ipc.Request{
		Service: "messages", Method: "request", Args: []any{map[string]any{"agent_id": "missing"}},
	})
	if err != nil || res.(map[string]any)["code"] != "AGENT_NOT_AVAILABLE" {
		t.Fatalf("unknown agent_id = %v %v", res, err)
	}
}

func TestBCCUnicodeDMAndUnfollowReload(t *testing.T) {
	bot := newBCCTestChannel("bot-1")
	h := newTestHarness()
	socket, _, seed := startNode(t, &memory{}, bcn.WithPlugin(bot.plugin("telegram")), bcn.WithPlugin(h.plugin("codex")))
	values := map[string]any{
		"name":    "UnicodeAgent",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	list, _ := remote(socket, "agent-configuration", "list")
	workspace := list.([]any)[0].(map[string]any)["workspace"].(string)
	waitFor(t, bot.ready)

	// Bring in an approved group message from a Unicode handle ("Straße") whose
	// casefold ("strasse") differs from lowercase ("straße").
	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	bot.bring(t, map[string]any{
		"id": "m-u-grp-1", "provider_message_id": "p-u-grp-1",
		"channel_session_id": "grp-u", "thread_id": "grp-u",
		"target":              map[string]any{"kind": "group", "thread_id": "grp:u"},
		"target_presentation": map[string]any{"display_name": "Initial Group"},
		"sender":              map[string]any{"id": "u-strasse", "name": "Straße", "kind": "human"},
		"body":                "hello from strasse", "occurred_at_ms": ts, "received_at_ms": ts,
		"mentions_agent": true, "attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	var grpThreadID, grpSessionID string
	waitFor(t, func() bool {
		seed(func(s *messages.Store) {
			if m, ok, _ := s.FindMessage("telegram", "grp:u", "p-u-grp-1", nil, messages.Inbound); ok {
				grpThreadID, grpSessionID = m.ThreadID, m.ChannelSessionID
			}
		})
		return grpThreadID != "" && h.sessionEnv(id) != nil && h.turnsFinished() >= 1
	})
	sessEnv := h.sessionEnv(id)
	env := map[string]string{
		"BCN_ENDPOINT":           socket,
		"BCN_ACTOR_ID":           id,
		"BCN_RUNTIME_SESSION_ID": sessEnv["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": sessEnv["BCN_COMMAND_CAPABILITY"],
		"TZ":                     "UTC",
	}

	// Open a first-contact DM to dm:@Straße and verify both dm:@Straße and dm:@STRASSE resolve on read.
	out, errOut, code := runShim(t, workspace, env, "guten tag", "message", "send", "--target", "dm:@Straße")
	if code != 0 || errOut != "" || !strings.Contains(out, "Message sent to dm:@Straße.") {
		t.Fatalf("unicode dm send: code=%d out=%q err=%q", code, out, errOut)
	}
	for _, target := range []string{"dm:@Straße", "dm:@STRASSE"} {
		out, errOut, code = runShim(t, workspace, env, "", "message", "read", "--target", target)
		if code != 0 || errOut != "" || !strings.Contains(out, "guten tag") {
			t.Fatalf("unicode dm read(%s): code=%d out=%q err=%q", target, code, out, errOut)
		}
	}

	// Update group display name via a newer inbound message, then unfollow: unfollow must
	// preserve the latest presentation/metadata and update only following=false.
	bot.bring(t, map[string]any{
		"id": "m-u-grp-2", "provider_message_id": "p-u-grp-2",
		"channel_session_id": "grp-u", "thread_id": "grp-u",
		"target":              map[string]any{"kind": "group", "thread_id": "grp:u"},
		"target_presentation": map[string]any{"display_name": "Renamed Group"},
		"sender":              map[string]any{"id": "u-strasse", "name": "Straße", "kind": "human"},
		"body":                "renamed", "occurred_at_ms": ts + 1000, "received_at_ms": ts + 1000,
		"mentions_agent": true, "attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool {
		ok := false
		seed(func(s *messages.Store) {
			if cs, found, _ := s.GetChannelSession(grpSessionID); found && cs.TargetDisplayName != nil && *cs.TargetDisplayName == "Renamed Group" {
				ok = true
			}
		})
		return ok
	})
	out, errOut, code = runShim(t, workspace, env, "", "thread", "unfollow", "--target", "group:"+grpSessionID)
	if code != 0 || errOut != "" || !strings.Contains(out, "#Renamed Group:"+grpSessionID) {
		t.Fatalf("unfollow renamed group: code=%d out=%q err=%q", code, out, errOut)
	}
	seed(func(s *messages.Store) {
		cs, found, err := s.GetChannelSession(grpSessionID)
		if err != nil || !found || cs.Following || cs.TargetDisplayName == nil || *cs.TargetDisplayName != "Renamed Group" {
			t.Fatalf("session after unfollow = %+v %v %v", cs, found, err)
		}
	})

	// Denying a conversation must prevent unfollow from succeeding or overwriting review="denied".
	if review, err := remote(socket, "collaboration", "review_contact", grpThreadID, "denied"); err != nil || review != "denied" {
		t.Fatalf("deny contact = %v %v", review, err)
	}
	_, errOut, code = runShim(t, workspace, env, "", "thread", "unfollow", "--target", "group:"+grpSessionID)
	if code != 1 || errOut == "" {
		t.Fatalf("unfollow denied group should fail: code=%d err=%q", code, errOut)
	}
	seed(func(s *messages.Store) {
		cs, found, err := s.GetChannelSession(grpSessionID)
		if err != nil || !found || cs.Review != "denied" {
			t.Fatalf("session review overwritten = %+v %v %v", cs, found, err)
		}
	})
}

func TestBCCSendRechecksApprovalInsideQueue(t *testing.T) {
	bot := newBCCTestChannel("bot-1")
	bot.blockBody = "block-first"
	bot.enteredBlock = make(chan struct{})
	bot.releaseBlock = make(chan struct{})

	h := newTestHarness()
	socket, _, seed := startNode(t, &memory{}, bcn.WithPlugin(bot.plugin("telegram")), bcn.WithPlugin(h.plugin("codex")))
	values := map[string]any{
		"name":    "QueueAgent",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	list, _ := remote(socket, "agent-configuration", "list")
	workspace := list.([]any)[0].(map[string]any)["workspace"].(string)
	waitFor(t, bot.ready)

	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	bot.bring(t, map[string]any{
		"id": "m-q-1", "provider_message_id": "p-q-1",
		"channel_session_id": "dm-q", "thread_id": "dm-q",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:q"},
		"target_presentation": map[string]any{"handle": "quinn"},
		"sender":              map[string]any{"id": "u-q", "name": "quinn", "kind": "human"},
		"body":                "hi", "occurred_at_ms": ts, "received_at_ms": ts,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	var threadID string
	waitFor(t, func() bool {
		seed(func(s *messages.Store) {
			if m, ok, _ := s.FindMessage("telegram", "dm:q", "p-q-1", nil, messages.Inbound); ok {
				threadID = m.ThreadID
			}
		})
		return threadID != "" && h.sessionEnv(id) != nil && h.turnsFinished() >= 1
	})
	sessEnv := h.sessionEnv(id)
	env := map[string]string{
		"BCN_ENDPOINT":           socket,
		"BCN_ACTOR_ID":           id,
		"BCN_RUNTIME_SESSION_ID": sessEnv["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": sessEnv["BCN_COMMAND_CAPABILITY"],
		"TZ":                     "UTC",
	}
	// Check messages first so freshness snapshot is current.
	if _, errOut, code := runShim(t, workspace, env, "", "message", "check"); code != 0 || errOut != "" {
		t.Fatalf("check: code=%d err=%q", code, errOut)
	}

	// 1. Start send #1, which acquires the thread queue and blocks inside send_part.
	type shimRes struct {
		out, errOut string
		code        int
	}
	send1Done := make(chan shimRes, 1)
	go func() {
		o, e, c := runShim(t, workspace, env, "block-first", "message", "send", "--target", "dm:@quinn")
		send1Done <- shimRes{o, e, c}
	}()
	select {
	case <-bot.enteredBlock:
	case <-time.After(5 * time.Second):
		t.Fatal("send #1 did not reach send_part")
	}

	// 2. Queue review_contact("denied") behind send #1, then start send #2 while review is
	// still "approved" outside the queue so send #2 passes the outer require_approved check
	// and waits on the thread queue behind the denial.
	denyDone := make(chan error, 1)
	go func() {
		_, err := remote(socket, "collaboration", "review_contact", threadID, "denied")
		denyDone <- err
	}()
	time.Sleep(50 * time.Millisecond)

	send2Done := make(chan shimRes, 1)
	go func() {
		o, e, c := runShim(t, workspace, env, "should-not-send", "message", "send", "--target", "dm:@quinn")
		send2Done <- shimRes{o, e, c}
	}()
	time.Sleep(50 * time.Millisecond)

	// 3. Unblock send #1; denial executes next, then send #2 must fail inside the queue
	// without reaching the provider.
	close(bot.releaseBlock)

	r1 := <-send1Done
	if r1.code != 0 || r1.errOut != "" {
		t.Fatalf("send #1 failed: %+v", r1)
	}
	if err := <-denyDone; err != nil {
		t.Fatalf("deny failed: %v", err)
	}
	r2 := <-send2Done
	if r2.code != 1 || !strings.Contains(r2.errOut, "Code: INVALID_COMMAND") {
		t.Fatalf("send #2 should have been rejected after denial, got: %+v", r2)
	}
	bot.mu.Lock()
	sent := append([]string(nil), bot.sentBodies...)
	bot.mu.Unlock()
	if len(sent) != 1 || sent[0] != "block-first" {
		t.Fatalf("provider received unexpected sends after denial: %v", sent)
	}
}

func TestBCCOpenDMSerializesWithConcurrentInboundAndCheck(t *testing.T) {
	bot := newBCCTestChannel("bot-1")
	bot.blockBody = "first dm"
	bot.enteredBlock = make(chan struct{})
	bot.releaseBlock = make(chan struct{})

	h := newTestHarness()
	socket, _, seed := startNode(t, &memory{}, bcn.WithPlugin(bot.plugin("telegram")), bcn.WithPlugin(h.plugin("codex")))
	values := map[string]any{
		"name":    "OpenDMAgent",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	list, _ := remote(socket, "agent-configuration", "list")
	workspace := list.([]any)[0].(map[string]any)["workspace"].(string)
	waitFor(t, bot.ready)

	// Alice has only spoken in a group so far (known sender, no DM session yet).
	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	bot.bring(t, map[string]any{
		"id": "m-grp-alice", "provider_message_id": "p-grp-alice",
		"channel_session_id": "grp-open", "thread_id": "grp-open",
		"target":              map[string]any{"kind": "group", "thread_id": "grp:open"},
		"target_presentation": map[string]any{"display_name": "Team"},
		"sender":              map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":                "hello group", "occurred_at_ms": ts, "received_at_ms": ts,
		"mentions_agent": true,
		"attachments":    []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool {
		return h.sessionEnv(id) != nil && h.turnsFinished() >= 1
	})
	sessEnv := h.sessionEnv(id)
	env := map[string]string{
		"BCN_ENDPOINT":           socket,
		"BCN_ACTOR_ID":           id,
		"BCN_RUNTIME_SESSION_ID": sessEnv["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": sessEnv["BCN_COMMAND_CAPABILITY"],
		"TZ":                     "UTC",
	}
	if _, errOut, code := runShim(t, workspace, env, "", "message", "check"); code != 0 || errOut != "" {
		t.Fatalf("initial check: code=%d err=%q", code, errOut)
	}

	// Start first-contact DM open to dm:@alice, blocking inside send_part while holding
	// the DM thread's per-thread queue.
	type shimRes struct {
		out, errOut string
		code        int
	}
	sendDone := make(chan shimRes, 1)
	go func() {
		o, e, c := runShim(t, workspace, env, "first dm", "message", "send", "--target", "dm:@alice")
		sendDone <- shimRes{o, e, c}
	}()
	select {
	case <-bot.enteredBlock:
	case <-time.After(5 * time.Second):
		t.Fatal("open_dm did not reach send_part")
	}

	// Deliver a concurrent inbound DM from alice targeting the exact DM address while
	// open_dm is in flight; Channels:record must serialize behind open_dm without
	// timestamp regressions or clobbered inbound metadata.
	bot.bring(t, map[string]any{
		"id": "m-dm-alice-1", "provider_message_id": "p-dm-alice-1",
		"channel_session_id": "dm-opened-u-alice", "thread_id": "dm-opened-u-alice",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:u-alice"},
		"target_presentation": map[string]any{"handle": "alice_dm"},
		"sender":              map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":                "hi from alice", "occurred_at_ms": ts + 1000, "received_at_ms": ts + 1000,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	time.Sleep(100 * time.Millisecond)

	close(bot.releaseBlock)

	res := <-sendDone
	if res.code != 0 || res.errOut != "" {
		t.Fatalf("open_dm failed under concurrent inbound: %+v", res)
	}

	var dmSessionID string
	waitFor(t, func() bool {
		found := false
		seed(func(s *messages.Store) {
			if m, ok, _ := s.FindMessage("telegram", "dm:u-alice", "p-dm-alice-1", nil, messages.Inbound); ok {
				dmSessionID = m.ChannelSessionID
				found = true
			}
		})
		return found
	})
	seed(func(s *messages.Store) {
		cs, ok, err := s.GetChannelSession(dmSessionID)
		if err != nil || !ok {
			t.Fatalf("GetChannelSession(%s) = %+v, %v, %v", dmSessionID, cs, ok, err)
		}
		if cs.LastInboundAtMs == nil || *cs.LastInboundAtMs != ts+1000 || cs.TargetHandle == nil || *cs.TargetHandle != "alice_dm" {
			t.Fatalf("inbound metadata lost after serialized open_dm: %+v", cs)
		}
	})

	// Concurrent message check calls must not fail with backwards cursor updated_at_ms.
	const nChecks = 8
	errs := make(chan string, nChecks)
	var wg sync.WaitGroup
	for range nChecks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, errOut, code := runShim(t, workspace, env, "", "message", "check"); code != 0 || errOut != "" {
				errs <- fmt.Sprintf("code=%d err=%q", code, errOut)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Fatalf("concurrent message check failed: %s", msg)
	}
}
