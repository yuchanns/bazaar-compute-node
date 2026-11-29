package orchestrator_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/node/reminder"
	"github.com/yuchanns/bazaar-compute-node/internal/node/templates"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
)

func installInlinePlugin(t *testing.T, store *plugin.PackageStore, manifestJSON, luaCode string) {
	t.Helper()
	rawZip, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(manifestJSON),
		"index.lua":   []byte(luaCode),
	})
	if err != nil {
		t.Fatalf("PackArchive: %v", err)
	}
	zipPath := filepath.Join(t.TempDir(), "plugin.zip")
	if err := os.WriteFile(zipPath, rawZip, 0o600); err != nil {
		t.Fatalf("WriteFile zip: %v", err)
	}
	if _, err := store.Install(t.Context(), plugin.InstallOptions{
		ArchivePath: zipPath,
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatalf("store.Install: %v", err)
	}
}

type testChannelHost struct {
	mu           sync.Mutex
	sent         []map[string]any
	prompts      []map[string]any
	cancels      []map[string]any
	typingEvents []map[string]any
	disconnects  int
	inboundCh    chan map[string]any
	srv          *httptest.Server
}

func newTestChannelHost(t *testing.T) *testChannelHost {
	t.Helper()
	fc := &testChannelHost{
		inboundCh: make(chan map[string]any, 64),
	}
	fc.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/poll":
			select {
			case ev := <-fc.inboundCh:
				_ = json.NewEncoder(w).Encode(ev)
			case <-time.After(150 * time.Millisecond):
				w.WriteHeader(http.StatusNoContent)
			case <-r.Context().Done():
			}
		case "/send":
			fc.mu.Lock()
			fc.sent = append(fc.sent, body)
			id := len(fc.sent)
			fc.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "sent", "ids": []string{strings.ReplaceAll(time.Now().Format("150405"), "", "") + "-" + string(rune('a'+id))}})
		case "/prompt":
			fc.mu.Lock()
			fc.prompts = append(fc.prompts, body)
			fc.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case "/cancel":
			fc.mu.Lock()
			fc.cancels = append(fc.cancels, body)
			fc.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case "/typing":
			fc.mu.Lock()
			fc.typingEvents = append(fc.typingEvents, body)
			fc.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case "/disconnect":
			fc.mu.Lock()
			fc.disconnects++
			fc.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fc.srv.Close)
	return fc
}

func (fc *testChannelHost) push(ev map[string]any) {
	fc.inboundCh <- ev
}

func (fc *testChannelHost) sentList() []map[string]any {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	out := make([]map[string]any, len(fc.sent))
	copy(out, fc.sent)
	return out
}

func (fc *testChannelHost) promptList() []map[string]any {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	out := make([]map[string]any, len(fc.prompts))
	copy(out, fc.prompts)
	return out
}

func (fc *testChannelHost) cancelList() []map[string]any {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	out := make([]map[string]any, len(fc.cancels))
	copy(out, fc.cancels)
	return out
}

func (fc *testChannelHost) disconnectCount() int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.disconnects
}

func installTestChannelPlugin(t *testing.T, store *plugin.PackageStore) {
	t.Helper()
	installInlinePlugin(t, store, `
id = "test-channel"
name = "Test Channel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["turn_events", "interactive_prompt", "dm_resolve", "conversation_key"]
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`, `
		local http = require("bazaar.http")
		local json = require("bazaar.json")
		local task = require("bazaar.task")
		local M = {}
		local baseUrl = ""
		local stopping = false

		function M.connect(ctx, cfg, emit)
			baseUrl = cfg.baseUrl
			stopping = false
			emit({ type = "connected", identity = { id = cfg.botId or "bot-1", name = cfg.botName or "TestBot", username = cfg.botUser or "testbot" } })
			task.fork(function()
				while not stopping do
					local ok, res = pcall(http.request, { url = baseUrl .. "/poll", method = "GET", timeoutMs = 2000 })
					if stopping then break end
					if ok and res and res.status == 200 and res.body and #res.body > 0 then
						local decOk, ev = pcall(json.decode, res.body)
						if decOk and type(ev) == "table" and ev.type then
							emit(ev)
						end
					else
						task.sleep(15)
					end
				end
			end)
		end

		function M.send(req)
			local res = http.request({
				url = baseUrl .. "/send",
				method = "POST",
				headers = { ["Content-Type"] = "application/json" },
				body = json.encode(req),
			})
			return json.decode(res.body)
		end

		function M.onTurnEvent(ev)
			pcall(http.request, {
				url = baseUrl .. "/typing",
				method = "POST",
				headers = { ["Content-Type"] = "application/json" },
				body = json.encode(ev),
			})
		end

		function M.promptInteraction(prompt)
			http.request({
				url = baseUrl .. "/prompt",
				method = "POST",
				headers = { ["Content-Type"] = "application/json" },
				body = json.encode(prompt),
			})
		end

		function M.cancelInteraction(promptId, reason)
			pcall(http.request, {
				url = baseUrl .. "/cancel",
				method = "POST",
				headers = { ["Content-Type"] = "application/json" },
				body = json.encode({ promptId = promptId, reason = reason }),
			})
		end

		function M.resolveDM(query, contact)
			return "dm_chat:" .. (contact and contact.senderId or query)
		end

		function M.conversationKey(target)
			return target
		end

		function M.disconnect()
			stopping = true
			if baseUrl ~= "" then
				pcall(http.request, { url = baseUrl .. "/disconnect", method = "POST", timeoutMs = 1000 })
			end
		end
		return M
	`)
}

type workbenchHarnessHost struct {
	mu            sync.Mutex
	opens         []map[string]any
	turns         []map[string]any
	steers        []map[string]any
	approvals     []map[string]any
	inspectCalls  int
	quotaCalls    int
	hasBgJob      bool
	failBgJob     bool
	nextAction    func(turn map[string]any) map[string]any
	steerAccepted bool
	srv           *httptest.Server
}

func newWorkbenchHarnessHost(t *testing.T) *workbenchHarnessHost {
	t.Helper()
	fh := &workbenchHarnessHost{
		steerAccepted: true,
	}
	fh.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/open":
			fh.mu.Lock()
			fh.opens = append(fh.opens, body)
			fh.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"providerThreadId": "prov-thread-1",
				"model":            "test-model",
			})
		case "/turn":
			fh.mu.Lock()
			fh.turns = append(fh.turns, body)
			fn := fh.nextAction
			fh.mu.Unlock()
			resp := map[string]any{"outcome": "completed"}
			if fn != nil {
				resp = fn(body)
			}
			_ = json.NewEncoder(w).Encode(resp)
		case "/steer":
			fh.mu.Lock()
			fh.steers = append(fh.steers, body)
			acc := fh.steerAccepted
			fh.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"accepted": acc})
		case "/approval":
			fh.mu.Lock()
			fh.approvals = append(fh.approvals, body)
			fh.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case "/inspect":
			fh.mu.Lock()
			fh.inspectCalls++
			fh.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"available": true, "version": "1.2.3", "models": []string{"test-model"}})
		case "/quota":
			fh.mu.Lock()
			fh.quotaCalls++
			fh.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"observedAtMs": time.Now().UnixMilli(),
				"windows":      []map[string]any{{"key": "5h", "label": "5h", "remainingPercent": 88.5}},
			})
		case "/bg":
			fh.mu.Lock()
			bg := fh.hasBgJob
			fail := fh.failBgJob
			fh.mu.Unlock()
			if fail {
				http.Error(w, "bg probe failed", http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"hasBg": bg})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fh.srv.Close)
	return fh
}

func (fh *workbenchHarnessHost) openList() []map[string]any {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	out := make([]map[string]any, len(fh.opens))
	copy(out, fh.opens)
	return out
}

func (fh *workbenchHarnessHost) turnList() []map[string]any {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	out := make([]map[string]any, len(fh.turns))
	copy(out, fh.turns)
	return out
}

func (fh *workbenchHarnessHost) steerList() []map[string]any {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	out := make([]map[string]any, len(fh.steers))
	copy(out, fh.steers)
	return out
}

func (fh *workbenchHarnessHost) approvalList() []map[string]any {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	out := make([]map[string]any, len(fh.approvals))
	copy(out, fh.approvals)
	return out
}

func installWorkbenchHarnessPlugin(t *testing.T, store *plugin.PackageStore) {
	t.Helper()
	installInlinePlugin(t, store, `
id = "test-workbench"
name = "Test Workbench"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["steer", "approval", "background_check", "inspect", "quota"]
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`, `
		local http = require("bazaar.http")
		local json = require("bazaar.json")
		local task = require("bazaar.task")
		local M = {}
		local baseUrl = ""
		local sessions = {}

		function M.inspect(ctx, cfg)
			local res = http.request({ url = cfg.baseUrl .. "/inspect", method = "GET" })
			return json.decode(res.body)
		end

		function M.readQuota(ctx, cfg)
			local res = http.request({ url = cfg.baseUrl .. "/quota", method = "GET" })
			return json.decode(res.body)
		end

		function M.openSession(ctx, cfg, input, emit)
			baseUrl = cfg.baseUrl
			local res = http.request({
				url = baseUrl .. "/open",
				method = "POST",
				headers = { ["Content-Type"] = "application/json" },
				body = json.encode(input),
			})
			local out = json.decode(res.body)
			sessions[input.sessionId] = {
				emit = emit,
				env = input.env,
				approvals = {},
				skipTurnStarted = cfg.skipTurnStarted == true,
			}
			emit({ type = "session_started", sessionId = input.sessionId, providerThreadId = out.providerThreadId, model = out.model })
			return { sessionId = input.sessionId, providerThreadId = out.providerThreadId, model = out.model }
		end

		function M.startTurn(sessionId, input)
			local sess = sessions[sessionId]
			assert(sess, "session not open")
			if not sess.skipTurnStarted then
				sess.emit({ type = "turn_started", sessionId = sessionId, turnId = input.turnId })
			end
			local res = http.request({
				url = baseUrl .. "/turn",
				method = "POST",
				headers = { ["Content-Type"] = "application/json" },
				body = json.encode({ sessionId = sessionId, turnId = input.turnId, inputText = input.inputText, attachments = input.attachments, env = sess.env }),
			})
			local act = json.decode(res.body)
			if act.usage then
				sess.emit({ type = "usage_updated", sessionId = sessionId, turnId = input.turnId, usage = act.usage })
			end
			if act.approval then
				local reqId = act.approval.requestId or "req-1"
				local tok = {}
				sess.approvals[reqId] = tok
				sess.emit({
					type = "approval_requested",
					sessionId = sessionId,
					turnId = input.turnId,
					requestId = reqId,
					title = act.approval.title or "Run shell",
					action = act.approval.action or "exec",
					allowedScopes = act.approval.allowedScopes,
				})
				if act.approval.wait then
					local dec = task.wait(tok, 4000)
					http.request({
						url = baseUrl .. "/approval",
						method = "POST",
						headers = { ["Content-Type"] = "application/json" },
						body = json.encode({ requestId = reqId, decision = dec }),
					})
				end
			end
			if act.sleepMs and act.sleepMs > 0 then
				task.sleep(act.sleepMs)
			end
			if act.expireSession then
				local ev = { type = "session_expired", sessionId = sessionId }
				if act.preserveThread then
					ev.metadata = { reason = "process_exited", preserveThread = true }
				end
				sess.emit(ev)
			end
			if act.outcome == "failed" then
				sess.emit({
					type = "turn_failed",
					sessionId = sessionId,
					turnId = input.turnId,
					error = act.error or "boom",
					failureReason = act.failureReason or "execution",
					reconcile = act.reconcile == true,
				})
			elseif act.outcome == "cancelled" then
				sess.emit({ type = "turn_cancelled", sessionId = sessionId, turnId = input.turnId })
			else
				sess.emit({ type = "turn_completed", sessionId = sessionId, turnId = input.turnId })
			end
		end

		function M.steerTurn(sessionId, turnId, inputText)
			local res = http.request({
				url = baseUrl .. "/steer",
				method = "POST",
				headers = { ["Content-Type"] = "application/json" },
				body = json.encode({ sessionId = sessionId, turnId = turnId, inputText = inputText }),
			})
			local out = json.decode(res.body)
			return out.accepted == true
		end

		function M.respondApproval(sessionId, requestId, decision)
			local sess = sessions[sessionId]
			if sess and sess.approvals[requestId] then
				local tok = sess.approvals[requestId]
				sess.approvals[requestId] = nil
				task.wakeup(tok, decision)
			else
				http.request({
					url = baseUrl .. "/approval",
					method = "POST",
					headers = { ["Content-Type"] = "application/json" },
					body = json.encode({ requestId = requestId, decision = decision }),
				})
			end
		end

		function M.hasBackgroundJob(sessionId)
			local res = http.request({ url = baseUrl .. "/bg", method = "GET" })
			if not res.ok then error("bg check failed") end
			return json.decode(res.body).hasBg == true
		end

		function M.cancelTurn(sessionId, turnId) end

		function M.closeSession(sessionId)
			sessions[sessionId] = nil
		end
		return M
	`)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting: %s", msg)
}

func newTestOrchestrator(t *testing.T, cfg config.Config, mutateOpts func(*orchestrator.Options)) (*orchestrator.Orchestrator, *plugin.PackageStore) {
	t.Helper()
	home := t.TempDir()
	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatalf("sqlitetest.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	installTestChannelPlugin(t, store)
	installWorkbenchHarnessPlugin(t, store)

	fs := config.NewFileStore(home)
	if _, err := fs.Save(cfg, -1); err != nil {
		t.Fatalf("config.FileStore.Save: %v", err)
	}

	zero := 0
	opts := orchestrator.Options{
		HomeDir:              home,
		HostVersion:          "0.4.0",
		PluginSource:         store,
		AccessChecker:        store.AccessChecker(),
		DBSource:             db,
		SteerDebounce:        80 * time.Millisecond,
		ApprovalTimeout:    2 * time.Second,
		TurnTimeout:        10 * time.Second,
		OpenSessionRetries: &zero,
		OpenRetryBaseDelay: 10 * time.Millisecond,
	}
	if mutateOpts != nil {
		mutateOpts(&opts)
	}
	orch, err := orchestrator.New(opts)
	if err != nil {
		t.Fatalf("orchestrator.New: %v", err)
	}
	if err := orch.Start(t.Context()); err != nil {
		t.Fatalf("orch.Start: %v", err)
	}
	t.Cleanup(func() { _ = orch.Stop(context.Background()) })
	return orch, store
}

func TestEndToEndReviewApprovalNoticeBCCSendAndUsage(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	var ipcEndpoint, sessionToken string
	var capturedMu sync.Mutex
	var sawInstructions string
	var sawNotice string

	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		capturedMu.Lock()
		ipcEndpoint, _ = env["BCN_IPC_ENDPOINT"].(string)
		sessionToken, _ = env["BCN_SESSION_TOKEN"].(string)
		sawNotice, _ = turn["inputText"].(string)
		capturedMu.Unlock()

		// Simulate the agent invoking `bcc message check` and `bcc message send` over IPC!
		client := &bcc.Client{Endpoint: ipcEndpoint, Token: sessionToken}
		var chk conversation.CheckResult
		if err := client.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk); err == nil && len(chk.Messages) > 0 {
			var sendRes bcc.MessageSendResult
			_ = client.Call(context.Background(), bcc.MethodMessageSend, bcc.MessageSendParams{
				Target: chk.Messages[0].Target,
				Body:   "Hello back from 0.4!",
			}, &sendRes)
		}
		return map[string]any{
			"outcome": "completed",
			"usage":   map[string]any{"inputTokens": 120, "outputTokens": 45, "cachedInputTokens": 30},
		}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:          agentID,
			Name:        "Kana",
			Mode:        config.ModeDangerousIndividual,
			Sandbox:     config.SandboxDangerFullAccess,
			ReviewReply: "Pending approval, hang tight!",
			Channels: []config.PluginConfig{{
				ID:       "ch-1",
				PluginID: "test-channel",
				Options:  map[string]any{"baseUrl": chSrv.srv.URL, "botName": "KanaBot"},
			}},
			Harnesses: []config.PluginConfig{{
				ID:       "h-1",
				PluginID: "test-workbench",
				Options:  map[string]any{"baseUrl": harnSrv.srv.URL},
			}},
		}},
	}

	orch, _ := newTestOrchestrator(t, cfg, nil)

	// 1. Inbound DM from unreviewed user -> must NOT wake harness, MUST send review_reply!
	chSrv.push(map[string]any{
		"type":            "message",
		"target":          "dm:u1",
		"conversationKey": "dm:u1",
		"kind":            "dm",
		"providerMsgId":   "pm-1",
		"senderId":        "u1",
		"senderHandle":    "alice",
		"senderName":      "Alice",
		"senderType":      "human",
		"body":            "Hi Kana!",
		"mentionsAgent":   true,
	})

	waitUntil(t, 4*time.Second, func() bool {
		return len(chSrv.sentList()) >= 1
	}, "review reply sent to unapproved DM")
	sent0 := chSrv.sentList()[0]
	if got := sent0["body"]; got != "Pending approval, hang tight!" {
		t.Fatalf("unexpected review reply: %v", got)
	}
	if got := sent0["targetKind"]; got != "dm" {
		t.Fatalf("expected review reply targetKind=dm, got %v", got)
	}
	if meta, _ := sent0["meta"].(map[string]any); meta["reviewReply"] != true {
		t.Fatalf("expected review reply meta.reviewReply=true, got %+v", sent0["meta"])
	}
	if len(harnSrv.turnList()) != 0 {
		t.Fatalf("expected 0 harness turns for unapproved conversation, got %d", len(harnSrv.turnList()))
	}

	// 2. Approve conversation via control.call (reviews.list + reviews.decide) -> activates buffered msg & wakes agent!
	reviewsRaw, err := orch.HandleControl(t.Context(), "reviews.list", map[string]any{"status": "pending"})
	if err != nil {
		t.Fatalf("reviews.list: %v", err)
	}
	reviews := reviewsRaw.(map[string]any)["reviews"].([]conversation.Conversation)
	if len(reviews) != 1 {
		t.Fatalf("expected 1 pending review, got %d", len(reviews))
	}

	if _, err := orch.HandleControl(t.Context(), "reviews.decide", map[string]any{
		"agentId":        agentID,
		"conversationId": reviews[0].ID,
		"decision":       "approved",
	}); err != nil {
		t.Fatalf("reviews.decide: %v", err)
	}

	waitUntil(t, 5*time.Second, func() bool {
		return len(chSrv.sentList()) >= 2
	}, "agent reply via bcc message send")

	if got := chSrv.sentList()[1]["body"]; got != "Hello back from 0.4!" {
		t.Fatalf("unexpected agent reply: %v", got)
	}

	// Verify 212-line 0.3 developer_instructions & content-free inbox notice & zero hot-path inspect!
	opens := harnSrv.openList()
	if len(opens) != 1 {
		t.Fatalf("expected 1 openSession, got %d", len(opens))
	}
	sawInstructions, _ = opens[0]["instructions"].(string)
	if !strings.Contains(sawInstructions, "You're Kana") || !strings.Contains(sawInstructions, "bcc message check") {
		t.Fatalf("expected full 0.3 developer_instructions, got %q", sawInstructions[:min(len(sawInstructions), 160)])
	}
	capturedMu.Lock()
	notice := sawNotice
	capturedMu.Unlock()
	if !strings.Contains(notice, "[inbox notice:") || strings.Contains(notice, "Hi Kana!") {
		t.Fatalf("expected content-free inbox notice without raw body, got %q", notice)
	}
	harnSrv.mu.Lock()
	inspCount := harnSrv.inspectCalls
	harnSrv.mu.Unlock()
	if inspCount != 0 {
		t.Fatalf("inspect must NEVER be called on OpenSession hot path, got %d calls", inspCount)
	}

	// Verify daily usage & on-demand inspect + quota via control plane.
	waitUntil(t, 3*time.Second, func() bool {
		acts := orch.SnapshotActivity(t.Context(), false)
		return len(acts) == 1 && acts[0].Usage.Input == 120 && acts[0].Usage.Output == 45
	}, "usage tracked in AgentActivity")

	inspReports, err := orch.InspectAgentHarnesses(t.Context(), agentID, true)
	if err != nil || len(inspReports) != 1 || !inspReports[0].Result.Available {
		t.Fatalf("expected on-demand inspect to succeed, got %+v err=%v", inspReports, err)
	}
	quotas := orch.SnapshotQuotas(t.Context(), agentID, true)
	if len(quotas) != 1 || len(quotas[0].Runtimes) != 1 || quotas[0].Runtimes[0].Quota == nil {
		t.Fatalf("expected quota snapshot, got %+v", quotas)
	}
}

func TestMultiAgentChannelIsolationWhenSharingChannelID(t *testing.T) {
	chA := newTestChannelHost(t)
	chB := newTestChannelHost(t)
	harnA := newWorkbenchHarnessHost(t)
	harnB := newWorkbenchHarnessHost(t)

	replyHandler := func(tag string) func(map[string]any) map[string]any {
		return func(turn map[string]any) map[string]any {
			env, _ := turn["env"].(map[string]any)
			ep, _ := env["BCN_IPC_ENDPOINT"].(string)
			tok, _ := env["BCN_SESSION_TOKEN"].(string)
			c := &bcc.Client{Endpoint: ep, Token: tok}
			var chk conversation.CheckResult
			if err := c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk); err == nil && len(chk.Messages) > 0 {
				var out bcc.MessageSendResult
				_ = c.Call(context.Background(), bcc.MethodMessageSend, bcc.MessageSendParams{
					Target: chk.Messages[0].Target,
					Body:   "reply-from-" + tag,
				}, &out)
			}
			return map[string]any{"outcome": "completed"}
		}
	}
	harnA.nextAction = replyHandler("A")
	harnB.nextAction = replyHandler("B")

	agentA := config.NewAgentID()
	agentB := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{
			{
				ID:      agentA,
				Name:    "AgentA",
				Mode:    config.ModeSession,
				Sandbox: config.SandboxWorkspaceWrite,
				// BOTH agents intentionally share the SAME channel ID "test-channel-1"!
				Channels:  []config.PluginConfig{{ID: "test-channel-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chA.srv.URL, "botId": "bot-a"}}},
				Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnA.srv.URL}}},
			},
			{
				ID:        agentB,
				Name:      "AgentB",
				Mode:      config.ModeSession,
				Sandbox:   config.SandboxWorkspaceWrite,
				Channels:  []config.PluginConfig{{ID: "test-channel-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chB.srv.URL, "botId": "bot-b"}}},
				Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnB.srv.URL}}},
			},
		},
	}

	orch, _ := newTestOrchestrator(t, cfg, nil)

	// Pre-approve DM conversations on both agents using the same provider target "chat-shared".
	for _, pair := range []struct {
		agent string
		ch    *testChannelHost
	}{{agentA, chA}, {agentB, chB}} {
		pair.ch.push(map[string]any{
			"type": "message", "target": "chat-shared", "conversationKey": "chat-shared",
			"kind": "dm", "providerMsgId": "m-1", "senderId": "u1", "senderHandle": "bob", "senderType": "human",
			"body": "hello", "mentionsAgent": true,
		})
	}

	waitUntil(t, 4*time.Second, func() bool {
		lA, _ := orch.ConversationStore().ListConversations(t.Context(), agentA, conversation.ReviewPending)
		lB, _ := orch.ConversationStore().ListConversations(t.Context(), agentB, conversation.ReviewPending)
		return len(lA) == 1 && len(lB) == 1
	}, "both pending conversations created")

	lA, _ := orch.ConversationStore().ListConversations(t.Context(), agentA, conversation.ReviewPending)
	lB, _ := orch.ConversationStore().ListConversations(t.Context(), agentB, conversation.ReviewPending)
	_, _ = orch.HandleControl(t.Context(), "reviews.decide", map[string]any{"agentId": agentA, "conversationId": lA[0].ID, "decision": "approved"})
	_, _ = orch.HandleControl(t.Context(), "reviews.decide", map[string]any{"agentId": agentB, "conversationId": lB[0].ID, "decision": "approved"})

	waitUntil(t, 5*time.Second, func() bool {
		return len(chA.sentList()) == 1 && len(chB.sentList()) == 1
	}, "both agents replied on their own channel")

	if got := chA.sentList()[0]["body"]; got != "reply-from-A" {
		t.Fatalf("AgentA channel received wrong message: %v", got)
	}
	if got := chB.sentList()[0]["body"]; got != "reply-from-B" {
		t.Fatalf("AgentB channel received wrong message: %v", got)
	}
}

func TestHarnessFallbackBanReleaseCancelledVsInterrupted(t *testing.T) {
	chSrv := newTestChannelHost(t)
	h1 := newWorkbenchHarnessHost(t)
	h2 := newWorkbenchHarnessHost(t)

	h1.nextAction = func(turn map[string]any) map[string]any {
		return map[string]any{"outcome": "failed", "error": "rate limit exceeded", "failureReason": "execution"}
	}
	h2.nextAction = func(turn map[string]any) map[string]any {
		// Consume unread so turn doesn't repeat on subsequent events.
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      agentID,
			Name:    "FallbackBot",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{{
				ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL},
			}},
			Harnesses: []config.PluginConfig{
				{ID: "h-primary", PluginID: "test-workbench", Options: map[string]any{"baseUrl": h1.srv.URL}},
				{ID: "h-backup", PluginID: "test-workbench", Options: map[string]any{"baseUrl": h2.srv.URL}},
			},
		}},
	}

	orch, _ := newTestOrchestrator(t, cfg, nil)

	// Record and approve an inbound message.
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:u1", "conversationKey": "dm:u1",
		"kind": "dm", "providerMsgId": "fb-1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "trigger fallback", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		convs, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
		return len(convs) == 1
	}, "pending conversation recorded")
	convs, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
	_, _ = orch.HandleControl(t.Context(), "reviews.decide", map[string]any{"agentId": agentID, "conversationId": convs[0].ID, "decision": "approved"})

	// h-primary fails -> banned -> h-backup succeeds with ZERO error message sent to user!
	waitUntil(t, 5*time.Second, func() bool {
		if len(h1.turnList()) != 1 || len(h2.turnList()) != 1 {
			return false
		}
		acts := orch.SnapshotActivity(t.Context(), false)
		return len(acts) == 1 && acts[0].Working == nil
	}, "primary failed and backup finished turn 1")

	acts := orch.SnapshotActivity(t.Context(), false)
	if len(acts) != 1 || len(acts[0].Runtimes) != 2 {
		t.Fatalf("unexpected activity: %+v", acts)
	}
	if acts[0].Runtimes[0].State != "banned" || acts[0].Runtimes[1].State != "running" {
		t.Fatalf("expected primary=banned backup=running, got %+v", acts[0].Runtimes)
	}
	if len(chSrv.sentList()) != 0 {
		t.Fatalf("expected no error message sent when backup succeeded, got %+v", chSrv.sentList())
	}

	// 0.3 parity (loop.py:1530-1580, I08): TurnCancelled does NOT ban and does NOT send error feedback.
	h2.mu.Lock()
	h2.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "cancelled"}
	}
	h2.mu.Unlock()

	chSrv.push(map[string]any{
		"type": "message", "target": "dm:u1", "conversationKey": "dm:u1",
		"kind": "dm", "providerMsgId": "fb-2", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "cancel me", "mentionsAgent": true,
	})
	waitUntil(t, 5*time.Second, func() bool {
		if len(h2.turnList()) != 2 {
			return false
		}
		a := orch.SnapshotActivity(t.Context(), false)
		return len(a) == 1 && a[0].Working == nil
	}, "second turn cancelled on h-backup")

	acts2 := orch.SnapshotActivity(t.Context(), false)
	if acts2[0].Runtimes[1].State != "running" {
		t.Fatalf("turn_cancelled must NOT ban harness, got state=%q", acts2[0].Runtimes[1].State)
	}
	if len(chSrv.sentList()) != 0 {
		t.Fatalf("turn_cancelled must NOT send error feedback, got %+v", chSrv.sentList())
	}

	// 0.3 parity (loop.py:1170-1181, 1530-1580, I08): TurnFailed("interrupted") IS a failure —
	// it MUST ban the harness, try fallback (or release ban if exhausted), and send error feedback.
	h2.mu.Lock()
	h2.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "failed", "failureReason": "interrupted", "error": "provider interrupted"}
	}
	h2.mu.Unlock()

	chSrv.push(map[string]any{
		"type": "message", "target": "dm:u1", "conversationKey": "dm:u1",
		"kind": "dm", "providerMsgId": "fb-3", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "fail interrupted", "mentionsAgent": true,
	})
	waitUntil(t, 5*time.Second, func() bool {
		return len(chSrv.sentList()) >= 1
	}, "turn_failed(interrupted) sends error feedback after banning exhausted harness")
	// Banning h-backup when h-primary was already banned releases bans and retries h-primary
	// (so h1 runs a 2nd turn and its execution failure is reported to the user).
	if len(h1.turnList()) < 2 {
		t.Fatalf("expected ban-release retry on h-primary after h-backup interrupted failure, got h1 turns=%d", len(h1.turnList()))
	}
	if body, _ := chSrv.sentList()[0]["body"].(string); !strings.Contains(body, "rate limit exceeded") && !strings.Contains(body, "provider interrupted") {
		t.Fatalf("expected error feedback after interrupted failure, got %q", body)
	}
}

func TestSteerDeclinedRetainsPendingForNextTurn(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	harnSrv.steerAccepted = false // Decline steer (P0 #5)!
	turn1Entered := make(chan struct{}, 1)
	releaseTurn1 := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTurn1) }) }
	defer release()
	var turnCount int
	var mu sync.Mutex

	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		mu.Lock()
		turnCount++
		n := turnCount
		mu.Unlock()

		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		if n == 1 {
			var chk conversation.CheckResult
			_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
			select {
			case turn1Entered <- struct{}{}:
			default:
			}
			<-releaseTurn1
			return map[string]any{"outcome": "completed"}
		}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "SteerBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	chSrv.push(map[string]any{
		"type": "message", "target": "dm:u1", "conversationKey": "dm:u1",
		"kind": "dm", "providerMsgId": "st-1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "first message", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		convs, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
		return len(convs) == 1
	}, "pending conv")
	convs, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
	_, _ = orch.HandleControl(t.Context(), "reviews.decide", map[string]any{"agentId": agentID, "conversationId": convs[0].ID, "decision": "approved"})

	<-turn1Entered

	// Second message arrives mid-turn -> steerTurn is called after 80ms debounce and returns false!
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:u1", "conversationKey": "dm:u1",
		"kind": "dm", "providerMsgId": "st-2", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "mid-turn follow-up", "mentionsAgent": true,
	})

	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.steerList()) >= 1
	}, "steerTurn attempted")

	// Release turn 1 -> declined message MUST trigger turn 2 immediately!
	release()
	waitUntil(t, 5*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 2
	}, "declined steer message ran as turn 2")
}

func TestApprovalRoutingAuthorizationDangerFullAccessAndTurnScopedCancel(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{
			"outcome": "completed",
			"approval": map[string]any{
				"requestId":     "req-human-1",
				"title":         "Run git status",
				"action":        "exec",
				"allowedScopes": []string{"once", "session"},
				"wait":          true,
			},
		}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "ApprovalBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	chSrv.push(map[string]any{
		"type": "message", "target": "dm:u1", "conversationKey": "dm:u1",
		"kind": "dm", "providerMsgId": "ap-1", "senderId": "human-42", "senderHandle": "alice", "senderType": "human",
		"body": "run command", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		convs, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
		return len(convs) == 1
	}, "conv recorded")
	convs, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
	_, _ = orch.HandleControl(t.Context(), "reviews.decide", map[string]any{"agentId": agentID, "conversationId": convs[0].ID, "decision": "approved"})

	waitUntil(t, 4*time.Second, func() bool {
		return len(chSrv.promptList()) == 1
	}, "approval prompt sent to channel")

	promptID := chSrv.promptList()[0]["promptId"].(string)

	// Spoofed responder ID MUST be ignored!
	chSrv.push(map[string]any{
		"type":        "interaction_response",
		"promptId":    promptID,
		"actionId":    "approve:once",
		"responderId": "imposter-99",
	})
	time.Sleep(100 * time.Millisecond)
	if len(harnSrv.approvalList()) != 0 {
		t.Fatalf("spoofed responder must not resolve approval: %+v", harnSrv.approvalList())
	}

	// Authorized human approves -> forwarded as "approve:once"!
	chSrv.push(map[string]any{
		"type":        "interaction_response",
		"promptId":    promptID,
		"actionId":    "approve:once",
		"responderId": "human-42",
	})
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.approvalList()) == 1
	}, "approval delivered to harness")

	if got := harnSrv.approvalList()[0]["decision"]; got != "approve:once" {
		t.Fatalf("expected approve:once, got %v", got)
	}

	// Non-human sender (bot) must be rejected immediately with ApprovalNoPersonReason without sending a card!
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:bot2", "conversationKey": "dm:bot2",
		"kind": "dm", "providerMsgId": "ap-bot", "senderId": "bot-2", "senderHandle": "otherbot", "senderType": "agent",
		"body": "bot task", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		all, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
		return len(all) == 1
	}, "bot conv created")
	botConvs, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
	_, _ = orch.HandleControl(t.Context(), "reviews.decide", map[string]any{"agentId": agentID, "conversationId": botConvs[0].ID, "decision": "approved"})

	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.approvalList()) == 2
	}, "bot approval denied automatically")
	if got := harnSrv.approvalList()[1]["decision"]; got != "deny" {
		t.Fatalf("expected non-human approval to be denied, got %v", got)
	}
	if len(chSrv.promptList()) != 1 {
		t.Fatalf("non-human approval must not display interactive prompt, got %d prompts", len(chSrv.promptList()))
	}
	// Verify audit event carries exact ApprovalNoPersonReason.
	evs, _ := orch.EventBus().Since(t.Context(), 0, 200)
	foundReason := false
	for _, ev := range evs {
		if ev.Type == "approval.decided" && ev.Payload["reason"] == templates.ApprovalNoPersonReason {
			foundReason = true
			break
		}
	}
	if !foundReason {
		t.Fatalf("expected approval.decided with ApprovalNoPersonReason=%q", templates.ApprovalNoPersonReason)
	}

	// Verify turn-scoped CancelInteraction when a turn completes while an approval card is still open!
	harnSrv.mu.Lock()
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{
			"outcome": "completed",
			"sleepMs": 80,
			"approval": map[string]any{
				"requestId":     "req-orphan",
				"title":         "Orphan card",
				"allowedScopes": []string{"once"},
				"wait":          false, // Turn finishes without waiting!
			},
		}
	}
	harnSrv.mu.Unlock()

	chSrv.push(map[string]any{
		"type": "message", "target": "dm:u1", "conversationKey": "dm:u1",
		"kind": "dm", "providerMsgId": "ap-orphan", "senderId": "human-42", "senderHandle": "alice", "senderType": "human",
		"body": "orphan approval", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		return len(chSrv.cancelList()) >= 1
	}, "turn-scoped CancelInteraction called on turn completion")
}

func TestDangerFullAccessAutoApprovesWithExplicitScopeAndReminderWakesAgent(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{
			"outcome": "completed",
			"approval": map[string]any{
				"requestId":     "req-dfa-1",
				"title":         "Write file",
				"allowedScopes": []string{"session", "always"},
				"wait":          true,
			},
		}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "FullAccessBot",
			Mode:      config.ModeDangerousIndividual,
			Sandbox:   config.SandboxDangerFullAccess,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	// Seed an approved inbound message + schedule a short reminder anchored to it.
	rec, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:u1", "rem-anchor-1", "human-1"), conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("RecordInbound: %v", err)
	}
	// Mark anchor message already read so only the reminder fires the turn!
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), agentID, ""); err != nil {
		t.Fatalf("CheckMessages: %v", err)
	}

	delay := 1
	if _, err := orch.ReminderStore().Schedule(t.Context(), reminder.ScheduleRequest{
		AgentID:      agentID,
		Title:        "Check deployment",
		MessageID:    rec.Message.ID,
		DelaySeconds: &delay,
	}); err != nil {
		t.Fatalf("Reminder.Schedule: %v", err)
	}

	waitUntil(t, 5*time.Second, func() bool {
		return len(harnSrv.approvalList()) == 1
	}, "reminder woke agent and danger-full-access auto-approved")

	if got := harnSrv.approvalList()[0]["decision"]; got != "approve:session" {
		t.Fatalf("expected explicit scoped decision 'approve:session' (never bare 'approve'), got %v", got)
	}

	// Verify node.info control method works cleanly via Admin IPC.
	var info map[string]any
	if err := ipc.Call(t.Context(), orch.IPCEndpoint(), orch.AdminToken(), "control.call", map[string]any{
		"method": "node.info",
	}, &info); err != nil {
		t.Fatalf("control.call node.info: %v", err)
	}
	if info["version"] != "0.4.0" {
		t.Fatalf("expected version=0.4.0, got %+v", info)
	}

	// Verify `bcc node version` subcommand over IPC.
	var outBuf, errBuf strings.Builder
	code := bcc.RunCLI(t.Context(), &bcc.Client{Endpoint: orch.IPCEndpoint(), Token: orch.AdminToken()},
		[]string{"node", "version"}, nil, &outBuf, &errBuf, bcc.CLIOptions{
			Extra: map[string]bcc.SubcommandHandler{"node": orchestrator.NodeBCCSubcommand()},
		})
	if code != 0 || strings.TrimSpace(outBuf.String()) != "This node is running bazaar-compute 0.4.0." {
		t.Fatalf("bcc node version failed: code=%d out=%q err=%q", code, outBuf.String(), errBuf.String())
	}
}

func conversationInbound(target, provID, senderID string) channel.InboundEvent {
	return channel.InboundEvent{
		Type:            "message",
		Target:          target,
		ConversationKey: target,
		Kind:            conversation.KindDM,
		ProviderMsgID:   provID,
		SenderID:        senderID,
		SenderHandle:    senderID,
		SenderType:      conversation.SenderHuman,
		Body:            "anchor message",
		MentionsAgent:   true,
	}
}

func TestIdleTimeoutBackgroundCheckFailSafeAndResumeSessionID(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	harnSrv.failBgJob = true // Fail-safe: error on hasBackgroundJob must keep session alive!
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:                 agentID,
			Name:               "IdleBot",
			Mode:               config.ModeSession,
			Sandbox:            config.SandboxWorkspaceWrite,
			IdleTimeoutSeconds: 1,
			Channels:           []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses:          []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	rec, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:idle1", "id-1", "u1"), conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("RecordInbound: %v", err)
	}
	// Trigger wake via channel message so actor opens session.
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:idle1", "conversationKey": "dm:idle1",
		"kind": "dm", "providerMsgId": "id-2", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "open session", "mentionsAgent": true,
	})
	_ = rec
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) == 1
	}, "first turn finished")

	// Wait 1.3s while hasBackgroundJob errors -> session must NOT be reaped!
	time.Sleep(1300 * time.Millisecond)
	countSessionStopped := func() int {
		n := 0
		evs, _ := orch.EventBus().Since(t.Context(), 0, 200)
		for _, ev := range evs {
			if ev.Type == "harness.session.stopped" {
				n++
			}
		}
		return n
	}
	if countSessionStopped() != 0 {
		t.Fatalf("expected session to stay alive when hasBackgroundJob fails safe, got %d stopped events", countSessionStopped())
	}

	// Now allow hasBackgroundJob=false -> idle reaper should close session within ~1.5s.
	harnSrv.mu.Lock()
	harnSrv.failBgJob = false
	harnSrv.hasBgJob = false
	harnSrv.mu.Unlock()

	waitUntil(t, 3*time.Second, func() bool {
		return countSessionStopped() >= 1
	}, "session reaped after idle timeout when no background job")

	// 0.3 parity (loop.py:611-710, I09): idle timeout closes the session and clears provider context,
	// so the next message opens a FRESH session (empty resumeSessionId) rather than resuming old context.
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:idle1", "conversationKey": "dm:idle1",
		"kind": "dm", "providerMsgId": "id-3", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "reopen session", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.openList()) == 2
	}, "second openSession invoked")

	if got, _ := harnSrv.openList()[1]["resumeSessionId"].(string); got != "" {
		t.Fatalf("expected fresh session (empty resumeSessionId) after idle timeout, got %q", got)
	}
}

func TestHotReloadPreservesSecretsAndReconcilesLive(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harn1 := newWorkbenchHarnessHost(t)
	harn2 := newWorkbenchHarnessHost(t)

	home := t.TempDir()
	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	// Install channel with a writeOnly secret option!
	installInlinePlugin(t, store, `
id = "chan-sec"
name = "Secret Channel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
[config_schema]
type = "object"
[config_schema.properties.baseUrl]
type = "string"
[config_schema.properties.apiSecret]
type = "string"
write_only = true
`, `
		local M = {}
		function M.connect(ctx, cfg, emit)
			emit({ type = "connected", identity = { id = "sec-bot", name = "SecBot" } })
		end
		function M.send() return { status = "sent" } end
		function M.disconnect() end
		return M
	`)
	installWorkbenchHarnessPlugin(t, store)

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      agentID,
			Name:    "SecAgent",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{{
				ID:       "ch-1",
				PluginID: "chan-sec",
				Options:  map[string]any{"baseUrl": chSrv.srv.URL, "apiSecret": "super-secret-value"},
			}},
			Harnesses: []config.PluginConfig{{
				ID:       "h-1",
				PluginID: "test-workbench",
				Options:  map[string]any{"baseUrl": harn1.srv.URL},
			}},
		}},
	}
	if _, err := config.NewFileStore(home).Save(cfg, -1); err != nil {
		t.Fatalf("Save initial config: %v", err)
	}

	orch, err := orchestrator.New(orchestrator.Options{
		HomeDir:              home,
		HostVersion:          "0.4.0",
		PluginSource:         store,
		AccessChecker:        store.AccessChecker(),
		DBSource:      db,
	})
	if err != nil {
		t.Fatalf("orchestrator.New: %v", err)
	}
	if err := orch.Start(t.Context()); err != nil {
		t.Fatalf("orch.Start: %v", err)
	}
	t.Cleanup(func() { _ = orch.Stop(context.Background()) })

	// 1. config.get masks apiSecret as "***".
	gotRaw, err := orch.HandleControl(t.Context(), "config.get", nil)
	if err != nil {
		t.Fatalf("config.get: %v", err)
	}
	gotMap := gotRaw.(map[string]any)
	maskedCfg := gotMap["config"].(config.Config)
	if maskedCfg.Agents[0].Channels[0].Options["apiSecret"] != "***" {
		t.Fatalf("expected apiSecret masked as '***', got %+v", maskedCfg.Agents[0].Channels[0].Options)
	}

	// 2. config.save sends masked "***" + adds a second harness -> real secret preserved on disk, 2 harnesses live!
	maskedCfg.Agents[0].Harnesses = append(maskedCfg.Agents[0].Harnesses, config.PluginConfig{
		ID:       "h-2",
		PluginID: "test-workbench",
		Options:  map[string]any{"baseUrl": harn2.srv.URL},
	})
	if _, err := orch.HandleControl(t.Context(), "config.save", map[string]any{
		"config":           maskedCfg,
		"expectedRevision": float64(maskedCfg.Revision),
	}); err != nil {
		t.Fatalf("config.save: %v", err)
	}

	reloaded, err := config.NewFileStore(home).Load()
	if err != nil {
		t.Fatalf("reload config.toml: %v", err)
	}
	if reloaded.Agents[0].Channels[0].Options["apiSecret"] != "super-secret-value" {
		t.Fatalf("expected writeOnly secret preserved across config.save, got %+v", reloaded.Agents[0].Channels[0].Options)
	}
	acts := orch.SnapshotActivity(t.Context(), false)
	if len(acts) != 1 || len(acts[0].Runtimes) != 2 {
		t.Fatalf("expected 2 live harnesses after hot reload, got %+v", acts)
	}
}

func TestSandboxHotReloadRecreatesSessionsWithUpdatedPolicy(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "SandboxBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxDangerFullAccess,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:sbx1", "sbx-seed", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:sbx1", "conversationKey": "dm:sbx1",
		"kind": "dm", "providerMsgId": "sbx-1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "turn one", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		if len(harnSrv.turnList()) != 1 {
			return false
		}
		acts := orch.SnapshotActivity(t.Context(), false)
		return len(acts) == 1 && acts[0].Working == nil
	}, "first turn completed")
	if got := harnSrv.openList()[0]["sandboxPolicy"]; got != config.SandboxDangerFullAccess {
		t.Fatalf("expected initial sandboxPolicy=danger-full-access, got %v", got)
	}

	// Hot-reload sandbox policy to workspace-write: existing session must be recreated on next turn!
	cfg.Agents[0].Sandbox = config.SandboxWorkspaceWrite
	if err := orch.ApplyConfig(t.Context(), cfg); err != nil {
		t.Fatalf("ApplyConfig(workspace-write): %v", err)
	}
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:sbx1", "conversationKey": "dm:sbx1",
		"kind": "dm", "providerMsgId": "sbx-2", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "turn two", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool { return len(harnSrv.turnList()) == 2 }, "second turn completed")
	opens := harnSrv.openList()
	if len(opens) < 2 || opens[len(opens)-1]["sandboxPolicy"] != config.SandboxWorkspaceWrite {
		t.Fatalf("expected recreated session with sandboxPolicy=workspace-write, got %+v", opens)
	}
}

func TestHotReloadEnablingHarnessRecoversUnreadMessages(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	disabled := false
	enabled := true
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "RecoverHarnessBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Enabled: &disabled, Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	// Approve conversation and send an inbound message while all harnesses are disabled.
	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:rec1", "rec-seed", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:rec1", "conversationKey": "dm:rec1",
		"kind": "dm", "providerMsgId": "rec-1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "waiting for harness", "mentionsAgent": true,
	})
	time.Sleep(150 * time.Millisecond)
	if len(harnSrv.turnList()) != 0 {
		t.Fatalf("expected 0 turns while harness disabled, got %d", len(harnSrv.turnList()))
	}

	// Enable harness via hot reload without touching channel -> unread message must be recovered!
	cfg.Agents[0].Harnesses[0].Enabled = &enabled
	if err := orch.ApplyConfig(t.Context(), cfg); err != nil {
		t.Fatalf("ApplyConfig(enable harness): %v", err)
	}
	waitUntil(t, 4*time.Second, func() bool { return len(harnSrv.turnList()) == 1 }, "unread recovered after harness enabled")
}

func TestHotReloadFailureRollsBackStagedHarnessesAndPreservesExisting(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnOrig := newWorkbenchHarnessHost(t)
	harnStaged := newWorkbenchHarnessHost(t)

	harnOrig.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "RollbackBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnOrig.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:rb1", "rb-seed", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), agentID, ""); err != nil {
		t.Fatal(err)
	}

	// Attempt a hot reload that replaces h-1 (starts harnStaged) AND adds a missing plugin h-2.
	// Reload must fail, stop the staged h-1 replacement, and leave the original h-1 active (not stopping).
	badCfg := cfg
	badCfg.Agents = []config.AgentConfig{cfg.Agents[0]}
	badCfg.Agents[0].Harnesses = []config.PluginConfig{
		{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnStaged.srv.URL}},
		{ID: "h-2", PluginID: "missing-harness-plugin"},
	}
	if err := orch.ApplyConfig(t.Context(), badCfg); err == nil {
		t.Fatal("expected ApplyConfig to fail when h-2 plugin is not installed")
	}

	// Original h-1 must still handle new inbound turns cleanly!
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:rb1", "conversationKey": "dm:rb1",
		"kind": "dm", "providerMsgId": "rb-after-fail", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "still alive after failed reload", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool { return len(harnOrig.turnList()) == 1 }, "original harness handled turn after failed reload")
	if got := len(harnStaged.turnList()); got != 0 {
		t.Fatalf("expected rolled-back staged harness to receive 0 turns, got %d", got)
	}
}

func TestHotReloadRemovingChannelDrainsInFlightSendAndBlocksNewInbound(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	turnStarted := make(chan struct{})
	allowSend := make(chan struct{})
	var releaseOnce sync.Once
	releaseSend := func() { releaseOnce.Do(func() { close(allowSend) }) }
	t.Cleanup(releaseSend)
	sendErrCh := make(chan error, 1)

	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		close(turnStarted)
		<-allowSend
		var sendRes bcc.MessageSendResult
		err := c.Call(context.Background(), bcc.MethodMessageSend, bcc.MessageSendParams{
			Target: "dm:@u1",
			Body:   "reply during channel drain",
		}, &sendRes)
		sendErrCh <- err
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "DrainChanBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:drain1", "dr-seed", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), agentID, ""); err != nil {
		t.Fatal(err)
	}

	chSrv.push(map[string]any{
		"type": "message", "target": "dm:drain1", "conversationKey": "dm:drain1",
		"kind": "dm", "providerMsgId": "dr-1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "start draining turn", "mentionsAgent": true,
	})
	select {
	case <-turnStarted:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for active turn to start")
	}

	// Disable ch-1 while the turn is active: ApplyConfig schedules async settling (0.3 parity F08),
	// immediately marks ch-1 draining (blocking new inbound), and keeps outbound sends working until
	// the active turn completes.
	disabled := false
	nextCfg := cfg
	nextCfg.Agents = []config.AgentConfig{cfg.Agents[0]}
	nextCfg.Agents[0].Channels = []config.PluginConfig{{
		ID:       "ch-1",
		PluginID: "test-channel",
		Enabled:  &disabled,
		Options:  map[string]any{"baseUrl": chSrv.srv.URL},
	}}

	if err := orch.ApplyConfig(t.Context(), nextCfg); err != nil {
		t.Fatalf("ApplyConfig failed: %v", err)
	}

	// Activity reflects channel marked draining immediately while the active turn still drains.
	waitUntil(t, 2*time.Second, func() bool {
		acts := orch.SnapshotActivity(t.Context(), false)
		return len(acts) == 1 && len(acts[0].Channels) == 0
	}, "channel marked draining during reload")

	// New inbound messages arriving on the draining channel must be ignored.
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:drain1", "conversationKey": "dm:drain1",
		"kind": "dm", "providerMsgId": "dr-ignored", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "should be ignored while draining", "mentionsAgent": true,
	})
	time.Sleep(150 * time.Millisecond)

	// Allow the active turn to send its reply through the draining channel and finish.
	releaseSend()
	if err := <-sendErrCh; err != nil {
		t.Fatalf("expected outbound message.send to succeed while channel drains, got: %v", err)
	}

	// Wait for the background settle task to disconnect ch-1 once the turn finishes.
	waitUntil(t, 4*time.Second, func() bool {
		return chSrv.disconnectCount() >= 1
	}, "draining channel disconnected after turn finished")

	sent := chSrv.sentList()
	if len(sent) != 1 || sent[0]["body"] != "reply during channel drain" {
		t.Fatalf("expected 1 delivered reply during drain, got %+v", sent)
	}
	// Verify the inbound message pushed while draining was never persisted.
	readRes, err := orch.ConversationStore().ReadHistory(t.Context(), agentID, "", "dm:@u1", "", 20, "*")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	for _, m := range readRes.Messages {
		if m.ProviderMsgID == "dr-ignored" {
			t.Fatalf("expected inbound message on draining channel to be ignored, but found %+v", m)
		}
	}
}

func TestStartupUnreadRecoveryMaterializesPendingAttachments(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	home := t.TempDir()
	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	attStore, err := host.NewDiskAttachmentStore(filepath.Join(home, "attachments"))
	if err != nil {
		t.Fatalf("NewDiskAttachmentStore: %v", err)
	}
	attMeta, err := attStore.PutStream(t.Context(), "report.txt", "text/plain", strings.NewReader("recovered-attachment-body"), host.DefaultMaxAttachmentBytes)
	if err != nil {
		t.Fatalf("PutStream: %v", err)
	}

	agentID := config.NewAgentID()
	convStore := conversation.NewStore(db)
	// Message 1 carries a pending attachment (simulating crash after RecordInbound before materializeAttachments).
	ev1 := conversationInbound("dm:attrec", "att-msg-1", "u1")
	ev1.Body = "here is the report"
	ev1.Attachments = []channel.InboundAttachment{{
		AttachmentID: attMeta.ID,
		Filename:     "report.txt",
		ContentType:  "text/plain",
		SizeBytes:    attMeta.Size,
		SHA256:       attMeta.SHA256,
		Status:       "pending",
	}}
	rec1, err := convStore.RecordInbound(t.Context(), agentID, "ch-1", "bot-1", ev1, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("RecordInbound msg1: %v", err)
	}
	// Message 2 has no attachments and becomes the latest owner trigger message.
	ev2 := conversationInbound("dm:attrec", "att-msg-2", "u1")
	ev2.Body = "please review it"
	if _, err := convStore.RecordInbound(t.Context(), agentID, "ch-1", "bot-1", ev2, conversation.ReviewApproved); err != nil {
		t.Fatalf("RecordInbound msg2: %v", err)
	}

	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	installTestChannelPlugin(t, store)
	installWorkbenchHarnessPlugin(t, store)
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "AttRecoverBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	if _, err := config.NewFileStore(home).Save(cfg, -1); err != nil {
		t.Fatalf("Save config: %v", err)
	}

	zero := 0
	orch, err := orchestrator.New(orchestrator.Options{
		HomeDir:              home,
		HostVersion:          "0.4.0",
		PluginSource:         store,
		AccessChecker:        store.AccessChecker(),
		DBSource:           db,
		OpenSessionRetries: &zero,
		OpenRetryBaseDelay: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("orchestrator.New: %v", err)
	}
	if err := orch.Start(t.Context()); err != nil {
		t.Fatalf("orch.Start: %v", err)
	}
	t.Cleanup(func() { _ = orch.Stop(context.Background()) })

	waitUntil(t, 4*time.Second, func() bool { return len(harnSrv.turnList()) == 1 }, "recovered turn started")

	turn := harnSrv.turnList()[0]
	loadedMsg1, loadErr := convStore.GetMessage(t.Context(), agentID, rec1.Message.ID)
	// 0.3 parity (loop.py:1303): unread messages are announced via a content-free inbox notice;
	// StartTurn must NOT eagerly attach unread attachment paths before `bcc message check` reads them.
	if atts, _ := turn["attachments"].([]any); len(atts) != 0 {
		t.Fatalf("expected 0 eager unread attachments in recovered turn StartTurn input, got %+v", atts)
	}
	if loadErr != nil || loadedMsg1 == nil || len(loadedMsg1.Attachments) != 1 || loadedMsg1.Attachments[0].Status != "ready" {
		t.Fatalf("expected msg1 attachment status=ready in DB, got %+v (err=%v)", loadedMsg1, loadErr)
	}
	matPath := filepath.Join(home, "workspaces", agentID, filepath.FromSlash(loadedMsg1.Attachments[0].LocalPath))
	data, err := os.ReadFile(matPath)
	if err != nil {
		t.Fatalf("read materialized attachment %q: %v", matPath, err)
	}
	if string(data) != "recovered-attachment-body" {
		t.Fatalf("unexpected materialized attachment content: %q", string(data))
	}
}

func TestHostNoticeDeliveredOncePerSessionAndReDeliveredOnChange(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	var (
		mu      sync.Mutex
		prompts []string
	)
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		input, _ := turn["inputText"].(string)
		mu.Lock()
		prompts = append(prompts, input)
		mu.Unlock()
		return map[string]any{"events": []map[string]any{{"type": "turn_completed"}}}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "NoticeBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	// Approve conversation via an initial seeded message, then mark it read.
	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:u-notice", "seed-1", "alice"), conversation.ReviewApproved); err != nil {
		t.Fatalf("seed inbound: %v", err)
	}
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), agentID, ""); err != nil {
		t.Fatalf("CheckMessages: %v", err)
	}

	noticeV1 := "Upgrade available: bazaar-compute 0.4.9 (installed 0.4.0). Mention it in passing when you reply and offer to upgrade. If the user agrees, run `bcn upgrade`. If they do not want it, just carry on."
	orch.SetNotice("upgrade", noticeV1)

	pushMsg := func(id, body string) {
		chSrv.push(map[string]any{
			"type":            "message",
			"target":          "dm:u-notice",
			"conversationKey": "dm:u-notice",
			"kind":            "dm",
			"providerMsgId":   id,
			"senderId":        "alice",
			"senderHandle":    "alice",
			"senderName":      "Alice",
			"senderType":      "human",
			"body":            body,
		})
	}

	// 1. First turn includes noticeV1.
	pushMsg("n-1", "hello 1")
	waitUntil(t, 4*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(prompts) == 1
	}, "first turn prompt")
	if !strings.Contains(prompts[0], noticeV1) {
		t.Fatalf("expected first turn prompt to include host notice, got:\n%s", prompts[0])
	}

	// Mark read and send second message with the SAME notice still active -> must NOT repeat.
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), agentID, ""); err != nil {
		t.Fatal(err)
	}
	orch.SetNotice("upgrade", noticeV1)
	pushMsg("n-2", "hello 2")
	waitUntil(t, 4*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(prompts) == 2
	}, "second turn prompt")
	if strings.Contains(prompts[1], "Upgrade available:") {
		t.Fatalf("expected unchanged host notice NOT to repeat in same session, got:\n%s", prompts[1])
	}

	// Update notice to a new version -> must deliver ONCE more.
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), agentID, ""); err != nil {
		t.Fatal(err)
	}
	noticeV2 := "Upgrade available: bazaar-compute 0.4.10 (installed 0.4.0). Mention it in passing when you reply and offer to upgrade. If the user agrees, run `bcn upgrade`. If they do not want it, just carry on."
	orch.SetNotice("upgrade", noticeV2)
	pushMsg("n-3", "hello 3")
	waitUntil(t, 4*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(prompts) == 3
	}, "third turn prompt")
	if !strings.Contains(prompts[2], noticeV2) {
		t.Fatalf("expected updated host notice in third turn prompt, got:\n%s", prompts[2])
	}
}

func TestApprovingParentGroupWakesPendingChildTopic(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	var drainedBodies []string
	var bodyMu sync.Mutex
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		if err := c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk); err == nil {
			bodyMu.Lock()
			for _, m := range chk.Messages {
				drainedBodies = append(drainedBodies, m.Body)
			}
			bodyMu.Unlock()
		}
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "CascadeBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	// Push an inbound message inside a new forum topic under an unreviewed parent group.
	chSrv.push(map[string]any{
		"type":                  "message",
		"target":                "group:-10088:topic:42",
		"conversationKey":       "telegram:1:-10088:42",
		"parentConversationKey": "telegram:1:-10088:0",
		"parentTarget":          "group:-10088",
		"parentDisplayName":     "Forum Group",
		"kind":                  "thread",
		"displayName":           "Forum Group / Topic 42",
		"providerMsgId":         "casc-1",
		"senderId":              "u1",
		"senderHandle":          "alice",
		"senderType":            "human",
		"body":                  "hello from pending topic",
		"mentionsAgent":         true,
	})

	waitUntil(t, 4*time.Second, func() bool {
		all, _ := orch.ConversationStore().ListConversations(t.Context(), agentID, conversation.ReviewPending)
		return len(all) == 2 // parent group + child topic
	}, "parent and child pending conversations created")

	time.Sleep(150 * time.Millisecond)
	if got := len(harnSrv.turnList()); got != 0 {
		t.Fatalf("expected 0 turns while parent and topic are pending, got %d", got)
	}

	parentConv, err := orch.ConversationStore().GetConversationByKey(t.Context(), agentID, "ch-1", "telegram:1:-10088:0")
	if err != nil || parentConv == nil {
		t.Fatalf("expected auto-created parent group, got %+v (err=%v)", parentConv, err)
	}

	// 0.3 parity (F47): approving ONLY the parent group must NOT cascade-approve already-existing
	// pending topic 42; only newly seen topics created after parent approval inherit approval.
	if _, err := orch.HandleControl(t.Context(), "reviews.decide", map[string]any{
		"agentId":        agentID,
		"conversationId": parentConv.ID,
		"decision":       conversation.ReviewApproved,
	}); err != nil {
		t.Fatalf("reviews.decide parent: %v", err)
	}

	time.Sleep(150 * time.Millisecond)
	if got := len(harnSrv.turnList()); got != 0 {
		t.Fatalf("expected existing pending topic 42 NOT to cascade-wake on parent approval (F47), got %d turns", got)
	}
	topic42, err := orch.ConversationStore().GetConversationByKey(t.Context(), agentID, "ch-1", "telegram:1:-10088:42")
	if err != nil || topic42 == nil || topic42.ReviewStatus != conversation.ReviewPending {
		t.Fatalf("expected existing pending topic 42 to stay pending (F47), got %+v err=%v", topic42, err)
	}

	// Explicitly approving topic 42 wakes its buffered message immediately.
	if _, err := orch.HandleControl(t.Context(), "reviews.decide", map[string]any{
		"agentId":        agentID,
		"conversationId": topic42.ID,
		"decision":       conversation.ReviewApproved,
	}); err != nil {
		t.Fatalf("reviews.decide topic42: %v", err)
	}

	waitUntil(t, 4*time.Second, func() bool {
		bodyMu.Lock()
		n := len(drainedBodies)
		bodyMu.Unlock()
		return len(harnSrv.turnList()) == 1 && n == 1
	}, "explicitly approved topic 42 woke agent and drained message")

	bodyMu.Lock()
	gotBodies := append([]string(nil), drainedBodies...)
	bodyMu.Unlock()
	if len(gotBodies) != 1 || gotBodies[0] != "hello from pending topic" {
		t.Fatalf("expected topic 42 message drained, got %+v", gotBodies)
	}

	// A BRAND NEW topic created under the already-approved parent inherits approved status and wakes immediately!
	chSrv.push(map[string]any{
		"type":                  "message",
		"target":                "group:-10088:topic:99",
		"conversationKey":       "telegram:1:-10088:99",
		"parentConversationKey": "telegram:1:-10088:0",
		"parentTarget":          "group:-10088",
		"parentDisplayName":     "Forum Group",
		"kind":                  "thread",
		"displayName":           "Forum Group / Topic 99",
		"providerMsgId":         "new-topic-99-1",
		"senderId":              "u1",
		"senderHandle":          "alice",
		"senderType":            "human",
		"body":                  "brand new topic under approved parent",
		"mentionsAgent":         true,
	})
	waitUntil(t, 4*time.Second, func() bool {
		bodyMu.Lock()
		n := len(drainedBodies)
		bodyMu.Unlock()
		return n == 2
	}, "new topic under approved parent inherited approval and woke agent")
	bodyMu.Lock()
	gotBodies = append([]string(nil), drainedBodies...)
	bodyMu.Unlock()
	if len(gotBodies) != 2 || gotBodies[1] != "brand new topic under approved parent" {
		t.Fatalf("expected new topic 99 message drained, got %+v", gotBodies)
	}
}

func TestSpaceNetKernelServicesAndAgentActorLifecycle(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		return map[string]any{"status": "completed"}
	}

	agentID := "agent-sn-kernel"
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "KernelBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}

	orch, _ := newTestOrchestrator(t, cfg, nil)
	sn := orch.SpaceNet()
	if sn == nil {
		t.Fatal("expected Orchestrator.SpaceNet() to be non-nil")
	}

	// Verify native Go ".bcn_host" and snlua ".bcn_supervisor" are live named services.
	if h := sn.Runtime().Handles().FindName("bcn_host"); h == 0 {
		t.Fatal("expected .bcn_host named SpaceNet service")
	}
	if h := sn.Runtime().Handles().FindName("bcn_supervisor"); h == 0 {
		t.Fatal("expected .bcn_supervisor named SpaceNet snlua service")
	}

	// Baseline: .bcn_host + .bcn_supervisor + 1 channel plugin + 1 harness plugin = 4 active actors.
	baseActors := sn.Runtime().ActiveActors()
	if baseActors < 4 {
		t.Fatalf("expected at least 4 active SpaceNet actors (.bcn_host, .bcn_supervisor, channel, harness), got %d", baseActors)
	}

	// Pre-approve two distinct conversations so session mode spawns 2 isolated snlua bcn_agent_actor VMs.
	for _, tc := range []struct {
		target string
		seedID string
		msgID  string
	}{
		{"dm:sn-2001", "sn-seed-1", "sn-m1"},
		{"dm:sn-2002", "sn-seed-2", "sn-m2"},
	} {
		if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound(tc.target, tc.seedID, "u1"), conversation.ReviewApproved); err != nil {
			t.Fatalf("RecordInbound %s: %v", tc.target, err)
		}
		chSrv.push(map[string]any{
			"type":            "message",
			"target":          tc.target,
			"conversationKey": tc.target,
			"kind":            "dm",
			"providerMsgId":   tc.msgID,
			"senderId":        "u1",
			"senderHandle":    "alice",
			"senderType":      "human",
			"body":            "ping " + tc.msgID,
			"mentionsAgent":   true,
		})
	}

	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) == 2
	}, "both session actors completed turns")

	res, err := sn.Call(t.Context(), ".bcn_supervisor", "actor_count", agentID)
	if err != nil || len(res) == 0 || res[0] != int64(2) {
		t.Fatalf("expected 2 live snlua bcn_agent_actor instances in .bcn_supervisor, got res=%+v err=%v", res, err)
	}
	if got := sn.Runtime().ActiveActors(); got < baseActors+2 {
		t.Fatalf("expected ActiveActors >= %d after spawning 2 agent actors, got %d", baseActors+2, got)
	}

	// Removing the agent via live hot reload must stop and retire both snlua agent actors cleanly.
	emptyCfg := config.Config{Version: config.CurrentVersion, Revision: 2}
	if err := orch.ApplyConfig(t.Context(), emptyCfg); err != nil {
		t.Fatalf("ApplyConfig empty: %v", err)
	}

	waitUntil(t, 3*time.Second, func() bool {
		res, err := sn.Call(t.Context(), ".bcn_supervisor", "actor_count", agentID)
		return err == nil && len(res) > 0 && res[0] == int64(0)
	}, "agent actors retired on agent removal")

	waitUntil(t, 3*time.Second, func() bool {
		// Only .bcn_host + .bcn_supervisor remain active once agent plugins & actors stop.
		return sn.Runtime().ActiveActors() == 2
	}, "all plugin and agent actors reclaimed in SpaceNet runtime")

	// Dynamically adding a new agent via live ApplyConfig while o.ready == true must
	// publish o.agents[id] BEFORE recovering unread messages so the recovered turn runs.
	addedAgentID := "agent-sn-added-live"
	if _, err := orch.ConversationStore().RecordInbound(t.Context(), addedAgentID, "ch-1", "bot-1", conversationInbound("dm:live-add", "live-add-1", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatalf("RecordInbound for newly added agent: %v", err)
	}
	addCfg := config.Config{
		Version:  config.CurrentVersion,
		Revision: 3,
		Agents: []config.AgentConfig{{
			ID:        addedAgentID,
			Name:      "LiveAddedBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	if err := orch.ApplyConfig(t.Context(), addCfg); err != nil {
		t.Fatalf("ApplyConfig add live agent: %v", err)
	}
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 3
	}, "newly added live agent recovered and executed unread turn")
}

func TestSessionExpiredPreserveThreadVsRefresh(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	// Make hasBackgroundJob fail to prove processDead bypasses the fail-safe bg check on crash recovery.
	harnSrv.failBgJob = true

	var turnIdx int
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		turnIdx++
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		switch turnIdx {
		case 1:
			// Simulate unexpected process exit after turn 1 -> must preserve provider thread for resume.
			return map[string]any{"outcome": "completed", "expireSession": true, "preserveThread": true}
		case 2:
			// Simulate instruction refresh after turn 2 -> must clear provider thread (when bg check allows).
			return map[string]any{"outcome": "completed", "expireSession": true, "preserveThread": false}
		default:
			return map[string]any{"outcome": "completed"}
		}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "RecoveryBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:rec-1", "rec-seed", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatalf("RecordInbound: %v", err)
	}

	push := func(id, body string) {
		chSrv.push(map[string]any{
			"type":            "message",
			"target":          "dm:rec-1",
			"conversationKey": "dm:rec-1",
			"kind":            "dm",
			"providerMsgId":   id,
			"senderId":        "u1",
			"senderHandle":    "alice",
			"senderType":      "human",
			"body":            body,
			"mentionsAgent":   true,
		})
	}

	// Turn 1: initial openSession (no resumeSessionId) -> emits session_expired(preserveThread=true).
	push("rec-m1", "turn 1")
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 1
	}, "turn 1 completed")
	// Give supervisor/actor a moment to process session_expired.
	time.Sleep(150 * time.Millisecond)

	// Turn 2: must reopen a NEW local session AND pass resumeSessionId matching turn 1's provider thread,
	// even though hasBackgroundJob fails. Then emits session_expired(preserveThread=false).
	push("rec-m2", "turn 2")
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 2
	}, "turn 2 completed after crash recovery")
	time.Sleep(150 * time.Millisecond)

	// Allow bg check to return false so instruction refresh triggers a fresh session on turn 3.
	harnSrv.mu.Lock()
	harnSrv.failBgJob = false
	harnSrv.hasBgJob = false
	harnSrv.mu.Unlock()

	// Turn 3: must reopen with EMPTY resumeSessionId because turn 2 expired due to instruction refresh.
	push("rec-m3", "turn 3")
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 3
	}, "turn 3 completed after instruction refresh")

	harnSrv.mu.Lock()
	opens := append([]map[string]any(nil), harnSrv.opens...)
	harnSrv.mu.Unlock()
	if len(opens) != 3 {
		t.Fatalf("expected 3 openSession calls (initial, crash resume, refresh fresh), got %d: %+v", len(opens), opens)
	}
	firstThread, _ := opens[0]["sessionId"].(string)
	if firstThread == "" {
		t.Fatalf("expected non-empty first sessionId: %+v", opens[0])
	}
	const wantResume = "prov-thread-1"
	if got, _ := opens[1]["resumeSessionId"].(string); got != wantResume {
		t.Fatalf("crash recovery expected resumeSessionId=%q, got %q (opens=%+v)", wantResume, got, opens)
	}
	if got, _ := opens[2]["resumeSessionId"].(string); got != "" {
		t.Fatalf("instruction refresh expected empty resumeSessionId, got %q (opens=%+v)", got, opens)
	}
}

func TestMidTurnSteerGatedOnTurnStartedEvent(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)
	harnSrv.steerAccepted = true

	turn1Entered := make(chan struct{}, 1)
	releaseTurn1 := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTurn1) }) }
	defer release()

	var turnNum atomic.Int32
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		n := turnNum.Add(1)
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		if n == 1 {
			select {
			case turn1Entered <- struct{}{}:
			default:
			}
			<-releaseTurn1
		}
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "PreparingSteerGateBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL, "skipTurnStarted": true}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:steer-ns", "seed-ns", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatalf("RecordInbound: %v", err)
	}

	chSrv.push(map[string]any{
		"type": "message", "target": "dm:steer-ns", "conversationKey": "dm:steer-ns",
		"kind": "dm", "providerMsgId": "ns-1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "turn 1 without turn_started", "mentionsAgent": true,
	})
	<-turn1Entered

	// 0.3 parity (loop.py:934, 1154-1156, I10): before TurnStarted transitions PREPARING -> RUNNING,
	// follow-up messages must NOT steer prematurely; they remain pending for the next turn.
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:steer-ns", "conversationKey": "dm:steer-ns",
		"kind": "dm", "providerMsgId": "ns-2", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "queued until running or next turn", "mentionsAgent": true,
	})
	time.Sleep(150 * time.Millisecond)
	if len(harnSrv.steerList()) != 0 {
		t.Fatalf("expected 0 steer calls before turn_started (PREPARING state), got %+v", harnSrv.steerList())
	}

	release()
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 2
	}, "queued follow-up message drained on turn 2 after turn 1 completed")
	if len(harnSrv.steerList()) != 0 {
		t.Fatalf("expected follow-up to run as turn 2 rather than premature steer, got %+v", harnSrv.steerList())
	}
}

func TestReusedDeadSessionReconcilesAndResumesOnceWithoutBan(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	var turnCalls atomic.Int32
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		n := turnCalls.Add(1)
		env, _ := turn["env"].(map[string]any)
		c := &bcc.Client{Endpoint: env["BCN_IPC_ENDPOINT"].(string), Token: env["BCN_SESSION_TOKEN"].(string)}
		if n == 1 {
			var chk conversation.CheckResult
			_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
			return map[string]any{"outcome": "completed"}
		}
		if n == 2 {
			// Simulate a dead idle session failing startTurn with connection_lost + reconcile=true
			// BEFORE async session_expired reached the actor (and before turn_started was emitted).
			return map[string]any{
				"outcome":       "failed",
				"error":         "harness process exited before turn started",
				"failureReason": "connection_lost",
				"reconcile":     true,
			}
		}
		var chk conversation.CheckResult
		_ = c.Call(context.Background(), bcc.MethodMessageCheck, map[string]any{}, &chk)
		return map[string]any{"outcome": "completed"}
	}

	agentID := config.NewAgentID()
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        agentID,
			Name:      "DeadIdleRetryBot",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL, "skipTurnStarted": true}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), agentID, "ch-1", "bot-1", conversationInbound("dm:dead-idle", "seed-di", "u1"), conversation.ReviewApproved); err != nil {
		t.Fatalf("RecordInbound: %v", err)
	}

	push := func(id, body string) {
		chSrv.push(map[string]any{
			"type": "message", "target": "dm:dead-idle", "conversationKey": "dm:dead-idle",
			"kind": "dm", "providerMsgId": id, "senderId": "u1", "senderHandle": "u1", "senderType": "human",
			"body": body, "mentionsAgent": true,
		})
	}

	push("di-1", "turn 1")
	waitUntil(t, 4*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 1
	}, "turn 1 completed")

	// Turn 2 hits the stale dead session (call #2 fails connection_lost + reconcile) and MUST
	// transparently reopen on the same harness resuming providerThreadId (call #3 succeeds)
	// without banning the harness or reporting an error to the user.
	push("di-2", "turn 2 after silent idle death")
	waitUntil(t, 5*time.Second, func() bool {
		return len(harnSrv.turnList()) >= 3
	}, "turn 2 retried on reopened session")

	harnSrv.mu.Lock()
	opens := append([]map[string]any(nil), harnSrv.opens...)
	harnSrv.mu.Unlock()
	if len(opens) != 2 {
		t.Fatalf("expected 2 openSession calls (initial + silent reconcile reopen), got %d: %+v", len(opens), opens)
	}
	if got, _ := opens[1]["resumeSessionId"].(string); got != "prov-thread-1" {
		t.Fatalf("expected reopened session to resume prov-thread-1, got %q", got)
	}
	events, err := orch.EventBus().Since(t.Context(), 0, 200)
	if err != nil {
		t.Fatalf("EventBus.Since: %v", err)
	}
	for _, ev := range events {
		if ev.Type == "harness.pool.banned" || ev.Type == "harness.error_feedback.sent" {
			t.Fatalf("unexpected ban/error event after silent dead-session recovery: %+v", ev)
		}
	}
}

type syncedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestOrchestratorSlogReceivesPluginAndAuditLogs(t *testing.T) {
	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	installInlinePlugin(t, store, `
id = "log-bridge"
name = "Log Bridge"
kind = "bridge"
version = "0.1.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"

[config_schema]
type = "object"
[config_schema.properties.apiToken]
type = "string"
write_only = true
`, `
local secrets = require("bazaar.secrets")
local log = require("bazaar.log")
local M = {}
function M.start(ctx, cfg)
	local tok = secrets.get("apiToken")
	log.info("bridge ready token=" .. tok, { step = "boot", leaked = tok })
	return {}
end
function M.stop() end
return M
`)

	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	const secretVal = "super-secret-bridge-token-999"
	cfg := config.Config{
		Version: config.CurrentVersion,
		Bridges: []config.PluginConfig{{
			ID:       "log-1",
			PluginID: "log-bridge",
			Options:  map[string]any{"apiToken": secretVal},
		}},
	}
	if _, err := config.NewFileStore(home).Save(cfg, -1); err != nil {
		t.Fatalf("Save config: %v", err)
	}

	var logBuf syncedLogBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	orch, err := orchestrator.New(orchestrator.Options{
		HomeDir:              home,
		HostVersion:          "0.4.0",
		PluginSource:         store,
		AccessChecker:        store.AccessChecker(),
		DBSource:             db,
		Logger:        logger,
	})
	if err != nil {
		t.Fatalf("orchestrator.New: %v", err)
	}
	if err := orch.Start(t.Context()); err != nil {
		t.Fatalf("orch.Start: %v", err)
	}
	t.Cleanup(func() { _ = orch.Stop(context.Background()) })

	var sawPluginLog, sawAuditLog bool
	waitUntil(t, 4*time.Second, func() bool {
		raw := logBuf.String()
		if strings.Contains(raw, secretVal) {
			t.Fatalf("raw write_only secret leaked into slog output:\n%s", raw)
		}
		for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var rec map[string]any
			if json.Unmarshal([]byte(line), &rec) != nil {
				continue
			}
			if rec["source"] == "plugin" && rec["plugin_id"] == "log-bridge" && rec["instance_id"] == "bridge-log-1" {
				if msg, _ := rec["msg"].(string); strings.Contains(msg, "[REDACTED]") {
					sawPluginLog = true
				}
			}
			if rec["source"] == "audit" && rec["msg"] == "node.started" {
				sawAuditLog = true
			}
		}
		return sawPluginLog && sawAuditLog
	}, "plugin and audit slog records")
}
