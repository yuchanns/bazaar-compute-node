package bcn

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// isolationAgent is one [[agents]] entry with its workspace created.
func isolationAgent(t *testing.T, home, name, providers string) (string, string) {
	t.Helper()
	id := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", id)
	if err := os.MkdirAll(ws, 0700); err != nil {
		t.Fatal(err)
	}
	return ws, fmt.Sprintf("[[agents]]\nid=%q\nname=%q\nmode=\"session\"\nworkspace=%q\n%s", id, name, ws, providers)
}

func runIsolationNode(t *testing.T, home, data string, plugins ...Plugin) (*Node, chan error) {
	t.Helper()
	n, err := New(WithHome(home), WithConfigSource(&memory{data: []byte(data)}), WithPlugin(plugins...),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	t.Cleanup(func() { cancel(); _ = n.Close() })
	return n, done
}

// flakyChannel fails its first fail connects, then connects as a bccTestChannel.
func flakyChannel(name string, fail int64, attempts *atomic.Int64) Plugin {
	ok := newBCCTestChannel("bot-" + name)
	return &GoPlugin{Name: name, Kind: KindChannel, Revision: "1", New: func(ctx context.Context, inst Instance, peer Peer) (Handler, error) {
		ok.mu.Lock()
		ok.peer, ok.instance = peer, inst
		ok.mu.Unlock()
		return &funcHandler{fn: func(ctx context.Context, cmd string, args []any) ([]any, error) {
			if cmd == "connect" && attempts.Add(1) <= fail {
				return nil, errors.New("injected channel connect failure")
			}
			return ok.Call(ctx, cmd, args)
		}}, nil
	}}
}

func failingHarness(name string, attempts *atomic.Int64) Plugin {
	return &GoPlugin{Name: name, Kind: KindHarness, Revision: "1", New: func(context.Context, Instance, Peer) (Handler, error) {
		return &funcHandler{fn: func(context.Context, string, []any) ([]any, error) {
			attempts.Add(1)
			return nil, errors.New("injected harness start failure")
		}}, nil
	}}
}

func supervising(n *Node) bool {
	handles := n.sn.Runtime().Handles()
	return handles.FindName("supervisor") != 0 && handles.FindName("bcn") != 0
}

// A channel or harness that cannot start fails alone: the agent's other providers
// start, the supervisor keeps running, and the failed one is retried.
func TestProviderStartFailureStaysIsolated(t *testing.T) {
	for _, kind := range []string{"missing_channel", "channel_connect_error", "harness_start_error"} {
		t.Run(kind, func(t *testing.T) {
			home := testHome(t)
			var attempts atomic.Int64
			healthy := newTestHarness()
			okChannel := newBCCTestChannel("bot-ok")
			plugins := []Plugin{healthy.plugin("healthy"), okChannel.plugin("ok-channel")}
			var providers string
			switch kind {
			case "missing_channel":
				providers = "[[agents.channel]]\nkind=\"missing\"\n"
			case "channel_connect_error":
				providers = "[[agents.channel]]\nkind=\"broken\"\n"
				plugins = append(plugins, flakyChannel("broken", 1<<62, &attempts))
			case "harness_start_error":
				providers = "[[agents.harness]]\nkind=\"broken\"\n"
				plugins = append(plugins, failingHarness("broken", &attempts))
			}
			providers += "[[agents.channel]]\nkind=\"ok-channel\"\n[[agents.harness]]\nkind=\"healthy\"\n"
			_, data := isolationAgent(t, home, "Isolated", providers)
			n, done := runIsolationNode(t, home, data, plugins...)

			waitForTimeout(t, 10*time.Second, func() bool {
				healthy.mu.Lock()
				defer healthy.mu.Unlock()
				return healthy.startCount > 0 && okChannel.ready()
			})
			if !supervising(n) {
				t.Fatal("a failed provider stopped the supervisor")
			}
			if kind != "missing_channel" {
				// the first attempt fails at once; the next follows after a second
				waitForTimeout(t, 5*time.Second, func() bool { return attempts.Load() >= 2 })
			}
			select {
			case err := <-done:
				t.Fatalf("Run returned: %v", err)
			default:
			}
		})
	}
}

// A channel that fails to connect keeps being retried until it connects.
func TestFailedChannelRetriedUntilConnected(t *testing.T) {
	home := testHome(t)
	var attempts atomic.Int64
	healthy := newTestHarness()
	_, data := isolationAgent(t, home, "Retried", "[[agents.channel]]\nkind=\"flaky\"\n[[agents.harness]]\nkind=\"healthy\"\n")
	n, _ := runIsolationNode(t, home, data, flakyChannel("flaky", 2, &attempts), healthy.plugin("healthy"))
	// fails at once, again after 1s, connects after 2s more
	waitForTimeout(t, 10*time.Second, func() bool { return attempts.Load() >= 3 })
	time.Sleep(200 * time.Millisecond)
	if got := attempts.Load(); got != 3 {
		t.Fatalf("connect attempts = %d, want 3 (retrying should stop once connected)", got)
	}
	if !supervising(n) {
		t.Fatal("supervisor stopped")
	}
}

// An agent that cannot take its configuration fails alone; the others run, and it is
// retried until it can.
func TestFailedAgentDoesNotStopOthers(t *testing.T) {
	home := testHome(t)
	broken := newTestHarness()
	healthy := newTestHarness()
	ws, brokenData := isolationAgent(t, home, "Broken", "[[agents.channel]]\nkind=\"broken-agent-channel\"\n[[agents.harness]]\nkind=\"broken-agent-harness\"\n")
	// the bcc wrapper cannot be installed while .bcn is a file
	blocker := filepath.Join(ws, ".bcn")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	_, healthyData := isolationAgent(t, home, "Healthy", "[[agents.channel]]\nkind=\"healthy-channel\"\n[[agents.harness]]\nkind=\"healthy\"\n")
	n, done := runIsolationNode(t, home, brokenData+healthyData,
		broken.plugin("broken-agent-harness"), healthy.plugin("healthy"),
		newBCCTestChannel("bot-broken").plugin("broken-agent-channel"), newBCCTestChannel("bot-healthy").plugin("healthy-channel"))

	waitForTimeout(t, 10*time.Second, func() bool {
		healthy.mu.Lock()
		defer healthy.mu.Unlock()
		return healthy.startCount > 0
	})
	if !supervising(n) {
		t.Fatal("a failed agent stopped the supervisor")
	}
	broken.mu.Lock()
	started := broken.startCount
	broken.mu.Unlock()
	if started != 0 {
		t.Fatal("the agent that could not take its configuration started a harness")
	}
	// Editing a healthy agent while another agent is retrying must succeed without
	// failing on the unrelated broken agent.
	socket := ipc.Endpoint(home)
	waitForTimeout(t, 5*time.Second, func() bool {
		_, err := remote(socket, "agent-configuration", "list")
		return err == nil
	})
	if _, err := remote(socket, "agent-configuration", "edit", "Healthy", map[string]any{
		"name":    "HealthyRenamed",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "healthy-channel"}},
		"harness": []any{map[string]any{"kind": "healthy"}},
	}); err != nil {
		t.Fatalf("editing healthy agent failed while broken agent was retrying: %v", err)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	waitForTimeout(t, 10*time.Second, func() bool {
		broken.mu.Lock()
		defer broken.mu.Unlock()
		return broken.startCount > 0
	})
	select {
	case err := <-done:
		t.Fatalf("Run returned: %v", err)
	default:
	}
}

// A required component that fails to start stops the node and reports the
// specific component and underlying cause wrapped with ErrNodeStopped.
func TestRunReturnsWhenCoreServiceFails(t *testing.T) {
	home := testHome(t)
	h := newTestHarness()
	// two plugins of one name keep .plugins from starting
	_, data := isolationAgent(t, home, "Core", "[[agents.channel]]\nkind=\"dup\"\n[[agents.harness]]\nkind=\"dup\"\n")
	n, done := runIsolationNode(t, home, data, h.plugin("dup"), h.plugin("dup"))
	select {
	case err := <-done:
		if !errors.Is(err, ErrNodeStopped) {
			t.Fatalf("Run = %v, want ErrNodeStopped", err)
		}
		if !strings.Contains(err.Error(), "plugins") || !strings.Contains(err.Error(), "dup") {
			t.Fatalf("Run error = %v, want specific component (plugins) and cause (dup)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run kept running after a core service failed to start")
	}
	if err := n.Close(); err != nil {
		t.Fatalf("Close after ErrNodeStopped = %v, want nil", err)
	}
}

// Node.Apply hot-reloading a plugin whose old Close() hangs must force-retire the
// old instance after the quit deadline and start the replacement.
func TestHotReloadForcesQuitOfHungOldPlugin(t *testing.T) {
	home := testHome(t)
	ch := newBCCTestChannel("hot-reload-bot")
	h := newTestHarness()
	unblock := make(chan struct{})
	entered := make(chan struct{}, 1)

	oldPlugin := h.plugin("reload-rt").(*GoPlugin)
	oldPlugin.Revision = "v1"
	origNew := oldPlugin.New
	oldPlugin.New = func(ctx context.Context, inst Instance, peer Peer) (Handler, error) {
		handler, err := origNew(ctx, inst, peer)
		return &closePanicHandler{Handler: handler, panicClose: func() {
			entered <- struct{}{}
			<-unblock
		}}, err
	}

	_, data := isolationAgent(t, home, "HotReload", "[[agents.channel]]\nkind=\"reload-ch\"\n[[agents.harness]]\nkind=\"reload-rt\"\n")
	n, done := runIsolationNode(t, home, data, ch.plugin("reload-ch"), oldPlugin)
	t.Cleanup(func() { close(unblock) })
	waitForTimeout(t, 5*time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.startCount >= 1
	})

	newPlugin := h.plugin("reload-rt").(*GoPlugin)
	newPlugin.Revision = "v2"
	if err := n.Apply(t.Context(), ch.plugin("reload-ch"), newPlugin); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("hot reload did not enter old Close()")
	}
	waitForTimeout(t, 8*time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.startCount >= 2
	})
	if !supervising(n) {
		t.Fatal("supervisor stopped during hot reload")
	}
	select {
	case err := <-done:
		t.Fatalf("Run returned: %v", err)
	default:
	}
}

// Explicitly calling Close while Run uses an uncanceled context must return nil,
// not ErrNodeStopped.
func TestRunReturnsNilOnExplicitClose(t *testing.T) {
	home := testHome(t)
	healthy := newTestHarness()
	_, data := isolationAgent(t, home, "ExplicitClose", "[[agents.channel]]\nkind=\"ok-ch\"\n[[agents.harness]]\nkind=\"healthy\"\n")
	n, err := New(WithHome(home), WithConfigSource(&memory{data: []byte(data)}),
		WithPlugin(healthy.plugin("healthy"), newBCCTestChannel("bot-close").plugin("ok-ch")),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- n.Run(context.Background()) }()
	waitForTimeout(t, 10*time.Second, func() bool {
		healthy.mu.Lock()
		defer healthy.mu.Unlock()
		return healthy.startCount > 0
	})
	if err := n.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run after explicit Close = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after explicit Close")
	}
}

// An agent added dynamically after startup whose configure fails must still be
// retried using its saved configuration rather than .config's startup snapshot.
func TestAddedAgentFailureRetriedWithSavedConfig(t *testing.T) {
	home := testHome(t)
	addedHarness := newTestHarness()
	// Make home/workspaces a file so wrapper.install fails for any dynamically added agent.
	blocker := filepath.Join(home, "workspaces")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	n, done := runIsolationNode(t, home, "",
		addedHarness.plugin("added-harness"),
		newBCCTestChannel("bot-added").plugin("added-channel"))
	socket := ipc.Endpoint(home)
	waitForTimeout(t, 5*time.Second, func() bool {
		_, err := remote(socket, "agent-configuration", "list")
		return err == nil
	})
	_, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name":    "AddedAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "added-channel"}},
		"harness": []any{map[string]any{"kind": "added-harness"}},
	})
	var remErr *ipc.RemoteError
	if !errors.As(err, &remErr) || remErr.Type != "CONFIG_APPLY_FAILED" {
		t.Fatalf("add err = %v, want CONFIG_APPLY_FAILED", err)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	waitForTimeout(t, 10*time.Second, func() bool {
		addedHarness.mu.Lock()
		defer addedHarness.mu.Unlock()
		return addedHarness.startCount > 0
	})
	if !supervising(n) {
		t.Fatal("supervisor stopped")
	}
	select {
	case err := <-done:
		t.Fatalf("Run returned: %v", err)
	default:
	}
}

type closePanicHandler struct {
	Handler
	panicClose func()
}

func (h *closePanicHandler) Close() error {
	if h.panicClose != nil {
		h.panicClose()
	}
	return h.Handler.Close()
}

// A Go plugin that panics in New, start, a later Call, or Close fails only its
// instance: the panic stack is logged through the node logger, the node keeps
// running, and the agent starts the instance again.
func TestPanickingGoPluginIsRetried(t *testing.T) {
	for _, mode := range []string{"new", "start", "call", "close"} {
		t.Run(mode, func(t *testing.T) {
			home := testHome(t)
			var logs syncBuffer
			var news, starts, calls, closes atomic.Int64
			unblockClose := make(chan struct{})
			healthy := newTestHarness()
			panicky := &GoPlugin{Name: "panicky", Kind: KindHarness, Revision: "1", New: func(ctx context.Context, inst Instance, peer Peer) (Handler, error) {
				attempt := news.Add(1)
				if mode == "new" && attempt == 1 {
					panic("injected New panic")
				}
				inner, err := healthy.plugin("panicky").(*GoPlugin).New(ctx, inst, peer)
				if err != nil {
					return nil, err
				}
				h := &funcHandler{fn: func(ctx context.Context, cmd string, args []any) ([]any, error) {
					if mode == "start" && cmd == "start" && starts.Add(1) == 1 {
						panic("injected start panic")
					}
					if mode == "call" && cmd == "inspect" && calls.Add(1) == 1 {
						panic("injected call panic")
					}
					if cmd == "inspect" {
						return []any{map[string]any{"available": true}}, nil
					}
					return inner.Call(ctx, cmd, args)
				}}
				return &closePanicHandler{Handler: h, panicClose: func() {
					if mode == "close" && closes.Add(1) == 1 {
						panic("injected Close panic")
					}
					// Block Close on the panicking instance in "call" mode to verify
					// Kill does not wait indefinitely on Handler.Close before retrying.
					if mode == "call" && attempt == 1 {
						<-unblockClose
					}
				}}, nil
			}}
			_, data := isolationAgent(t, home, "Panicky", "[[agents.channel]]\nkind=\"ok-channel\"\n[[agents.harness]]\nkind=\"panicky\"\n")
			n, err := New(WithHome(home), WithConfigSource(&memory{data: []byte(data)}),
				WithPlugin(panicky, newBCCTestChannel("bot-panicky").plugin("ok-channel")),
				WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- n.Run(ctx) }()
			t.Cleanup(func() { cancel(); _ = n.Close() })
			t.Cleanup(func() { close(unblockClose) })

			waitForTimeout(t, 10*time.Second, func() bool {
				healthy.mu.Lock()
				defer healthy.mu.Unlock()
				return healthy.startCount > 0
			})
			switch mode {
			case "call":
				// Trigger a post-start panic via inspect; the panicked instance must be
				// killed and restarted by its agent.
				agentID := ""
				socket := ipc.Endpoint(home)
				waitForTimeout(t, 5*time.Second, func() bool {
					list, err := remote(socket, "agent-configuration", "list")
					if err != nil {
						return false
					}
					if items, ok := list.([]any); ok && len(items) == 1 {
						agentID, _ = items[0].(map[string]any)["id"].(string)
						return agentID != ""
					}
					return false
				})
				_, _ = n.sn.Call(t.Context(), ".agent."+agentID, "inspect_harnesses", int64(5000))
				waitForTimeout(t, 10*time.Second, func() bool {
					healthy.mu.Lock()
					defer healthy.mu.Unlock()
					return healthy.startCount >= 2
				})
			case "close":
				// Retire the harness via Apply; Close panicking must not crash the node.
				if err := n.Apply(t.Context(), newBCCTestChannel("bot-panicky").plugin("ok-channel")); err != nil {
					t.Fatal(err)
				}
				waitForTimeout(t, 5*time.Second, func() bool { return closes.Load() >= 1 })
			}
			waitForTimeout(t, 5*time.Second, func() bool {
				out := logs.String()
				return strings.Contains(out, "panicked in") && strings.Contains(out, "goroutine")
			})
			if !supervising(n) {
				t.Fatal("supervisor stopped after Go plugin panic")
			}
			select {
			case err := <-done:
				t.Fatalf("Run returned: %v", err)
			default:
			}
		})
	}
}

// Verify retry_delay progression, attempt timeout across hanging Go New / Go connect /
// Lua start (with hung quit), force-kill cleanup via .plugins kill, and in-flight
// configuration change/removal races without leaking or resurrecting removed entries.
func TestProviderTimeoutBackoffAndRetryRaces(t *testing.T) {
	const probeScript = `
local bcn = require "bcn"
local provider = require "agent.provider"
local channels_mod = require "agent.channels"
local runtimes_mod = require "agent.runtimes"

bcn.start({
	run_all = function()
		-- 1. Verify exact retry_delay cycle: 1, 2, 4, 8, 16, 32 -> 1s
		local seq = {}
		local d = nil
		for i = 1, 7 do
			d = provider.retry_delay(d)
			seq[i] = d
		end
		local want = { 1000, 2000, 4000, 8000, 16000, 32000, 1000 }
		for i = 1, #want do
			assert(seq[i] == want[i], string.format("retry_delay[%d] = %s, want %d", i, tostring(seq[i]), want[i]))
		end

		provider.ATTEMPT_TIMEOUT_MS = 120
		provider.STOP_TIMEOUT_MS = 80
		local orig_delay = provider.retry_delay
		provider.retry_delay = function() return 40 end

		local info = { id = "probe-agent", name = "Probe", mode = "session", workspace = "/tmp/probe" }
		local ch = channels_mod.new(info, function() return nil end)

		-- 2. Hanging Go New + hanging Go connect (with hung Close) both time out, get
		-- force-killed without blocking healthy siblings, and recover on retry.
		local failures = ch:apply({
			{ kind = "hang-new" },
			{ kind = "hang-connect" },
			{ kind = "healthy-ch" },
		})
		assert(#failures == 2, "expected 2 initial timeout failures, got " .. #failures)
		assert(ch.connections["healthy-ch:0"] ~= nil and ch.connections["healthy-ch:0"].state == "running",
			"healthy sibling channel did not connect")

		local deadline = bcn.monotonic_ms() + 4000
		while bcn.monotonic_ms() < deadline do
			if ch.connections["hang-new:0"] ~= nil and ch.connections["hang-connect:0"] ~= nil then
				break
			end
			bcn.sleep(30)
		end
		assert(ch.connections["hang-new:0"] ~= nil and ch.connections["hang-new:0"].state == "running",
			"hang-new did not recover after kill + retry")
		assert(ch.connections["hang-connect:0"] ~= nil and ch.connections["hang-connect:0"].state == "running",
			"hang-connect did not recover after stop->kill + retry")

		-- 3. Hanging Lua harness start (with hung quit) times out, is force-killed,
		-- lets healthy sibling start, and recovers on retry (firing on_started).
		local rt = runtimes_mod.new(info)
		local started_keys = {}
		local rt_failures = rt:apply({
			{ kind = "hang-lua-rt" },
			{ kind = "healthy-rt" },
		}, function(r)
			started_keys[r.key] = (started_keys[r.key] or 0) + 1
		end)
		assert(#rt_failures == 1, "expected 1 harness timeout failure, got " .. #rt_failures)
		assert(rt.runtimes["healthy-rt:0"] ~= nil and started_keys["healthy-rt:0"] == 1,
			"healthy sibling harness did not start")

		deadline = bcn.monotonic_ms() + 4000
		while bcn.monotonic_ms() < deadline do
			if rt.runtimes["hang-lua-rt:0"] ~= nil then
				break
			end
			bcn.sleep(30)
		end
		assert(rt.runtimes["hang-lua-rt:0"] ~= nil and started_keys["hang-lua-rt:0"] == 1,
			"hang-lua-rt did not recover or fire on_started")

		-- 4. In-flight config oscillation: A -> B -> A must clear stale want=B and keep A,
		-- and an in-flight priority reorder must propagate to the connected provider.
		local slow = channels_mod.new({ id = "probe-agent-osc", name = "ProbeOsc", mode = "session", workspace = "/tmp/probe-osc" }, function() return nil end)
		local done_osc = false
		bcn.fork(function()
			slow:apply({ { kind = "slow-ch", tag = "A" } })
			done_osc = true
		end)
		bcn.sleep(20)
		-- While A is connecting: switch to B, then back to A behind healthy-ch (priority 1).
		slow:apply({ { kind = "slow-ch", tag = "B" } })
		slow:apply({ { kind = "healthy-ch" }, { kind = "slow-ch", tag = "A" } })
		deadline = bcn.monotonic_ms() + 2000
		while not done_osc and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		assert(done_osc, "A->B->A apply did not finish")
		assert(slow.connections["slow-ch:0"] ~= nil and slow.connections["slow-ch:0"].options.tag == "A",
			"A->B->A did not keep A")
		assert(slow.connections["slow-ch:0"].priority == 1,
			"in-flight priority reorder did not propagate: got " .. tostring(slow.connections["slow-ch:0"].priority))

		-- Remove while connecting (and after switching want to B -> false):
		local slow2 = channels_mod.new({ id = "probe-agent-2", name = "Probe2", mode = "session", workspace = "/tmp/probe2" }, function() return nil end)
		local done_rm = false
		bcn.fork(function()
			slow2:apply({ { kind = "slow-ch", tag = "A" } })
			done_rm = true
		end)
		bcn.sleep(20)
		slow2:apply({ { kind = "slow-ch", tag = "B" } })
		slow2:apply({})
		deadline = bcn.monotonic_ms() + 2000
		while not done_rm and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		assert(done_rm, "A->B->remove apply did not finish")
		assert(slow2.connections["slow-ch:0"] == nil and slow2.retries["slow-ch:0"] == nil,
			"removed channel was resurrected")

		-- 5. Failed hot-reload reopen removed while stop_instance yields must not resurrect.
		local rt2 = runtimes_mod.new({ id = "probe-reopen", name = "Reopen", mode = "session", workspace = "/tmp/reopen" })
		assert(#rt2:apply({ { kind = "healthy-rt" } }) == 0, "initial healthy-rt start failed")
		local orig_stop = provider.stop_instance
		local reopen_done = false
		provider.stop_instance = function(id)
			bcn.sleep(60)
			orig_stop(id)
		end
		bcn.fork(function()
			-- Pass an invalid address so self.open fails immediately, then yields in stop_instance.
			rt2:plugin(rt2:instance("healthy-rt:0"), ":deadbeef")
			reopen_done = true
		end)
		bcn.sleep(20)
		rt2:apply({})
		deadline = bcn.monotonic_ms() + 2000
		while not reopen_done and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		provider.stop_instance = orig_stop
		assert(reopen_done, "reopen failure did not finish")
		assert(rt2.runtimes["healthy-rt:0"] == nil and rt2.retries["healthy-rt:0"] == nil,
			"removed harness was resurrected after failed reopen cleanup")

		-- 6. A->B->A where A is restored while retire(A) yields must reconnect A, not stale B.
		local ch_rev = channels_mod.new({ id = "probe-rev", name = "Rev", mode = "session", workspace = "/tmp/rev" }, function() return nil end)
		local orig_stop2 = provider.stop_instance
		local rev_done = false
		local retire_yielded = false
		provider.stop_instance = function(id)
			if id == ch_rev:instance("slow-ch:0") and not retire_yielded then
				retire_yielded = true
				bcn.sleep(60)
			end
			orig_stop2(id)
		end
		bcn.fork(function()
			ch_rev:apply({ { kind = "slow-ch", tag = "A" } })
			rev_done = true
		end)
		bcn.sleep(20)
		-- While A is connecting, switch to B.
		ch_rev:apply({ { kind = "slow-ch", tag = "B" } })
		-- Wait until A connects and enters retire(A) (yielding inside stop_instance), then restore A.
		deadline = bcn.monotonic_ms() + 2000
		while not retire_yielded and bcn.monotonic_ms() < deadline do bcn.sleep(10) end
		assert(retire_yielded, "retire(A) did not run")
		ch_rev:apply({ { kind = "slow-ch", tag = "A" } })
		deadline = bcn.monotonic_ms() + 2000
		while not rev_done and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		provider.stop_instance = orig_stop2
		assert(rev_done, "A->B->retire->A did not finish")
		assert(ch_rev.connections["slow-ch:0"] ~= nil and ch_rev.connections["slow-ch:0"].options.tag == "A",
			"A restored during retire(A) started stale option: " .. tostring(ch_rev.connections["slow-ch:0"] and ch_rev.connections["slow-ch:0"].options.tag))

		-- 7. Channels:stop() while an instance is connecting must stop/kill it before returning,
		-- leaving no orphan in .plugins.
		local ch_stop = channels_mod.new({ id = "probe-stop", name = "Stop", mode = "session", workspace = "/tmp/stop" }, function() return nil end)
		bcn.fork(function()
			ch_stop:apply({ { kind = "slow-ch", tag = "Z" } })
		end)
		bcn.sleep(15)
		ch_stop:stop()
		-- If the connecting instance were orphaned in .plugins, starting the same id would fail.
		local orphan_id = ch_stop:instance("slow-ch:0")
		local addr_check = bcn.native(".plugins", "start", orphan_id, "slow-ch", "probe-stop", "/tmp/stop")
		assert(addr_check ~= nil, "expected no orphaned plugin instance after stop()")
		provider.stop_instance(orphan_id)

		ch:stop()
		rt:stop()
		rt2:stop()
		ch_rev:stop()
		slow:stop()
		slow2:stop()
		provider.retry_delay = orig_delay
		return "ok"
	end,
}, function()
	bcn.launch("bcn_audit")
	bcn.launch("bcn_plugins")
	bcn.register(".timeoutprobe")
end)
`
	var hangNewCalls, hangConnCalls atomic.Int64
	unblock := make(chan struct{})

	plugins := []Plugin{
		&GoPlugin{Name: "hang-new", Kind: KindChannel, Revision: "1", New: func(ctx context.Context, _ Instance, _ Peer) (Handler, error) {
			if hangNewCalls.Add(1) == 1 {
				// Ignore ctx to verify Kill + Close does not deadlock .plugins.
				<-unblock
				return nil, errors.New("unblocked")
			}
			return &funcHandler{fn: func(_ context.Context, cmd string, _ []any) ([]any, error) {
				if cmd == "connect" {
					return []any{map[string]any{"id": "bot-hang-new", "name": "HangNew"}}, nil
				}
				return nil, nil
			}}, nil
		}},
		&GoPlugin{Name: "hang-connect", Kind: KindChannel, Revision: "1", New: func(_ context.Context, _ Instance, _ Peer) (Handler, error) {
			attempt := hangConnCalls.Add(1)
			h := &funcHandler{fn: func(_ context.Context, cmd string, _ []any) ([]any, error) {
				if cmd == "connect" {
					if attempt == 1 {
						<-unblock
						return nil, errors.New("unblocked")
					}
					return []any{map[string]any{"id": "bot-hang-conn", "name": "HangConn"}}, nil
				}
				return nil, nil
			}}
			if attempt == 1 {
				// Also hang Close to verify stop_instance falls back to .plugins kill without deadlocking.
				return &closePanicHandler{Handler: h, panicClose: func() { <-unblock }}, nil
			}
			return h, nil
		}},
		newBCCTestChannel("bot-healthy").plugin("healthy-ch"),
		&GoPlugin{Name: "slow-ch", Kind: KindChannel, Revision: "1", New: func(_ context.Context, _ Instance, _ Peer) (Handler, error) {
			return &funcHandler{fn: func(_ context.Context, cmd string, args []any) ([]any, error) {
				if cmd == "connect" {
					time.Sleep(60 * time.Millisecond)
					tag := "x"
					if len(args) > 1 {
						if opts, ok := args[1].(map[any]any); ok {
							if s, ok := opts["tag"].(string); ok {
								tag = s
							}
						}
					}
					return []any{map[string]any{"id": "bot-slow-" + tag, "name": tag}}, nil
				}
				return nil, nil
			}}, nil
		}},
		&LuaPlugin{
			Manifest: Manifest{Name: "hang-lua-rt", Version: "0.1.0", Kind: KindHarness, Main: "main.lua"},
			Revision: "1",
			Files: fstest.MapFS{"main.lua": {Data: []byte(`
local bcn = require "bcn"
local hung = false
local quit = bcn.quit
bcn.quit = function()
	if hung then
		bcn.wait({})
	end
	quit()
end
bcn.start({
	start = function()
		local n = bcn.call(".gate", "next")
		if n == 1 then
			hung = true
			bcn.wait({})
		end
		return { streaming = false }
	end,
})
`)}},
		},
		newTestHarness().plugin("healthy-rt"),
	}

	// Tiny Lua service registered as .gate so the Lua plugin can tell attempt #1 from #2.
	const gateScript = `
local bcn = require "bcn"
local n = 0
bcn.start({
	next = function()
		n = n + 1
		return n
	end,
}, function()
	bcn.register(".gate")
end)
`
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	contribs, _ := services(discard, nil)
	contribs = append(contribs,
		plugin.Contrib(plugins, "en", nil),
		contrib.New("timeoutprobe", contrib.WithFS(fstest.MapFS{
			"service/timeoutprobe.lua": {Data: []byte(probeScript)},
			"service/gate.lua":         {Data: []byte(gateScript)},
		})),
	)
	node, err := spacenet.New(
		spacenet.WithContrib(contribs...),
		spacenet.WithStart("timeoutprobe"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	t.Cleanup(func() { close(unblock) })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	// Launch .gate before calling run_all.
	waitForTimeout(t, 5*time.Second, func() bool {
		_, err := node.Call(t.Context(), ".launcher", "LAUNCH", "snlua", "gate")
		return err == nil
	})
	var res []any
	waitForTimeout(t, 10*time.Second, func() bool {
		var callErr error
		res, callErr = node.Call(t.Context(), ".timeoutprobe", "run_all")
		if callErr != nil && (strings.Contains(callErr.Error(), "not found") || strings.Contains(callErr.Error(), "unknown service address")) {
			return false
		}
		if callErr != nil {
			t.Fatalf("timeoutprobe run_all failed: %v", callErr)
		}
		return true
	})
	if len(res) != 1 || res[0] != "ok" {
		t.Fatalf("timeoutprobe result = %v, want ok", res)
	}
}

// A harness that fails its initial start and recovers on retry—as well as one that
// crashes after startup recovery has already run—must rescan and wake unread messages
// that arrived while no harness was available.
func TestRecoveredHarnessWakesPendingUnread(t *testing.T) {
	ch := newBCCTestChannel("bot-recover")
	h := newTestHarness()
	var startAttempts, inspectCalls atomic.Int64
	flaky := &GoPlugin{Name: "flaky-rt", Kind: KindHarness, Revision: "1", New: func(ctx context.Context, inst Instance, peer Peer) (Handler, error) {
		inner, err := h.plugin("flaky-rt").(*GoPlugin).New(ctx, inst, peer)
		if err != nil {
			return nil, err
		}
		return &funcHandler{fn: func(ctx context.Context, cmd string, args []any) ([]any, error) {
			if cmd == "start" && startAttempts.Add(1) == 1 {
				return nil, errors.New("transient harness startup error")
			}
			if cmd == "inspect" && inspectCalls.Add(1) == 1 {
				panic("injected post-startup outage")
			}
			return inner.Call(ctx, cmd, args)
		}}, nil
	}}
	socket, node, _, _ := startNodeDB(t, &memory{},
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		WithPlugin(ch.plugin("ok-ch"), flaky),
	)
	// First add fails CONFIG_APPLY_FAILED because flaky-rt fails its 1st start,
	// while ok-ch connects and flaky-rt is scheduled to retry in 1s.
	_, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name":    "RecoverAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "ok-ch"}},
		"harness": []any{map[string]any{"kind": "flaky-rt"}},
	})
	var remErr *ipc.RemoteError
	if !errors.As(err, &remErr) || remErr.Type != "CONFIG_APPLY_FAILED" {
		t.Fatalf("add err = %v, want CONFIG_APPLY_FAILED", err)
	}
	waitForTimeout(t, 5*time.Second, ch.ready)
	now := time.Now().UnixMilli()
	// Phase 1: Deliver an approved inbound message while initial harness start has failed.
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "p-recover-1",
		"channel_session_id": "dm-erin", "thread_id": "dm-erin",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:erin"},
		"target_presentation": map[string]any{"handle": "erin", "display_name": "Erin"},
		"sender":              map[string]any{"id": "erin", "name": "erin", "kind": "human"},
		"body":                "wake up after startup recovery",
		"occurred_at_ms":      now, "received_at_ms": now,
		"notifies_runtime": true,
		"metadata":         map[string]any{"review": "approved"},
	})
	// Once flaky-rt recovers ~1s later, on_started -> actor_loop:recover() wakes turn 1
	// and marks the default scope as recovered.
	waitForTimeout(t, 10*time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.startCount >= 1 && len(h.turns) >= 1
	})
	// Phase 2: Crash the sole harness AFTER startup recovery completed, then send a
	// second message during the ~1s outage before the retry restarts it.
	agentID := agentIDFor(t, socket)
	_, _ = node.sn.Call(t.Context(), ".agent."+agentID, "inspect_harnesses", int64(5000))
	waitForTimeout(t, 5*time.Second, func() bool { return inspectCalls.Load() >= 1 })
	now2 := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "p-recover-2",
		"channel_session_id": "dm-bob", "thread_id": "dm-bob",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:bob"},
		"target_presentation": map[string]any{"handle": "bob", "display_name": "Bob"},
		"sender":              map[string]any{"id": "bob", "name": "bob", "kind": "human"},
		"body":                "wake up after runtime crash",
		"occurred_at_ms":      now2, "received_at_ms": now2,
		"notifies_runtime": true,
		"metadata":         map[string]any{"review": "approved"},
	})
	// The retry must rescan unread messages even though recovered_scopes was already set.
	waitForTimeout(t, 10*time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.startCount >= 2 && len(h.turns) >= 2
	})
}
