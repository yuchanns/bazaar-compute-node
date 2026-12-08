package tests

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func isolationAgent(t *testing.T, home, name, providers string) (string, string) {
	t.Helper()
	id := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", id)
	if err := os.MkdirAll(ws, 0700); err != nil {
		t.Fatal(err)
	}
	return ws, fmt.Sprintf("[[agents]]\nid=%q\nname=%q\nmode=\"session\"\nworkspace=%q\n%s", id, name, ws, providers)
}

func runIsolationNode(t *testing.T, home, data string, plugins ...bcn.Plugin) (*bcn.Node, chan error) {
	t.Helper()
	n, err := bcn.New(bcn.WithHome(home), bcn.WithConfigSource(&memory{data: []byte(data)}), bcn.WithPlugin(plugins...),
		bcn.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	t.Cleanup(func() { cancel(); _ = n.Close() })
	return n, done
}

func supervising(n *bcn.Node) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := n.Call(ctx, bcn.Request{Service: "agent-configuration", Method: "list"})
	return err == nil
}

func flakyChannel(name string, fail int64, attempts *atomic.Int64) bcn.Plugin {
	ok := newBCCTestChannel("bot-" + name)
	return &bcn.GoPlugin{Name: name, Kind: bcn.KindChannel, Revision: "1", New: func(ctx context.Context, inst bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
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

func flakyHarness(name string, fail int64, attempts *atomic.Int64, inner *testHarness) bcn.Plugin {
	return &bcn.GoPlugin{Name: name, Kind: bcn.KindHarness, Revision: "1", New: func(ctx context.Context, inst bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
		h, err := inner.plugin(name).(*bcn.GoPlugin).New(ctx, inst, peer)
		if err != nil {
			return nil, err
		}
		return &funcHandler{fn: func(ctx context.Context, cmd string, args []any) ([]any, error) {
			if cmd == "start" && attempts.Add(1) <= fail {
				return nil, errors.New("injected harness start failure")
			}
			return h.Call(ctx, cmd, args)
		}}, nil
	}}
}

// Channels fail alone and retry with cycling backoff until connected; harnesses
// and other plugins (such as Starlink) stay isolated on startup failure without
// auto-retrying.
func TestProviderFailuresStayIsolatedAndRetry(t *testing.T) {
	for _, kind := range []string{"missing_channel", "flaky_channel", "failing_harness", "failing_starlink"} {
		t.Run(kind, func(t *testing.T) {
			home := testHome(t)
			var attempts atomic.Int64
			healthy := newTestHarness()
			okChannel := newBCCTestChannel("bot-ok")
			plugins := []bcn.Plugin{healthy.plugin("healthy"), okChannel.plugin("ok-channel")}
			var prefix, providers string
			switch kind {
			case "missing_channel":
				providers = "[[agents.channel]]\nkind=\"missing\"\n"
			case "flaky_channel":
				providers = "[[agents.channel]]\nkind=\"flaky\"\n"
				plugins = append(plugins, flakyChannel("flaky", 2, &attempts))
			case "failing_harness":
				providers = "[[agents.harness]]\nkind=\"broken-rt\"\n"
				plugins = append(plugins, flakyHarness("broken-rt", 1<<62, &attempts, newTestHarness()))
			case "failing_starlink":
				prefix = "[[starlink]]\nkind=\"broken-sl\"\n"
				plugins = append(plugins, &bcn.GoPlugin{Name: "broken-sl", Kind: bcn.KindStarlink, Revision: "1", New: func(context.Context, bcn.Instance, bcn.Peer) (bcn.Handler, error) {
					return &funcHandler{fn: func(_ context.Context, cmd string, _ []any) ([]any, error) {
						if cmd == "start" {
							attempts.Add(1)
							return nil, errors.New("injected starlink failure")
						}
						return nil, nil
					}}, nil
				}})
			}
			providers += "[[agents.channel]]\nkind=\"ok-channel\"\n[[agents.harness]]\nkind=\"healthy\"\n"
			_, data := isolationAgent(t, home, "Isolated", providers)
			n, done := runIsolationNode(t, home, prefix+data, plugins...)

			waitForTimeout(t, 10*time.Second, func() bool {
				healthy.mu.Lock()
				defer healthy.mu.Unlock()
				return healthy.startCount > 0 && okChannel.ready()
			})
			if !supervising(n) {
				t.Fatal("a failed provider stopped the supervisor")
			}
			switch kind {
			case "flaky_channel":
				// Fails at once, again after 1s, succeeds after 2s more, then settles.
				waitForTimeout(t, 10*time.Second, func() bool { return attempts.Load() >= 3 })
				time.Sleep(200 * time.Millisecond)
				if got := attempts.Load(); got != 3 {
					t.Fatalf("channel attempts = %d, want 3 (retrying must stop once recovered)", got)
				}
			case "failing_harness", "failing_starlink":
				waitForTimeout(t, 5*time.Second, func() bool { return attempts.Load() >= 1 })
				time.Sleep(1200 * time.Millisecond)
				if got := attempts.Load(); got != 1 {
					t.Fatalf("%s attempts = %d, want 1 (must stay isolated without auto-retrying)", kind, got)
				}
			}
			select {
			case err := <-done:
				t.Fatalf("Run returned: %v", err)
			default:
			}
		})
	}
}

// An agent whose configure fails stays isolated from healthy siblings, does not
// block editing unrelated agents, and retries using its saved config (both for
// startup and dynamically added agents) until it succeeds.
func TestFailedAgentIsolatedAndRetried(t *testing.T) {
	t.Run("startup_isolation_and_unrelated_edit", func(t *testing.T) {
		home := testHome(t)
		broken, healthy := newTestHarness(), newTestHarness()
		ws, brokenData := isolationAgent(t, home, "Broken", "[[agents.channel]]\nkind=\"ch-b\"\n[[agents.harness]]\nkind=\"rt-b\"\n")
		blocker := filepath.Join(ws, ".bcn")
		if err := os.WriteFile(blocker, []byte("not a directory"), 0600); err != nil {
			t.Fatal(err)
		}
		_, healthyData := isolationAgent(t, home, "Healthy", "[[agents.channel]]\nkind=\"ch-h\"\n[[agents.harness]]\nkind=\"rt-h\"\n")
		n, done := runIsolationNode(t, home, brokenData+healthyData,
			broken.plugin("rt-b"), healthy.plugin("rt-h"),
			newBCCTestChannel("bot-b").plugin("ch-b"), newBCCTestChannel("bot-h").plugin("ch-h"))

		waitForTimeout(t, 10*time.Second, func() bool {
			healthy.mu.Lock()
			defer healthy.mu.Unlock()
			return healthy.startCount > 0
		})
		socket := ipc.Endpoint(home)
		waitForTimeout(t, 5*time.Second, func() bool {
			_, err := remote(socket, "agent-configuration", "list")
			return err == nil
		})
		if _, err := remote(socket, "agent-configuration", "edit", "Healthy", map[string]any{
			"name":    "HealthyRenamed",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "ch-h"}},
			"harness": []any{map[string]any{"kind": "rt-h"}},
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
		if !supervising(n) {
			t.Fatal("supervisor stopped")
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned: %v", err)
		default:
		}
	})

	t.Run("dynamic_add_retried_with_saved_config", func(t *testing.T) {
		home := testHome(t)
		added := newTestHarness()
		blocker := filepath.Join(home, "workspaces")
		if err := os.WriteFile(blocker, []byte("not a directory"), 0600); err != nil {
			t.Fatal(err)
		}
		n, done := runIsolationNode(t, home, "",
			added.plugin("rt-a"), newBCCTestChannel("bot-a").plugin("ch-a"))
		socket := ipc.Endpoint(home)
		waitForTimeout(t, 5*time.Second, func() bool {
			_, err := remote(socket, "agent-configuration", "list")
			return err == nil
		})
		_, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name":    "AddedBroken",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "ch-a"}},
			"harness": []any{map[string]any{"kind": "rt-a"}},
		})
		var remErr *ipc.RemoteError
		if !errors.As(err, &remErr) || remErr.Type != "CONFIG_APPLY_FAILED" {
			t.Fatalf("add err = %v, want CONFIG_APPLY_FAILED", err)
		}
		if err := os.Remove(blocker); err != nil {
			t.Fatal(err)
		}
		waitForTimeout(t, 10*time.Second, func() bool {
			added.mu.Lock()
			defer added.mu.Unlock()
			return added.startCount > 0
		})
		if !supervising(n) {
			t.Fatal("supervisor stopped")
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned: %v", err)
		default:
		}
	})

	t.Run("revert_cancels_stale_agent_retry", func(t *testing.T) {
		home := testHome(t)
		h := newTestHarness()
		ws, data := isolationAgent(t, home, "RevertBot", "[[agents.channel]]\nkind=\"ch-r\"\n[[agents.harness]]\nkind=\"rt-r\"\n")
		n, done := runIsolationNode(t, home, data,
			h.plugin("rt-r"), newBCCTestChannel("bot-r").plugin("ch-r"))
		waitForTimeout(t, 10*time.Second, func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.startCount > 0
		})
		socket := ipc.Endpoint(home)
		waitForTimeout(t, 5*time.Second, func() bool {
			_, err := remote(socket, "agent-configuration", "list")
			return err == nil
		})
		// Replace .bcn with a file so switching mode (which reinstalls wrapper) fails configure.
		dotBCN := filepath.Join(ws, ".bcn")
		if err := os.RemoveAll(dotBCN); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dotBCN, []byte("not a dir"), 0600); err != nil {
			t.Fatal(err)
		}
		// Edit A (mode=session) -> B (mode=dangerous_individual): fails and schedules retry for B.
		_, err := remote(socket, "agent-configuration", "edit", "RevertBot", map[string]any{
			"name":    "RevertBot",
			"mode":    "dangerous_individual",
			"channel": []any{map[string]any{"kind": "ch-r"}},
			"harness": []any{map[string]any{"kind": "rt-r"}},
		})
		var remErr *ipc.RemoteError
		if !errors.As(err, &remErr) || remErr.Type != "CONFIG_APPLY_FAILED" {
			t.Fatalf("edit to B err = %v, want CONFIG_APPLY_FAILED", err)
		}
		// Unblock .bcn and revert back to A (mode=session): must cancel stale retry B.
		if err := os.Remove(dotBCN); err != nil {
			t.Fatal(err)
		}
		if _, err := remote(socket, "agent-configuration", "edit", "RevertBot", map[string]any{
			"name":    "RevertBot",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "ch-r"}},
			"harness": []any{map[string]any{"kind": "rt-r"}},
		}); err != nil {
			t.Fatalf("revert to A failed: %v", err)
		}
		// Wait past the 1s retry timer and confirm agent stayed on mode=session (not stale B).
		time.Sleep(1300 * time.Millisecond)
		list, err := remote(socket, "agent-configuration", "list")
		if err != nil {
			t.Fatal(err)
		}
		items := list.([]any)
		if len(items) != 1 || items[0].(map[string]any)["mode"] != "session" {
			t.Fatalf("agent after revert = %v, want mode=session", list)
		}
		if !supervising(n) {
			t.Fatal("supervisor stopped")
		}
		select {
		case err := <-done:
			t.Fatalf("Run returned: %v", err)
		default:
		}
	})
}

// A harness restored after an initial startup failure or a post-startup outage
// rescans and wakes approved unread messages that arrived while no harness was
// available.
func TestRecoveredHarnessWakesPendingUnread(t *testing.T) {
	ch := newBCCTestChannel("bot-recover")
	h := newTestHarness()
	var startAttempts, reloadNewCalls atomic.Int64
	socket, node, _, _ := startNodeDB(t, &memory{},
		bcn.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		bcn.WithPlugin(ch.plugin("ok-ch"), flakyHarness("flaky-rt", 1, &startAttempts, h)),
	)
	cfg := map[string]any{
		"name":    "RecoverAgent",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "ok-ch"}},
		"harness": []any{map[string]any{"kind": "flaky-rt"}},
	}
	_, err := remote(socket, "agent-configuration", "add", cfg)
	var remErr *ipc.RemoteError
	if !errors.As(err, &remErr) || remErr.Type != "CONFIG_APPLY_FAILED" {
		t.Fatalf("add err = %v, want CONFIG_APPLY_FAILED", err)
	}
	waitForTimeout(t, 5*time.Second, ch.ready)

	sendDM := func(user, body string) {
		now := time.Now().UnixMilli()
		ch.bring(t, map[string]any{
			"id": uuid.NewV7().String(), "provider_message_id": "p-" + user,
			"channel_session_id": "dm-" + user, "thread_id": "dm-" + user,
			"target":              map[string]any{"kind": "dm", "thread_id": "dm:" + user},
			"target_presentation": map[string]any{"handle": user, "display_name": user},
			"sender":              map[string]any{"id": user, "name": user, "kind": "human"},
			"body":                body, "occurred_at_ms": now, "received_at_ms": now,
			"notifies_runtime": true, "metadata": map[string]any{"review": "approved"},
		})
	}

	// Phase 1: message arrives while no harness is up; resaving the exact same
	// config brings the harness up and wakes turn 1.
	sendDM("erin", "wake after initial recovery")
	if _, err := remote(socket, "agent-configuration", "edit", "RecoverAgent", cfg); err != nil {
		t.Fatalf("resave to bring up harness failed: %v", err)
	}
	waitForTimeout(t, 10*time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.startCount >= 1 && len(h.turns) >= 1
	})

	// Phase 2: post-startup replacement fails (leaving no running harness); a new
	// message arrives during the outage, then resaving the same config restores it.
	v2 := h.plugin("flaky-rt").(*bcn.GoPlugin)
	v2.Revision = "2"
	origNew := v2.New
	v2.New = func(ctx context.Context, inst bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
		if reloadNewCalls.Add(1) == 1 {
			return nil, errors.New("transient post-startup outage")
		}
		return origNew(ctx, inst, peer)
	}
	if err := node.Apply(t.Context(), ch.plugin("ok-ch"), v2); err != nil {
		t.Fatal(err)
	}
	waitForTimeout(t, 5*time.Second, func() bool { return reloadNewCalls.Load() >= 1 })
	sendDM("bob", "wake after post-startup outage")
	if _, err := remote(socket, "agent-configuration", "edit", "RecoverAgent", cfg); err != nil {
		t.Fatalf("resave to restore harness failed: %v", err)
	}
	waitForTimeout(t, 10*time.Second, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.startCount >= 2 && len(h.turns) >= 2
	})
}

// Core service startup failures stop Node.Run with ErrNodeStopped naming the
// failing component and cause, while an explicit Close returns nil.
func TestCoreServiceFailureAndExplicitClose(t *testing.T) {
	t.Run("duplicate_plugin", func(t *testing.T) {
		home := testHome(t)
		h := newTestHarness()
		_, data := isolationAgent(t, home, "Core", "[[agents.channel]]\nkind=\"dup\"\n[[agents.harness]]\nkind=\"dup\"\n")
		n, done := runIsolationNode(t, home, data, h.plugin("dup"), h.plugin("dup"))
		select {
		case err := <-done:
			if !errors.Is(err, bcn.ErrNodeStopped) || !strings.Contains(err.Error(), "plugins") || !strings.Contains(err.Error(), "dup") {
				t.Fatalf("Run = %v, want ErrNodeStopped naming plugins and dup", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not stop on core plugins failure")
		}
		if err := n.Close(); err != nil {
			t.Fatalf("Close after core failure = %v, want nil", err)
		}
	})

	if runtime.GOOS != "windows" {
		t.Run("ipc_bind_error", func(t *testing.T) {
			home := testHome(t)
			ep := ipc.Endpoint(home)
			if err := os.MkdirAll(ep, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(ep, "keep"), []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
			_, done := runIsolationNode(t, home, "")
			select {
			case err := <-done:
				if !errors.Is(err, bcn.ErrNodeStopped) || !strings.Contains(err.Error(), "ipc") {
					t.Fatalf("Run = %v, want ErrNodeStopped naming ipc", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Run did not stop on core ipc failure")
			}
		})
	}

	for _, service := range []string{"supervisor", "reminder"} {
		t.Run("lua_"+service+"_init_error", func(t *testing.T) {
			cs, native := services(slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
			script := fmt.Sprintf(`local bcn = require "bcn"
bcn.start({}, function() error("injected %s init failure") end)`, service)
			envKey := "bcn_supervisor"
			if service == "reminder" {
				envKey = "bcn_db"
			}
			sn, err := spacenet.New(spacenet.WithContrib(cs...),
				spacenet.WithFS(fstest.MapFS{"service/" + service + ".lua": {Data: []byte(script)}}),
				spacenet.WithEnv("bcn_native", strings.Join(native, " ")),
				spacenet.WithEnv(envKey, "on"), spacenet.WithStart("bcn"))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(func() { cancel(); _ = sn.Close() })
			if err := sn.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- sn.Wait(ctx) }()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Wait = %v, want clean abort", err)
				}
				if reason, ok := sn.GetEnv("bcn_fatal"); !ok || !strings.Contains(reason, "injected "+service+" init failure") {
					t.Fatalf("bcn_fatal = %q (%v), want original %s cause", reason, ok, service)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("runtime did not stop on %s init failure", service)
			}
		})
	}

	t.Run("explicit_close", func(t *testing.T) {
		home := testHome(t)
		healthy := newTestHarness()
		_, data := isolationAgent(t, home, "CloseOK", "[[agents.channel]]\nkind=\"ok-ch\"\n[[agents.harness]]\nkind=\"healthy\"\n")
		n, err := bcn.New(bcn.WithHome(home), bcn.WithConfigSource(&memory{data: []byte(data)}),
			bcn.WithPlugin(healthy.plugin("healthy"), newBCCTestChannel("bot-close").plugin("ok-ch")),
			bcn.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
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
	})
}

// Verify retry_delay progression (1, 2, 4, 8, 16, 32 -> 1s) and in-flight config
// change, removal, failed reopen, and stop races in the unified provider manager.
func TestProviderBackoffAndReconcileRaces(t *testing.T) {
	const probeScript = `
local bcn = require "bcn"
local provider = require "agent.provider"
local channels_mod = require "agent.channels"

bcn.start({
	run_all = function()
		local d, want = nil, { 1000, 2000, 4000, 8000, 16000, 32000, 1000 }
		for i = 1, #want do
			d = provider.retry_delay(d)
			assert(d == want[i], string.format("retry_delay[%d] = %s, want %d", i, tostring(d), want[i]))
		end

		local orig_delay = provider.retry_delay
		provider.retry_delay = function() return 40 end

		-- 1. In-flight A->B->A clears stale want=B and propagates priority reorder.
		local slow = channels_mod.new({ id = "p-osc", name = "Osc", mode = "session", workspace = "/tmp/p-osc" }, function() return nil end)
		local done = false
		bcn.fork(function()
			slow:apply({ { kind = "slow-ch", tag = "A" } })
			done = true
		end)
		bcn.sleep(20)
		slow:apply({ { kind = "slow-ch", tag = "B" } })
		slow:apply({ { kind = "healthy-ch" }, { kind = "slow-ch", tag = "A" } })
		local deadline = bcn.monotonic_ms() + 2000
		while not done and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		assert(done and slow.connections["slow-ch:0"] ~= nil and slow.connections["slow-ch:0"].options.tag == "A", "A->B->A failed")
		assert(slow.connections["slow-ch:0"].priority == 1, "in-flight priority reorder lost")

		-- 2. In-flight A->B->remove does not resurrect removed provider.
		local rm = channels_mod.new({ id = "p-rm", name = "Rm", mode = "session", workspace = "/tmp/p-rm" }, function() return nil end)
		done = false
		bcn.fork(function()
			rm:apply({ { kind = "slow-ch", tag = "A" } })
			done = true
		end)
		bcn.sleep(20)
		rm:apply({ { kind = "slow-ch", tag = "B" } })
		rm:apply({})
		deadline = bcn.monotonic_ms() + 2000
		while not done and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		assert(done and rm.connections["slow-ch:0"] == nil and rm.retries["slow-ch:0"] == nil, "removed provider resurrected")

		-- 3. In-flight A->B->(retire A yields)->A restores A instead of stale B.
		local rev = channels_mod.new({ id = "p-rev", name = "Rev", mode = "session", workspace = "/tmp/p-rev" }, function() return nil end)
		local orig_native = bcn.native
		local retire_yielded = false
		bcn.native = function(addr, cmd, id, ...)
			if addr == ".plugins" and cmd == "stop" and id == rev:instance("slow-ch:0") and not retire_yielded then
				retire_yielded = true
				bcn.sleep(60)
			end
			return orig_native(addr, cmd, id, ...)
		end
		done = false
		bcn.fork(function()
			rev:apply({ { kind = "slow-ch", tag = "A" } })
			done = true
		end)
		bcn.sleep(20)
		rev:apply({ { kind = "slow-ch", tag = "B" } })
		deadline = bcn.monotonic_ms() + 2000
		while not retire_yielded and bcn.monotonic_ms() < deadline do bcn.sleep(10) end
		assert(retire_yielded, "retire(A) did not yield")
		rev:apply({ { kind = "slow-ch", tag = "A" } })
		deadline = bcn.monotonic_ms() + 2000
		while not done and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		bcn.native = orig_native
		assert(done and rev.connections["slow-ch:0"] ~= nil and rev.connections["slow-ch:0"].options.tag == "A", "restored A started stale option")

		-- 4. Failed hot-reload reopen removed during stop cleanup does not resurrect.
		local ch_reopen = channels_mod.new({ id = "p-reopen", name = "Reopen", mode = "session", workspace = "/tmp/p-reopen" }, function() return nil end)
		assert(#ch_reopen:apply({ { kind = "healthy-ch" } }) == 0, "initial healthy-ch failed")
		bcn.native = function(addr, cmd, id, ...)
			if addr == ".plugins" and cmd == "stop" and id == ch_reopen:instance("healthy-ch:0") then
				bcn.sleep(60)
			end
			return orig_native(addr, cmd, id, ...)
		end
		done = false
		bcn.fork(function()
			ch_reopen:plugin(ch_reopen:instance("healthy-ch:0"), ":deadbeef")
			done = true
		end)
		bcn.sleep(20)
		ch_reopen:apply({})
		deadline = bcn.monotonic_ms() + 2000
		while not done and bcn.monotonic_ms() < deadline do bcn.sleep(20) end
		bcn.native = orig_native
		assert(done and ch_reopen.connections["healthy-ch:0"] == nil and ch_reopen.retries["healthy-ch:0"] == nil, "failed reopen resurrected removed channel")

		-- 5. Removing both a running provider and a retrying sibling cancels the retry
		-- before yielding in retire, so the removed sibling cannot recover during Close.
		local sib = channels_mod.new({ id = "p-sib", name = "Sib", mode = "session", workspace = "/tmp/p-sib" }, function() return nil end)
		assert(#sib:apply({ { kind = "healthy-ch" }, { kind = "fail-once-ch" } }) == 1, "expected fail-once-ch to fail first")
		bcn.native = function(addr, cmd, id, ...)
			if addr == ".plugins" and cmd == "stop" and id == sib:instance("healthy-ch:0") then
				bcn.sleep(100)
			end
			return orig_native(addr, cmd, id, ...)
		end
		assert(#sib:apply({}) == 0, "remove both failed")
		bcn.native = orig_native
		bcn.sleep(80)
		assert(sib.connections["fail-once-ch:0"] == nil and sib.retries["fail-once-ch:0"] == nil,
			"removed retrying sibling recovered during retire yield")

		-- 6. stop() while connecting stops the in-flight instance with no orphan in .plugins.
		local st = channels_mod.new({ id = "p-stop", name = "Stop", mode = "session", workspace = "/tmp/p-stop" }, function() return nil end)
		bcn.fork(function() st:apply({ { kind = "slow-ch", tag = "Z" } }) end)
		bcn.sleep(15)
		st:stop()
		local oid = st:instance("slow-ch:0")
		assert(bcn.native(".plugins", "start", oid, "slow-ch", "p-stop", "/tmp/p-stop") ~= nil, "orphan left after stop")
		pcall(bcn.native, ".plugins", "stop", oid)

		slow:stop(); rm:stop(); rev:stop(); ch_reopen:stop(); sib:stop()
		provider.retry_delay = orig_delay
		return "ok"
	end,
}, function()
	bcn.launch("bcn_audit")
	bcn.launch("bcn_plugins")
	bcn.register(".raceprobe")
end)
`
	var failOnceCalls atomic.Int64
	plugins := []bcn.Plugin{
		newBCCTestChannel("bot-healthy").plugin("healthy-ch"),
		newTestHarness().plugin("healthy-rt"),
		flakyChannel("fail-once-ch", 1, &failOnceCalls),
		&bcn.GoPlugin{Name: "slow-ch", Kind: bcn.KindChannel, Revision: "1", New: func(_ context.Context, _ bcn.Instance, _ bcn.Peer) (bcn.Handler, error) {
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
	}
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	contribs, _ := services(discard, nil)
	contribs = append(contribs,
		plugin.Contrib(plugins, "en", nil),
		contrib.New("raceprobe", contrib.WithFS(fstest.MapFS{
			"service/raceprobe.lua": {Data: []byte(probeScript)},
		})),
	)
	node, err := spacenet.New(spacenet.WithContrib(contribs...), spacenet.WithStart("raceprobe"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	var res []any
	waitForTimeout(t, 10*time.Second, func() bool {
		var callErr error
		res, callErr = node.Call(t.Context(), ".raceprobe", "run_all")
		if callErr != nil && (strings.Contains(callErr.Error(), "not found") || strings.Contains(callErr.Error(), "unknown service address")) {
			return false
		}
		if callErr != nil {
			t.Fatalf("raceprobe failed: %v", callErr)
		}
		return true
	})
	if len(res) != 1 || res[0] != "ok" {
		t.Fatalf("raceprobe result = %v, want ok", res)
	}
}
