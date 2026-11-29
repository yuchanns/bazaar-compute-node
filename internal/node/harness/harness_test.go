package harness_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func startInlineHarness(t *testing.T, pluginID, manifestTOML, luaSrc string) *harness.Adapter {
	t.Helper()
	ctx := t.Context()
	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	data, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(manifestTOML),
		"index.lua":   []byte(luaSrc),
	})
	if err != nil {
		t.Fatal(err)
	}
	zipPath := filepath.Join(t.TempDir(), "harness.zip")
	if err := os.WriteFile(zipPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	insp, err := store.InspectArchive(ctx, zipPath, "")
	if err != nil {
		t.Fatalf("inspect inline harness: %v", err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipPath,
		Source:      "local:" + zipPath,
		ApproveHash: insp.ApprovalHash,
	}); err != nil {
		t.Fatalf("install inline harness: %v", err)
	}
	inst, err := plugin.StartInstance(ctx, store, pluginID, plugin.InstanceConfig{
		InstanceID: "h-1",
	})
	if err != nil {
		t.Fatalf("start inline harness: %v", err)
	}
	ad, err := harness.NewAdapter("h-1", inst, nil)
	if err != nil {
		_ = inst.Stop()
		t.Fatalf("new harness adapter: %v", err)
	}
	t.Cleanup(func() { _ = ad.Stop() })
	return ad
}

func TestHarnessSteerBooleanProviderThreadRedactionAndCloseDrain(t *testing.T) {
	ctx := context.Background()
	ad := startInlineHarness(
		t,
		"test-harness",
		`
id = "test-harness"
name = "TestHarness"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["inspect", "quota", "steer", "approval", "background_check"]
`,
		`
		local M = {}
		local emitters = {}
		local lastResume = nil

		function M.inspect()
			return {
				available = true,
				version = "1.2.3",
				models = { "model-a", { id = "model-b", name = "Model B", default = true } },
			}
		end

		function M.readQuota()
			return {
				observedAtMs = 1700000000000,
				windows = {
					{ label = "5h", durationMinutes = 300, remainingPct = 82.5 },
				},
			}
		end

		function M.openSession(_ctx, _cfg, input, emit)
			local sid = input.sessionId or "s1"
			lastResume = input.resumeSessionId
			emitters[sid] = emit
			emit({
				type = "session_started",
				sessionId = sid,
				metadata = { providerSessionId = "prov-thread-xyz" },
			})
			return { sessionId = sid, model = "model-b" }
		end

		function M.startTurn(sid, input)
			local emit = emitters[sid]
			if input.inputText == "leak" then
				emit({ type = "content_delta", sessionId = sid, turnId = input.turnId, text = "secret=" .. "tok-super-secret-999" })
				emit({ type = "turn_failed", sessionId = sid, turnId = input.turnId, error = "bad tok-super-secret-999", reconcile = true })
				return { ok = false }
			end
			emit({ type = "turn_completed", sessionId = sid, turnId = input.turnId })
			return { ok = true, resumed = lastResume }
		end

		function M.steerTurn(_sid, _tid, text)
			if text == "reject-me" then
				return false
			end
			return true
		end

		function M.hasBackgroundJob(_sid)
			return true
		end

		function M.respondApproval() return { ok = true } end
		function M.cancelTurn() return { ok = true } end

		function M.closeSession(sid)
			local emit = emitters[sid]
			if emit then
				emit({ type = "content_delta", sessionId = sid, text = "trailing-before-close" })
			end
			emitters[sid] = nil
			return { closed = true }
		end

		return M
		`,
	)

	// 1. Inspect (bare string + struct model) & ReadQuota (remainingPct alias).
	insp, err := ad.Inspect(ctx, "")
	if err != nil || !insp.Available || len(insp.Models) != 2 || insp.Models[0].ID != "model-a" || !insp.Models[1].Default {
		t.Fatalf("unexpected inspect: %+v err=%v", insp, err)
	}
	quota, err := ad.ReadQuota(ctx, "")
	if err != nil || quota == nil || len(quota.Windows) != 1 || quota.Windows[0].RemainingPercent != 82.5 {
		t.Fatalf("unexpected quota: %+v err=%v", quota, err)
	}

	// 2. OpenSession captures providerSessionId from session_started AND scrubs sessionToken from events.
	var mu sync.Mutex
	var events []harness.Event
	// Use a short-lived openCtx that is canceled immediately after OpenSession returns;
	// the session's event dispatcher must survive openCtx cancellation until CloseSession/Stop.
	openCtx, openCancel := context.WithTimeout(ctx, 5*time.Second)
	res, err := ad.OpenSession(openCtx, harness.OpenSessionInput{
		SessionID:     "sess-1",
		Workspace:     t.TempDir(),
		SandboxPolicy: "workspace-write",
		Env:           map[string]string{"BCN_SESSION_TOKEN": "tok-super-secret-999"},
	}, func(ev harness.Event) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	openCancel()
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	if res.ResolvedProviderThreadID() != "prov-thread-xyz" || ad.ProviderThreadID("sess-1") != "prov-thread-xyz" {
		t.Fatalf("expected provider thread prov-thread-xyz, got res=%+v cached=%q", res, ad.ProviderThreadID("sess-1"))
	}

	// 3. SteerTurn strictly preserves boolean false vs true (fixes P0 #5).
	accepted, err := ad.SteerTurn(ctx, "sess-1", "t1", "reject-me")
	if err != nil || accepted {
		t.Fatalf("expected steer rejection (false, nil), got accepted=%v err=%v", accepted, err)
	}
	accepted, err = ad.SteerTurn(ctx, "sess-1", "t1", "accept-me")
	if err != nil || !accepted {
		t.Fatalf("expected steer acceptance (true, nil), got accepted=%v err=%v", accepted, err)
	}

	// 4. HasBackgroundJob returns true.
	bg, err := ad.HasBackgroundJob(ctx, "sess-1")
	if err != nil || !bg {
		t.Fatalf("expected HasBackgroundJob=true, got %v err=%v", bg, err)
	}

	// 5. StartTurn triggers secret redaction + ConsumeReconcile tracking.
	if _, err := ad.StartTurn(ctx, "sess-1", harness.TurnInput{TurnID: "t-leak", InputText: "leak"}); err != nil {
		t.Fatalf("StartTurn leak: %v", err)
	}
	if !ad.ConsumeReconcile("sess-1") {
		t.Fatal("expected ConsumeReconcile=true after turn_failed(reconcile=true)")
	}
	if ad.ConsumeReconcile("sess-1") {
		t.Fatal("ConsumeReconcile must clear flag on read")
	}

	// 6. CloseSession MUST drain trailing event emitted inside Lua closeSession before returning!
	if err := ad.CloseSession(ctx, "sess-1"); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	sawTrailing := false
	for _, ev := range events {
		if strings.Contains(ev.Text, "tok-super-secret-999") || strings.Contains(ev.Error, "tok-super-secret-999") {
			t.Fatalf("session token leaked in harness event: %+v", ev)
		}
		if ev.Text == "trailing-before-close" {
			sawTrailing = true
		}
	}
	if !sawTrailing {
		t.Fatalf("CloseSession dropped trailing event emitted during closeSession! got events=%+v", events)
	}
}
