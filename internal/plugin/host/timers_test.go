package host_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

func TestHostTimersNamespaceLifecycleResetCancelAndStopCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wheel := timerwheel.StartNew()
	defer wheel.Close()

	manifest := `{
		"id": "br-timers",
		"name": "Timers Bridge",
		"kind": "bridge",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua"
	}`
	code := `
		local timers = require("bazaar.timers")
		local task = require("bazaar.task")
		local danglingTimer = nil
		local M = {}
		function M.start()
			local t0 = timers.nowMs()
			timers.sleep(30)
			local t1 = timers.nowMs()

			-- Reset extends an active timer without rejecting the pending wait().
			local resetTimer = timers.create(20)
			local gen1 = resetTimer:generation()
			local resetDone = {}
			task.fork(function()
				resetTimer:wait()
				task.wakeup(resetDone, true)
			end)
			task.yield()
			resetTimer:reset(70)
			local gen2 = resetTimer:generation()
			local activeBefore = resetTimer:active()
			task.wait(resetDone)
			local activeAfter = resetTimer:active()

			-- Cancel wakes a waiting coroutine with an error.
			local cancelTimer = timers.create(500)
			local cancelDone = {}
			task.fork(function()
				local ok, err = pcall(function() cancelTimer:wait() end)
				task.wakeup(cancelDone, ok, err)
			end)
			task.yield()
			local canceled = cancelTimer:cancel()
			local cancelOk, cancelErr = task.wait(cancelDone)
			if cancelOk then cancelErr = "" else cancelErr = tostring(cancelErr) end

			-- task.timeout schedules a cancellable callback on TimerWheel.
			local timeoutFired = {}
			task.timeout(20, function(v) task.wakeup(timeoutFired, v) end, "fired")
			assert(task.wait(timeoutFired) == "fired")

			-- Lua 5.5 <close> auto-cancels timer on scope exit.
			local scopedRef
			do
				local scoped <close> = timers.create(60000)
				scopedRef = scoped
				assert(scoped:active())
			end
			assert(not scopedRef:active())

			-- Temporary unreferenced timer userdata stays anchored across yield even under forced GC.
			task.fork(function()
				timers.sleep(15)
				collectgarbage("collect")
				collectgarbage("collect")
			end)
			timers.create(45):wait()

			-- Invalid delays are rejected cleanly.
			local negativeRejected = not pcall(function() timers.create(-1) end)
			local floatRejected = not pcall(function() timers.create(1.5) end)
			-- Invalid timeoutMs in task.wait must not poison the token for subsequent waits.
			local waitTok = {}
			assert(not pcall(function() task.wait(waitTok, -1) end))
			task.fork(function() task.wakeup(waitTok, "ok-after-err") end)
			assert(task.wait(waitTok) == "ok-after-err")

			-- Repeated channel:recv(timeoutMs) on an idle channel must compact _recv_q (no leak).
			local idleCh = task.channel()
			for i = 1, 5 do
				local v, st = idleCh:recv(10)
				assert(v == nil and st == "timeout")
			end
			assert(idleCh._recv_head == 1 and idleCh._recv_tail == 0)

			-- Leave a long-lived timer active so Stop() cleanup is exercised.
			danglingTimer = timers.create(60000)

			return {
				tickMs = timers.tickMs,
				maxDelayMs = timers.maxDelayMs,
				elapsed = t1 - t0,
				gen1 = gen1,
				gen2 = gen2,
				activeBefore = activeBefore,
				activeAfter = activeAfter,
				canceled = canceled,
				cancelErr = cancelErr,
				negativeRejected = negativeRejected,
				floatRejected = floatRejected,
				danglingActive = danglingTimer:active(),
			}
		end
		function M.stop() end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		TimerWheel: wheel,
	})

	raw, err := inst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	res := raw.(map[string]any)
	if res["tickMs"] != int64(10) {
		t.Fatalf("expected tickMs=10, got %v", res["tickMs"])
	}
	if maxDelay, ok := res["maxDelayMs"].(int64); !ok || maxDelay <= 2147483647 {
		t.Fatalf("expected maxDelayMs beyond 32-bit timer cap, got %v", res["maxDelayMs"])
	}
	if elapsed, ok := res["elapsed"].(int64); !ok || elapsed < 20 {
		t.Fatalf("expected sleep elapsed >= 20ms, got %v", res["elapsed"])
	}
	if res["gen1"] != int64(1) || res["gen2"] != int64(2) || res["activeBefore"] != true || res["activeAfter"] != false {
		t.Fatalf("unexpected reset lifecycle: %+v", res)
	}
	if res["canceled"] != true || res["cancelErr"] == "" {
		t.Fatalf("unexpected cancel result: %+v", res)
	}
	if res["negativeRejected"] != true || res["floatRejected"] != true || res["danglingActive"] != true {
		t.Fatalf("unexpected validation/dangling check: %+v", res)
	}

	if err := inst.Stop(); err != nil {
		t.Fatalf("inst.Stop failed: %v", err)
	}
	if err := wheel.Sleep(ctx, 20*time.Millisecond); err != nil {
		t.Fatalf("shared wheel should remain open after plugin Stop: %v", err)
	}
}

func TestHostTimerWaitCancellationReleasesWaiter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	wheel := timerwheel.StartNew()
	defer wheel.Close()

	inst := startInlinePlugin(
		t,
		`{
			"id": "br-timer-cancel",
			"name": "Timers Cancel Bridge",
			"kind": "bridge",
			"version": "0.4.0",
			"apiVersion": 1,
			"minHostVersion": "0.4.0",
			"main": "index.lua"
		}`,
		`
			local timers = require("bazaar.timers")
			local retained = nil
			local M = {}
			function M.arm()
				retained = timers.create(60000)
				return retained:active()
			end
			function M.waitRetained()
				retained:wait()
				return "expired"
			end
			function M.start() end
			function M.stop() end
			return M
		`,
		plugin.PermissionOverrides{},
		plugin.InstanceConfig{TimerWheel: wheel},
	)

	if active, err := inst.Call(ctx, "arm"); err != nil || active != true {
		t.Fatalf("arm failed: active=%v err=%v", active, err)
	}

	// Cancel the first wait via per-call context.
	callCtx, callCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer callCancel()
	if _, err := inst.Call(callCtx, "waitRetained"); err == nil {
		t.Fatal("expected canceled waitRetained to return error")
	}

	// Subsequent wait on the same handle must NOT fail with "timer already has a waiter".
	_, err := inst.Call(ctx, "waitRetained")
	if err == nil {
		t.Fatal("expected canceled retained timer to fail with timer canceled")
	}
	if strings.Contains(err.Error(), "already has a waiter") {
		t.Fatalf("canceled wait leaked exclusive waiter ownership: %v", err)
	}
}
