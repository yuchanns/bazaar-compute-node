//go:build unix

package host_test

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func TestProcessSpawnApprovalAndZeroOrphanTreeKill(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()

	manifest := `{
		"id": "h-proc",
		"name": "Proc Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["sh"]
		}
	}`
	code := `
		local process = require("bazaar.process")
		local active = nil
		local M = {}
		function M.openSession()
			-- Verify unapproved binary is blocked.
			local blocked = not pcall(function()
				process.spawn({ command = "curl", args = { "--version" } })
			end)

			-- Spawn a parent shell that spawns a sleeping grandchild and reports grandchild PID.
			active = process.spawn({
				command = "sh",
				args = { "-c", "sleep 60 & echo $!; wait" },
			})
			local pid = active:readLine()
			return { blocked = blocked, parentPid = active.pid, grandchildPid = math.tointeger(tonumber(pid)) }
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession()
			if active then active:kill() end
		end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: wsDir,
	})

	raw, err := inst.Call(ctx, "openSession")
	if err != nil {
		t.Fatalf("openSession failed: %v", err)
	}
	res := raw.(map[string]any)
	if res["blocked"] != true {
		t.Fatalf("expected unapproved command curl to be blocked")
	}
	grandchildPID := int(res["grandchildPid"].(int64))
	if grandchildPID <= 0 {
		t.Fatalf("invalid grandchild pid: %d", grandchildPID)
	}

	if err := inst.Stop(); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(grandchildPID, 0)
		if err == syscall.ESRCH {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = syscall.Kill(grandchildPID, syscall.SIGKILL)
	t.Fatalf("orphan grandchild process %d survived Instance.Stop()", grandchildPID)
}

func TestProcessDetachedDescendantKilledWhenParentExits(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()

	manifest := `{
		"id": "h-proc-detach",
		"name": "Detach Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["sh"]
		}
	}`
	code := `
		local process = require("bazaar.process")
		local M = {}
		function M.openSession()
			local proc = process.spawn({
				command = "sh",
				args = { "-c", "sleep 60 </dev/null >/dev/null 2>&1 & echo $!" },
			})
			local line = proc:readLine()
			proc:wait()
			return math.tointeger(tonumber(line))
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession() end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: wsDir,
	})

	raw, err := inst.Call(ctx, "openSession")
	if err != nil {
		t.Fatalf("openSession failed: %v", err)
	}
	detachedPID := int(raw.(int64))
	if detachedPID <= 0 {
		t.Fatalf("invalid detached pid: %d", detachedPID)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(detachedPID, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = syscall.Kill(detachedPID, syscall.SIGKILL)
	t.Fatalf("detached background helper %d survived parent exit", detachedPID)
}

func TestProcessExitNotBlockedByInheritedPipeHelper(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()

	manifest := `{
		"id": "h-proc-pipe",
		"name": "Inherited Pipe Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["sh"]
		}
	}`
	code := `
		local process = require("bazaar.process")
		local M = {}
		function M.openSession()
			local proc = process.spawn({
				command = "sh",
				args = { "-c", "sleep 60 & echo $!" },
			})
			local line = proc:readLine()
			local info = proc:wait()
			local execRes = process.exec({
				command = "sh",
				args = { "-c", "printf 'hello-exec'" },
				timeoutMs = 5000,
			})
			assert(execRes.code == 0 and execRes.stdout == "hello-exec" and not execRes.timedOut)

			-- Discarded stdout/stderr must attach OS null device directly so background
			-- descendants do not stall proc:wait().
			local disc = process.spawn({
				command = "sh",
				args = { "-c", "sleep 60 & exit 0" },
				stdout = "discard",
				stderr = "discard",
			})
			local discInfo = disc:wait()
			assert(discInfo.code == 0)

			-- Rapid sequential readLine loop must never hit spurious concurrent-read guard.
			local rapid = process.spawn({
				command = "sh",
				args = { "-c", "i=0; while [ $i -lt 50 ]; do echo line-$i; i=$((i+1)); done" },
				stderr = "discard",
			})
			local count = 0
			while true do
				local ln = rapid:readLine()
				if not ln then break end
				count = count + 1
			end
			assert(count == 50)
			rapid:wait()

			return { code = info.code, pid = math.tointeger(tonumber(line)) }
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession() end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: wsDir,
	})

	start := time.Now()
	raw, err := inst.Call(ctx, "openSession")
	if err != nil {
		t.Fatalf("openSession failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("proc.wait() stalled on inherited pipe helper for %v", elapsed)
	}
	res := raw.(map[string]any)
	helperPID := int(res["pid"].(int64))
	if helperPID <= 0 {
		t.Fatalf("invalid helper pid: %d", helperPID)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(helperPID, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = syscall.Kill(helperPID, syscall.SIGKILL)
	t.Fatalf("inherited-pipe background helper %d survived parent exit", helperPID)
}

func TestProcessExecBoundedDrainOnSeparatePgrpHelper(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available for setsid helper test")
	}
	ctx := context.Background()
	wsDir := t.TempDir()

	manifest := `{
		"id": "h-proc-pgrp-drain",
		"name": "Bounded Drain Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["python3"]
		}
	}`
	// Parent spawns a child in a new session (separate process group) with BCN_PROC_TREE stripped
	// so it escapes containment and holds stdout open after parent exits.
	helperScript := `import os, subprocess, sys
env = {k: v for k, v in os.environ.items() if k != "BCN_PROC_TREE"}
p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True, env=env)
sys.stdout.write(str(p.pid) + "\n")
sys.stdout.flush()
`
	code := `
		local process = require("bazaar.process")
		local M = {}
		function M.openSession(script, timeoutMs)
			return process.exec({
				command = "python3",
				args = { "-c", script },
				timeoutMs = timeoutMs,
			})
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession() end
		return M
	`

	t.Run("bounded by timeoutMs after parent exit", func(t *testing.T) {
		inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			WorkspaceDir: wsDir,
		})
		start := time.Now()
		raw, err := inst.Call(ctx, "openSession", helperScript, 300)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("openSession failed: %v", err)
		}
		res := raw.(map[string]any)
		if pid, convErr := strconv.Atoi(strings.TrimSpace(res["stdout"].(string))); convErr == nil && pid > 0 {
			t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
		}
		if res["timedOut"] != true {
			t.Fatalf("expected timedOut=true when separate-pgrp helper holds stdout open, got %+v", res)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("process.exec drain was not bounded by timeoutMs: took %v", elapsed)
		}
	})

	t.Run("unblocked promptly by Instance.Stop after parent exit", func(t *testing.T) {
		pidFile := t.TempDir() + "/helper.pid"
		stopScript := `import os, subprocess, sys
env = {k: v for k, v in os.environ.items() if k != "BCN_PROC_TREE"}
p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True, env=env)
with open(` + strconv.Quote(pidFile) + `, "w") as f:
    f.write(str(p.pid))
sys.stdout.write(str(p.pid) + "\n")
sys.stdout.flush()
`
		t.Cleanup(func() {
			if b, err := os.ReadFile(pidFile); err == nil {
				if pid, convErr := strconv.Atoi(strings.TrimSpace(string(b))); convErr == nil && pid > 0 {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}
		})
		inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			WorkspaceDir: wsDir,
		})
		done := make(chan error, 1)
		go func() {
			_, err := inst.Call(ctx, "openSession", stopScript, 30000)
			done <- err
		}()
		// Wait until parent spawned separate-pgrp helper and wrote its PID.
		waitDeadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(waitDeadline) {
			if _, err := os.Stat(pidFile); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		stopStart := time.Now()
		if err := inst.Stop(); err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("process.exec call did not unblock after Instance.Stop()")
		}
		if elapsed := time.Since(stopStart); elapsed > 3*time.Second {
			t.Fatalf("Instance.Stop blocked too long: %v", elapsed)
		}
	})
}

func TestProcessSetsidChildKilledOnStopWhileParentAlive(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available for setsid child kill test")
	}
	ctx := context.Background()
	wsDir := t.TempDir()

	manifest := `{
		"id": "h-proc-setsid",
		"name": "Setsid Child Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["python3"]
		}
	}`
	script := `import subprocess, sys, time
p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
sys.stdout.write(str(p.pid) + "\n")
sys.stdout.flush()
time.sleep(60)
`
	code := `
		local process = require("bazaar.process")
		local active = nil
		local M = {}
		function M.openSession(script)
			active = process.spawn({
				command = "python3",
				args = { "-c", script },
				stderr = "discard",
			})
			local line = active:readLine()
			return math.tointeger(tonumber(line))
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession()
			if active then active:kill() end
		end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: wsDir,
	})

	raw, err := inst.Call(ctx, "openSession", script)
	if err != nil {
		t.Fatalf("openSession failed: %v", err)
	}
	detachedPID := int(raw.(int64))
	if detachedPID <= 0 {
		t.Fatalf("invalid detached child pid: %d", detachedPID)
	}
	t.Cleanup(func() { _ = syscall.Kill(detachedPID, syscall.SIGKILL) })

	if err := inst.Stop(); err != nil {
		t.Fatalf("Instance.Stop failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(detachedPID, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("detached setsid child process %d survived Instance.Stop()", detachedPID)
}

func TestProcessSetsidChildKilledAfterParentExits(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available for setsid parent-exit kill test")
	}
	ctx := context.Background()
	wsDir := t.TempDir()

	manifest := `{
		"id": "h-proc-setsid-exit",
		"name": "Setsid Parent Exit Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["python3"]
		}
	}`
	script := `import subprocess, sys
p = subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(60)"],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
    start_new_session=True,
)
sys.stdout.write(str(p.pid) + "\n")
sys.stdout.flush()
`
	code := `
		local process = require("bazaar.process")
		local M = {}
		function M.openSession(script)
			local proc = process.spawn({
				command = "python3",
				args = { "-c", script },
				stderr = "discard",
			})
			local line = proc:readLine()
			proc:wait()
			return math.tointeger(tonumber(line))
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession() end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: wsDir,
	})

	raw, err := inst.Call(ctx, "openSession", script)
	if err != nil {
		t.Fatalf("openSession failed: %v", err)
	}
	detachedPID := int(raw.(int64))
	if detachedPID <= 0 {
		t.Fatalf("invalid detached child pid: %d", detachedPID)
	}
	t.Cleanup(func() { _ = syscall.Kill(detachedPID, syscall.SIGKILL) })

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(detachedPID, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("reparented setsid child process %d survived parent exit", detachedPID)
}

func TestProcessWriteStdinCanceledWhenPipeFull(t *testing.T) {
	ctx := t.Context()
	wsDir := t.TempDir()
	gateFile := wsDir + "/go.gate"

	manifest := `{
		"id": "h-proc-stdin-cancel",
		"name": "Stdin Cancel Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["sh"]
		}
	}`
	code := `
		local process = require("bazaar.process")
		local proc = nil
		local M = {}
		function M.startChild(gate)
			proc = process.spawn({
				command = "sh",
				args = { "-c", "while [ ! -f \"$1\" ]; do sleep 0.02; done; cat", "_", gate },
				stderr = "discard",
			})
			return proc.pid
		end
		function M.writeBig()
			proc:writeStdin(string.rep("A", 2 * 1024 * 1024))
			return "ok"
		end
		function M.writeTailAndDrain()
			proc:writeStdin("\nTAIL\n")
			proc:closeStdin()
			local total = 0
			local tail = ""
			while true do
				local chunk = proc:readStdout()
				if not chunk then break end
				total = total + #chunk
				tail = tail .. chunk
				if #tail > 64 then
					tail = tail:sub(-64)
				end
			end
			local info = proc:wait()
			return { total = total, tail = tail, code = info.code }
		end
		function M.openSession() end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession()
			if proc then proc:kill() end
		end
		return M
	`
	inst := startInlinePlugin(t, manifest, code, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: wsDir,
	})

	if _, err := inst.Call(ctx, "startChild", gateFile); err != nil {
		t.Fatalf("startChild failed: %v", err)
	}

	cancelCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := inst.Call(cancelCtx, "writeBig")
	if err == nil {
		t.Fatal("expected writeBig to fail when canceled with full stdin pipe")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("canceled writeStdin took too long to unblock: %v", elapsed)
	}

	// Unblock child reading; remaining bytes from the canceled 2 MiB write MUST NOT be delivered,
	// and a subsequent writeStdin MUST succeed without hanging behind the abandoned write.
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatalf("write gate file: %v", err)
	}

	drainCtx, drainCancel := context.WithTimeout(ctx, 5*time.Second)
	defer drainCancel()
	raw, err := inst.Call(drainCtx, "writeTailAndDrain")
	if err != nil {
		t.Fatalf("writeTailAndDrain failed: %v", err)
	}
	res := raw.(map[string]any)
	total := res["total"].(int64)
	tail := res["tail"].(string)
	codeVal := res["code"].(int64)
	if codeVal != 0 {
		t.Fatalf("expected exit code 0, got %d", codeVal)
	}
	if !strings.HasSuffix(tail, "\nTAIL\n") {
		t.Fatalf("expected subsequent writeStdin tail to arrive intact, got suffix %q", tail)
	}
	if total >= 2*1024*1024 {
		t.Fatalf("canceled 2 MiB writeStdin delivered full payload after cancellation: total=%d bytes", total)
	}
}
