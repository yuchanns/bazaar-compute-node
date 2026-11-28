//go:build windows

package host_test

import (
	"context"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func TestProcessSpawnApprovalAndJobObjectTeardown(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()

	manifest := `{
		"id": "h-proc-win",
		"name": "Proc Harness Win",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua",
		"permissions": {
			"exec": ["cmd"]
		}
	}`
	code := `
		local process = require("bazaar.process")
		local active = nil
		local M = {}
		function M.openSession()
			local blocked = not pcall(function()
				process.spawn({ command = "curl", args = { "--version" } })
			end)
			active = process.spawn({
				command = "cmd",
				args = { "/c", "ping -n 30 127.0.0.1 > nul" },
			})
			return { blocked = blocked, pid = active.pid }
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

	stopStart := time.Now()
	if err := inst.Stop(); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > 5*time.Second {
		t.Fatalf("Job Object teardown took too long: %v", elapsed)
	}
}
