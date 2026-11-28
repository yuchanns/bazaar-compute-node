//go:build unix

package host_test

import (
	"context"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func TestFSBridgeReadFileRejectsFIFOWithoutBlocking(t *testing.T) {
	ws := t.TempDir()
	fifoPath := filepath.Join(ws, "blocker.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}

	inst := startInlinePlugin(t, `{
		"id": "fifo-harness",
		"name": "FIFO Harness",
		"kind": "harness",
		"version": "0.4.0",
		"apiVersion": 1,
		"minHostVersion": "0.4.0",
		"main": "index.lua"
	}`, `
		local fs = require("bazaar.fs")
		local M = {}
		function M.openSession()
			local ok, err = pcall(function()
				fs.readFile("blocker.fifo")
			end)
			if ok then
				return { ok = true }
			end
			return { ok = false, error = tostring(err) }
		end
		function M.startTurn() end
		function M.cancelTurn() end
		function M.closeSession() end
		return M
	`, plugin.PermissionOverrides{}, plugin.InstanceConfig{
		WorkspaceDir: ws,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	res, err := inst.Call(ctx, "openSession")
	if err != nil {
		t.Fatalf("Call(openSession) failed: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("readFile on FIFO took too long (%v); should reject non-blocking", time.Since(start))
	}
	m, ok := res.(map[string]any)
	if !ok {
		t.Fatalf("unexpected result type %T: %#v", res, res)
	}
	errStr, _ := m["error"].(string)
	if m["ok"] == true || !strings.Contains(errStr, "not a regular file") {
		t.Fatalf("expected non-regular file rejection for FIFO, got %#v", m)
	}
}
