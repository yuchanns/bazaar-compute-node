package plugin_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func TestEmbedFSAndHostModuleSyncAsyncAndAccessControl(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	ch := make(chan string, 1)
	var syncHits atomic.Int32
	var seenInfo atomic.Value

	mods := map[string]plugin.HostModule{
		"app.bus": {
			AllowedPlugins: []string{"emb-channel"},
			Sync: map[string]plugin.HostSyncFunc{
				"ping": func(_ context.Context, info plugin.PluginInfo, args []any) (any, error) {
					syncHits.Add(1)
					seenInfo.Store(info)
					if len(args) == 0 {
						return "pong", nil
					}
					return map[string]any{"echo": args[0], "plugin": info.ID}, nil
				},
			},
			Async: map[string]plugin.HostAsyncFunc{
				"recv": func(callCtx context.Context, _ plugin.PluginInfo, _ []any) (any, error) {
					select {
					case msg := <-ch:
						return msg, nil
					case <-callCtx.Done():
						return nil, callCtx.Err()
					}
				},
				"fail": func(context.Context, plugin.PluginInfo, []any) (any, error) {
					return nil, errors.New("boom from host")
				},
			},
		},
	}

	fsys := fstest.MapFS{
		"plugins/emb-channel/plugin.toml": {Data: []byte(`
id = "emb-channel"
name = "Embedded Channel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
`)},
		"plugins/emb-channel/index.lua": {Data: []byte(`
local bus = require("app.bus")
local M = {}
function M.connect(_ctx, _opts, emit)
	local p = bus.ping("hello")
	emit({ type = "connected", identity = { id = p.plugin, name = p.echo } })
	return {}
end
function M.send(req)
	local msg = bus.recv()
	return { status = "sent", ids = { msg .. ":" .. (req.body or "") } }
end
function M.disconnect()
	return {}
end
function M.checkFail()
	local ok, err = pcall(bus.fail)
	return { ok = ok, err = tostring(err) }
end
return M
`)},
		"plugins/emb-other/plugin.toml": {Data: []byte(`
id = "emb-other"
name = "Other Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
`)},
		"plugins/emb-other/index.lua": {Data: []byte(`
local M = {}
function M.start()
	return {}
end
function M.stop()
	return {}
end
return M
`)},
	}

	receipts, err := store.RegisterFS(ctx, fsys, mods)
	if err != nil {
		t.Fatalf("RegisterFS: %v", err)
	}
	if len(receipts) != 2 {
		t.Fatalf("expected 2 embedded receipts, got %d", len(receipts))
	}

	// Verify embedded plugin appears in Get/List with Source="embedded" and zero disk receipts.
	gotRec, ok, err := store.Get("emb-channel")
	if err != nil || !ok || gotRec.Source != "embedded" || gotRec.Status != plugin.StatusApproved || !gotRec.Enabled {
		t.Fatalf("unexpected embedded receipt: rec=%+v ok=%v err=%v", gotRec, ok, err)
	}

	// Start the authorized embedded channel plugin and exercise Sync + Async host module calls.
	inst, err := plugin.StartInstance(ctx, store, "emb-channel", plugin.InstanceConfig{
		InstanceID:  "inst-emb-1",
		HostModules: mods,
	})
	if err != nil {
		t.Fatalf("StartInstance: %v", err)
	}
	defer inst.Stop()

	var connEvent any
	if _, err := inst.CallWithCallback(ctx, "connect", func(ev any) {
		connEvent = ev
	}, map[string]any{}, map[string]any{}); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if syncHits.Load() != 1 || connEvent == nil {
		t.Fatalf("expected sync host module hit and connect event: hits=%d ev=%#v", syncHits.Load(), connEvent)
	}
	info, _ := seenInfo.Load().(plugin.PluginInfo)
	if info.ID != "emb-channel" || info.Kind != plugin.KindChannel || info.InstanceID != "inst-emb-1" {
		t.Fatalf("unexpected PluginInfo passed to host module: %+v", info)
	}

	// Async call suspends coroutine until Go channel delivers a value!
	done := make(chan any, 1)
	errCh := make(chan error, 1)
	go func() {
		res, callErr := inst.Call(ctx, "send", map[string]any{"body": "world"})
		if callErr != nil {
			errCh <- callErr
			return
		}
		done <- res
	}()
	time.Sleep(25 * time.Millisecond)
	ch <- "delivered"
	select {
	case callErr := <-errCh:
		t.Fatalf("async host module send failed: %v", callErr)
	case res := <-done:
		m, _ := res.(map[string]any)
		ids, _ := m["ids"].([]any)
		if len(ids) != 1 || ids[0] != "delivered:world" {
			t.Fatalf("unexpected async result: %#v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for async host module call")
	}

	// Verify async host module errors surface cleanly inside Lua pcall.
	failRes, err := inst.Call(ctx, "checkFail")
	if err != nil {
		t.Fatalf("checkFail: %v", err)
	}
	fm, _ := failRes.(map[string]any)
	if fm["ok"] != false || !strings.Contains(fm["err"].(string), "boom from host") {
		t.Fatalf("expected pcall error containing 'boom from host', got %#v", failRes)
	}

	// Unauthorized plugin trying to require("app.bus") must be rejected statically during RegisterFS!
	unauthFS := fstest.MapFS{
		"plugin.toml": {Data: []byte(`
id = "unauth-plugin"
name = "Unauthorized"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
`)},
		"index.lua": {Data: []byte(`
local bus = require("app.bus")
local M = {}
function M.start() return bus.ping() end
function M.stop() end
return M
`)},
	}
	if _, err := store.RegisterFS(ctx, unauthFS, mods); err == nil {
		t.Fatal("expected unauthorized plugin requiring app.bus to fail static verification")
	}

	// Reserved bazaar.* host module names must be rejected.
	if err := plugin.ValidateHostModuleName("bazaar.custom"); err == nil {
		t.Fatal("expected bazaar.custom host module name to be rejected")
	}
	if err := plugin.ValidateHostModuleName("bazaar"); err == nil {
		t.Fatal("expected bare bazaar host module name to be rejected")
	}
	if err := plugin.ValidateHostModuleName("os"); err == nil {
		t.Fatal("expected reserved stdlib name 'os' to be rejected")
	}
}

func TestEmbeddedPluginInstanceSpecificHostModuleAllowDeferredUntilStart(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	fsys := fstest.MapFS{
		"plugin.toml": {Data: []byte(`
id = "scoped-bridge"
name = "Scoped Bridge"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
`)},
		"index.lua": {Data: []byte(`
local scoped = require("app.scoped")
local M = {}
function M.start() return scoped.id() end
function M.stop() return {} end
return M
`)},
	}

	mods := map[string]plugin.HostModule{
		"app.scoped": {
			Allow: func(info plugin.PluginInfo) bool {
				return info.InstanceID == "bridge-allowed"
			},
			Sync: map[string]plugin.HostSyncFunc{
				"id": func(_ context.Context, info plugin.PluginInfo, _ []any) (any, error) {
					return info.InstanceID, nil
				},
			},
		},
	}

	// Registration must NOT fail even though Allow rejects placeholder InstanceID == plugin ID.
	if _, err := store.RegisterFS(ctx, fsys, mods); err != nil {
		t.Fatalf("RegisterFS failed with instance-specific Allow: %v", err)
	}

	// Startup with an authorized InstanceID succeeds.
	inst, err := plugin.StartInstance(ctx, store, "scoped-bridge", plugin.InstanceConfig{
		InstanceID:  "bridge-allowed",
		HostModules: mods,
	})
	if err != nil {
		t.Fatalf("StartInstance for authorized instance failed: %v", err)
	}
	defer inst.Stop()
	got, err := inst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("Call(start): %v", err)
	}
	if got != "bridge-allowed" {
		t.Fatalf("expected bridge-allowed, got %#v", got)
	}

	// Startup with an unauthorized InstanceID is still rejected.
	if deniedInst, err := plugin.StartInstance(ctx, store, "scoped-bridge", plugin.InstanceConfig{
		InstanceID:  "bridge-denied",
		HostModules: mods,
	}); err == nil {
		deniedInst.Stop()
		t.Fatal("expected unauthorized InstanceID to be rejected at startup")
	}
}

func TestConfigSourceAndDBResolverKindsRejected(t *testing.T) {
	for _, kind := range []string{"config-source", "db-resolver"} {
		manifest := []byte(`
id = "legacy-infra"
name = "Legacy Infra"
kind = "` + kind + `"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
`)
		if _, err := plugin.ParseManifest(manifest, plugin.HostNode, "0.4.0"); err == nil {
			t.Fatalf("expected removed plugin kind %q to be rejected by HostNode", kind)
		}
		if _, err := plugin.ParseManifest(manifest, plugin.HostAny, "0.4.0"); err == nil {
			t.Fatalf("expected removed plugin kind %q to be rejected by HostAny", kind)
		}
	}
}
