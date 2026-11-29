package plugin_test

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

func TestPluginSourceMemoryFSAndHostModuleSyncAsync(t *testing.T) {
	ctx := t.Context()

	ch := make(chan string, 1)
	var syncHits atomic.Int32
	var seenInfo atomic.Value

	mods := map[string]plugin.HostModule{
		"app.bus": {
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
	}

	fsSrc, err := plugin.NewFSSource(fsys, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
	if err != nil {
		t.Fatalf("NewFSSource: %v", err)
	}

	// Pure in-memory plugin with zero plugin.toml and zero [permissions] boilerplate:
	// default AllowAllAccessChecker lets it call bazaar.http directly against localhost!
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok-from-localhost"))
	}))
	defer srv.Close()

	memSrc, err := plugin.NewMemorySource(plugin.PluginSpec{
		ID:   "mem-bridge",
		Kind: plugin.KindBridge,
		Files: map[string][]byte{
			"index.lua": []byte(fmt.Sprintf(`
local http = require("bazaar.http")
local M = {}
function M.start()
	local resp = http.request({ method = "GET", url = %q })
	return resp.body
end
function M.stop() return {} end
return M
`, srv.URL)),
		},
	})
	if err != nil {
		t.Fatalf("NewMemorySource: %v", err)
	}

	fsList, err := fsSrc.ListPlugins(ctx)
	if err != nil || len(fsList) != 1 {
		t.Fatalf("fsSrc.ListPlugins: len=%d err=%v", len(fsList), err)
	}
	memList, err := memSrc.ListPlugins(ctx)
	if err != nil || len(memList) != 1 {
		t.Fatalf("memSrc.ListPlugins: len=%d err=%v", len(memList), err)
	}

	// Start the in-memory bridge with default AllowAllAccessChecker (no [permissions] or private_hosts needed).
	memInst, err := plugin.StartFromSource(ctx, memSrc, "mem-bridge", plugin.InstanceConfig{
		InstanceID: "inst-mem-1",
	})
	if err != nil {
		t.Fatalf("StartFromSource(mem-bridge): %v", err)
	}
	defer memInst.Stop()
	body, err := memInst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("mem-bridge start: %v", err)
	}
	if body != "ok-from-localhost" {
		t.Fatalf("expected ok-from-localhost, got %#v", body)
	}

	// Start the fs.FS channel plugin and exercise Sync + Async host module calls.
	inst, err := plugin.StartFromSource(ctx, fsSrc, "emb-channel", plugin.InstanceConfig{
		InstanceID:  "inst-emb-1",
		HostModules: mods,
	})
	if err != nil {
		t.Fatalf("StartFromSource(emb-channel): %v", err)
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

	// Reserved bazaar.* and stdlib host module names must be rejected.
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

func TestAccessCheckerInstanceScopedModuleAndNetworkPolicy(t *testing.T) {
	ctx := t.Context()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	src, err := plugin.NewMemorySource(
		plugin.PluginSpec{
			ID:   "scoped-bridge",
			Kind: plugin.KindBridge,
			Files: map[string][]byte{
				"index.lua": []byte(`
local scoped = require("app.scoped")
local M = {}
function M.start() return scoped.id() end
function M.stop() return {} end
return M
`),
			},
		},
		plugin.PluginSpec{
			ID:   "net-bridge",
			Kind: plugin.KindBridge,
			Files: map[string][]byte{
				"index.lua": []byte(fmt.Sprintf(`
local http = require("bazaar.http")
local M = {}
function M.start()
	local ok, err = pcall(function() return http.request({ method = "GET", url = %q }) end)
	return { ok = ok, err = tostring(err) }
end
function M.stop() return {} end
return M
`, srv.URL)),
			},
		},
	)
	if err != nil {
		t.Fatalf("NewMemorySource: %v", err)
	}

	mods := map[string]plugin.HostModule{
		"app.scoped": {
			Sync: map[string]plugin.HostSyncFunc{
				"id": func(_ context.Context, info plugin.PluginInfo, _ []any) (any, error) {
					return info.InstanceID, nil
				},
			},
		},
	}

	checker := func(req host.AccessRequest) error {
		if req.Action == host.AccessModule && req.Target == "app.scoped" && req.InstanceID != "bridge-allowed" {
			return fmt.Errorf("instance %q denied app.scoped", req.InstanceID)
		}
		if req.Action == host.AccessNetworkHost {
			return errors.New("network denied by custom checker")
		}
		return nil
	}

	// Authorized instance succeeds.
	inst, err := plugin.StartFromSource(ctx, src, "scoped-bridge", plugin.InstanceConfig{
		InstanceID:    "bridge-allowed",
		HostModules:   mods,
		AccessChecker: checker,
	})
	if err != nil {
		t.Fatalf("StartFromSource for authorized instance failed: %v", err)
	}
	defer inst.Stop()
	got, err := inst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("Call(start): %v", err)
	}
	if got != "bridge-allowed" {
		t.Fatalf("expected bridge-allowed, got %#v", got)
	}

	// Unauthorized instance is rejected by AccessChecker at startup.
	if deniedInst, err := plugin.StartFromSource(ctx, src, "scoped-bridge", plugin.InstanceConfig{
		InstanceID:    "bridge-denied",
		HostModules:   mods,
		AccessChecker: checker,
	}); err == nil {
		deniedInst.Stop()
		t.Fatal("expected unauthorized InstanceID to be rejected by AccessChecker")
	}

	// Custom AccessChecker blocks runtime HTTP host access.
	netInst, err := plugin.StartFromSource(ctx, src, "net-bridge", plugin.InstanceConfig{
		InstanceID:    "net-1",
		AccessChecker: checker,
	})
	if err != nil {
		t.Fatalf("StartFromSource(net-bridge): %v", err)
	}
	defer netInst.Stop()
	res, err := netInst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("net-bridge start: %v", err)
	}
	rm, _ := res.(map[string]any)
	if rm["ok"] != false || !strings.Contains(fmt.Sprint(rm["err"]), "network denied by custom checker") {
		t.Fatalf("expected custom AccessChecker to block HTTP request, got %#v", res)
	}
}

func TestAccessCheckerDeniesStorageAndSecretsModules(t *testing.T) {
	ctx := t.Context()
	src, err := plugin.NewMemorySource(plugin.PluginSpec{
		ID:          "storage-bridge",
		Kind:        plugin.KindBridge,
		Collections: map[string]map[string]string{"items": {"name": "string"}},
		Files: map[string][]byte{
			"index.lua": []byte(`
local M = {}
function M.start()
	local okKV = pcall(require, "bazaar.kv")
	local okCol = pcall(require, "bazaar.collections")
	local okSec = pcall(require, "bazaar.secrets")
	return { kv = okKV, col = okCol, sec = okSec }
end
function M.stop() return {} end
return M
`),
		},
	})
	if err != nil {
		t.Fatalf("NewMemorySource: %v", err)
	}
	denyStorage := func(req host.AccessRequest) error {
		if req.Action == host.AccessModule {
			switch req.Target {
			case "bazaar.kv", "bazaar.collections", "bazaar.secrets":
				return errors.New("denied " + req.Target)
			}
		}
		return nil
	}
	inst, err := plugin.StartFromSource(ctx, src, "storage-bridge", plugin.InstanceConfig{
		InstanceID:    "st-1",
		Secrets:       map[string]string{"token": "top-secret-token-value"},
		AccessChecker: denyStorage,
	})
	if err != nil {
		t.Fatalf("StartFromSource: %v", err)
	}
	defer inst.Stop()
	got, err := inst.Call(ctx, "start")
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	m, _ := got.(map[string]any)
	if m["kv"] != false || m["col"] != false || m["sec"] != false {
		t.Fatalf("expected denied storage/secrets modules to fail require, got %#v", got)
	}
	// Secret redaction remains active even when bazaar.secrets module is denied.
	if redacted := inst.Redact("leak top-secret-token-value here"); strings.Contains(redacted, "top-secret-token-value") {
		t.Fatalf("expected instance secret to remain redacted, got %q", redacted)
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

func TestPackageStoreAccessEnvRefreshesReceiptBeforeRestart(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	approveAll := func(plugin.ApprovalPrompt) (bool, error) { return true, nil }

	installVersion := func(ver string, env bool) {
		t.Helper()
		zipPath := buildTestPluginZipWithPerms(t, "env-refresh-plugin", ver, "0.4.0", fmt.Sprintf("env = %v", env))
		if _, err := store.Install(ctx, plugin.InstallOptions{
			ArchivePath: zipPath,
			Source:      "local",
			Approver:    approveAll,
		}); err != nil {
			t.Fatalf("Install(%s, env=%v): %v", ver, env, err)
		}
	}

	installVersion("0.4.0", true)
	checker := store.AccessChecker()

	// Populate the per-instance policy cache via AccessStartup while env=true.
	if err := checker(host.AccessRequest{
		PluginID:   "env-refresh-plugin",
		InstanceID: "bridge-1",
		Action:     host.AccessStartup,
	}); err != nil {
		t.Fatalf("initial AccessStartup: %v", err)
	}
	if err := checker(host.AccessRequest{
		PluginID:   "env-refresh-plugin",
		InstanceID: "bridge-1",
		Action:     host.AccessEnv,
		Target:     "API_TOKEN",
	}); err != nil {
		t.Fatalf("expected AccessEnv allowed while env=true, got %v", err)
	}

	// Upgrade to v0.4.1 with env=false: AccessEnv MUST reject immediately BEFORE AccessStartup runs.
	installVersion("0.4.1", false)
	if err := checker(host.AccessRequest{
		PluginID:   "env-refresh-plugin",
		InstanceID: "bridge-1",
		Action:     host.AccessEnv,
		Target:     "API_TOKEN",
	}); err == nil {
		t.Fatal("expected AccessEnv to reject immediately after upgrade revokes env permission")
	}

	// Upgrade to v0.4.2 with env=true: AccessEnv MUST allow immediately BEFORE AccessStartup runs.
	installVersion("0.4.2", true)
	if err := checker(host.AccessRequest{
		PluginID:   "env-refresh-plugin",
		InstanceID: "bridge-1",
		Action:     host.AccessEnv,
		Target:     "API_TOKEN",
	}); err != nil {
		t.Fatalf("expected AccessEnv allowed immediately after upgrade grants env permission, got %v", err)
	}
}

func buildTestPluginZipWithPerms(t *testing.T, id, version, minHost, permsTOML string) string {
	t.Helper()
	zipPath := filepath.Join(t.TempDir(), id+"-"+version+".zip")
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	permsSection := ""
	if permsTOML != "" {
		permsSection = "\n[permissions]\n" + permsTOML + "\n"
	}
	manifest := "id = \"" + id + "\"\n" +
		"name = \"Plugin " + id + "\"\n" +
		"kind = \"bridge\"\n" +
		"version = \"" + version + "\"\n" +
		"api_version = 1\n" +
		"min_host_version = \"" + minHost + "\"\n" +
		"main = \"index.lua\"\n" + permsSection
	w1, err := zw.Create("plugin.toml")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w1.Write([]byte(manifest))
	w2, err := zw.Create("index.lua")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w2.Write([]byte("return { start = function() end, stop = function() end }\n"))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return zipPath
}
