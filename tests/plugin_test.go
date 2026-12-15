package tests

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

const sandboxed = `
local bcn = require "bcn"
local helper = require "lib.helper"

bcn.start({
	echo = function(...)
		return ...
	end,
	reach = function()
		local found = {}
		for _, name in ipairs { "os.execute", "io", "debug", "load", "dofile", "loadfile", "package", "collectgarbage" } do
			local v = _G
			for part in name:gmatch "[^.]+" do
				v = v and v[part]
			end
			if v ~= nil then
				found[#found + 1] = name
			end
		end
		for _, name in ipairs { "db", "native", "launch", "newservice", "kill", "register", "getenv", "background" } do
			if bcn[name] ~= nil then
				found[#found + 1] = "bcn." .. name
			end
		end
		for _, name in ipairs { "spacenet", "bcn.sandbox", "bcn.core", "missing" } do
			if pcall(require, name) then
				found[#found + 1] = "require " .. name
			end
		end
		if getmetatable("") ~= false then
			found[#found + 1] = "string metatable"
		end
		return table.concat(found, ",")
	end,
	helper = function()
		return helper.greet(bcn.instance.agent), bcn.instance.workspace
	end,
	host = function(name)
		local ok, err = pcall(require, name)
		return ok, tostring(err)
	end,
	grow = function(bytes)
		local ok, err = pcall(string.rep, "x", bytes)
		return ok, tostring(err)
	end,
})
`

func luaPackage(name, revision string) *bcn.LuaPlugin {
	return &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: name, Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files: fstest.MapFS{
			"main.lua":       {Data: []byte(sandboxed)},
			"lib/helper.lua": {Data: []byte(`return { greet = function(who) return "hello " .. who end }`)},
		},
		Revision: revision,
	}
}

type denied struct {
	*bcn.LuaPlugin
	modules []string
}

type denyModules []string

func (d denied) Grant(bcn.Instance) (bcn.Grant, error) { return denyModules(d.modules), nil }

func (d denyModules) Module(name string) error {
	for _, m := range d {
		if m == name {
			return errors.New("not granted: " + name)
		}
	}
	return nil
}
func (denyModules) Dial(bcn.Endpoint) error   { return nil }
func (denyModules) Exec(bcn.Command) error    { return nil }
func (denyModules) Read(string) error         { return nil }
func (denyModules) Call(string, string) error { return nil }
func (denyModules) Env(string) error          { return nil }

type handlerFunc func(ctx context.Context, command string, args []any) ([]any, error)

func (f handlerFunc) Call(ctx context.Context, command string, args []any) ([]any, error) {
	return f(ctx, command, args)
}
func (handlerFunc) Close() error { return nil }

const testDriverConfig = "[[starlink]]\nkind = \"__test_driver__\"\n"

type testDriver struct {
	mu   sync.Mutex
	peer bcn.Peer
}

func newTestDriver() *testDriver { return &testDriver{} }

func (d *testDriver) plugin() bcn.Plugin {
	return &bcn.GoPlugin{
		Name: "__test_driver__", Kind: bcn.KindStarlink, Revision: "1",
		New: func(_ context.Context, _ bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			d.mu.Lock()
			d.peer = peer
			d.mu.Unlock()
			return handlerFunc(func(context.Context, string, []any) ([]any, error) { return nil, nil }), nil
		},
	}
}

func (d *testDriver) peerRef() bcn.Peer {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.peer
}

var (
	nodeDriversMu sync.Mutex
	nodeDrivers   = map[*bcn.Node]*testDriver{}
)

func registerNodeDriver(t *testing.T, node *bcn.Node, d *testDriver) {
	t.Helper()
	nodeDriversMu.Lock()
	nodeDrivers[node] = d
	nodeDriversMu.Unlock()
	t.Cleanup(func() {
		nodeDriversMu.Lock()
		delete(nodeDrivers, node)
		nodeDriversMu.Unlock()
	})
}

func driverPluginFor(node *bcn.Node) bcn.Plugin {
	nodeDriversMu.Lock()
	d := nodeDrivers[node]
	nodeDriversMu.Unlock()
	return d.plugin()
}

func pluginNodeWithOptions(t *testing.T, cfgTOML string, extraOpts []bcn.Option, plugins ...bcn.Plugin) *bcn.Node {
	t.Helper()
	driver := newTestDriver()
	allPlugins := append([]bcn.Plugin{driver.plugin()}, plugins...)
	opts := []bcn.Option{
		bcn.WithHome(testHome(t)),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML + "\n" + testDriverConfig)}),
		bcn.WithPlugin(allPlugins...),
	}
	opts = append(opts, extraOpts...)
	node, err := bcn.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	registerNodeDriver(t, node, driver)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()
	waitForTimeout(t, 15*time.Second, func() bool { return driver.peerRef() != nil })
	waitForTimeout(t, 15*time.Second, func() bool { _, err := nodeCall(t, node, ".plugins", "stop", "none"); return err == nil })
	waitForTimeout(t, 15*time.Second, func() bool {
		res, err := nodeCall(t, node, ".bcn", "ping")
		return err == nil && len(res) == 1 && res[0] == "pong"
	})
	return node
}

func pluginNode(t *testing.T, plugins ...bcn.Plugin) *bcn.Node {
	t.Helper()
	return pluginNodeWithOptions(t, "", nil, plugins...)
}

func peerCall(t *testing.T, peer bcn.Peer, address string, args ...any) ([]any, error) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	return peer.Call(ctx, address, args...)
}

func nodeCall(t *testing.T, node *bcn.Node, address string, args ...any) ([]any, error) {
	nodeDriversMu.Lock()
	d := nodeDrivers[node]
	nodeDriversMu.Unlock()
	if d == nil {
		t.Fatalf("no test driver registered for node")
	}
	peer := d.peerRef()
	if peer == nil {
		return nil, errors.New("test driver peer not ready")
	}
	return peerCall(t, peer, address, args...)
}

func startInstance(t *testing.T, node *bcn.Node, id, name string) string {
	t.Helper()
	res, err := nodeCall(t, node, ".plugins", "start", id, name, "agent-1", "/work/agent-1")
	if err != nil || res[0] != "ok" {
		t.Fatalf("start %s = %v %v", name, res, err)
	}
	return res[1].(string)
}

func TestLuaPluginRunsInSandbox(t *testing.T) {
	node := pluginNode(t, luaPackage("echo", "1"))
	address := startInstance(t, node, "agent-1/channel:0", "echo")
	var res []any
	waitFor(t, func() bool {
		var err error
		res, err = nodeCall(t, node, address, "echo", "a", int64(2))
		return err == nil
	})
	if res[0] != "a" || res[1] != int64(2) {
		t.Fatalf("echo = %v", res)
	}
	if res, err := nodeCall(t, node, address, "reach"); err != nil || res[0] != "" {
		t.Fatalf("sandbox reaches %v %v", res, err)
	}
	if res, err := nodeCall(t, node, address, "helper"); err != nil || res[0] != "hello agent-1" || res[1] != "/work/agent-1" {
		t.Fatalf("helper = %v %v", res, err)
	}
}

func TestLuaPluginMemoryIsCapped(t *testing.T) {
	node := pluginNode(t, luaPackage("echo", "1"))
	address := startInstance(t, node, "agent-1/channel:0", "echo")
	var res []any
	waitFor(t, func() bool {
		var err error
		res, err = nodeCall(t, node, address, "grow", int64(128<<20))
		return err == nil
	})
	if res[0] != false || !strings.Contains(res[1].(string), "not enough memory") {
		t.Fatalf("grow = %v", res)
	}
	if res, err := nodeCall(t, node, address, "echo", "alive"); err != nil || res[0] != "alive" {
		t.Fatalf("echo after the cap = %v %v", res, err)
	}

	greedy := &bcn.LuaPlugin{Manifest: bcn.Manifest{Name: "greedy", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files: fstest.MapFS{"main.lua": {Data: []byte(`local big = string.rep("x", 128 << 20)`)}}, Revision: "1"}
	node = pluginNode(t, greedy)
	res, err := nodeCall(t, node, ".plugins", "start", "a/greedy", "greedy", "agent-1", "/work")
	if err != nil || res[0] != "error" {
		t.Fatalf("start greedy = %v %v", res, err)
	}
}

func TestGrantRefusesHostModule(t *testing.T) {
	node := pluginNode(t, denied{luaPackage("echo", "1"), []string{"bcn.process"}})
	address := startInstance(t, node, "agent-1/channel:0", "echo")
	var res []any
	waitFor(t, func() bool {
		var err error
		res, err = nodeCall(t, node, address, "host", "bcn.process")
		return err == nil
	})
	if res[0] != false || !strings.Contains(res[1].(string), "not granted: bcn.process") {
		t.Fatalf("require bcn.process = %v", res)
	}
}

func TestGoPluginAnswersAndReachesNode(t *testing.T) {
	native := &bcn.GoPlugin{Name: "native", Kind: bcn.KindChannel, Revision: "1",
		New: func(ctx context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			return handlerFunc(func(ctx context.Context, command string, args []any) ([]any, error) {
				switch command {
				case "who":
					return []any{instance.ID, instance.Agent}, nil
				case "ping":
					return peer.Call(ctx, ".bcn", "ping")
				}
				return nil, errors.New("unknown " + command)
			}), nil
		}}
	node := pluginNode(t, native)
	address := startInstance(t, node, "agent-1/channel:0", "native")
	if res, err := nodeCall(t, node, address, "who"); err != nil || res[0] != "agent-1/channel:0" || res[1] != "agent-1" {
		t.Fatalf("who = %v %v", res, err)
	}
	if res, err := nodeCall(t, node, address, "ping"); err != nil || res[0] != "pong" {
		t.Fatalf("ping = %v %v", res, err)
	}
	if _, err := nodeCall(t, node, address, "nothing"); err == nil {
		t.Fatal("a failed command answered")
	}
}

func TestApplyRestartsChangedPlugins(t *testing.T) {
	notices := make(chan []any, 4)
	starter := &bcn.GoPlugin{Name: "starter", Kind: bcn.KindStarlink, Revision: "1",
		New: func(ctx context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			return handlerFunc(func(ctx context.Context, command string, args []any) ([]any, error) {
				switch command {
				case "start":
					return peer.Call(ctx, ".plugins", append([]any{"start"}, args...)...)
				case "plugin":
					notices <- args
				}
				return nil, nil
			}), nil
		}}
	node := pluginNode(t, starter, luaPackage("echo", "1"), luaPackage("kept", "1"))
	front := startInstance(t, node, "starlink", "starter")
	started := func(id, name string) string {
		res, err := nodeCall(t, node, front, "start", id, name, "agent-1", "/work")
		if err != nil || res[0] != "ok" {
			t.Fatalf("start %s = %v %v", name, res, err)
		}
		return res[1].(string)
	}
	echo, kept := started("a/echo", "echo"), started("a/kept", "kept")

	if err := node.Apply(t.Context(), driverPluginFor(node), starter, luaPackage("echo", "2"), luaPackage("kept", "1")); err != nil {
		t.Fatal(err)
	}
	notice := <-notices
	if notice[0] != "a/echo" || notice[1] == echo {
		t.Fatalf("notice = %v, old address %s", notice, echo)
	}
	waitFor(t, func() bool { _, err := nodeCall(t, node, notice[1].(string), "echo"); return err == nil })
	if _, err := nodeCall(t, node, kept, "echo"); err != nil {
		t.Fatalf("an unchanged plugin restarted: %v", err)
	}

	if err := node.Apply(t.Context(), driverPluginFor(node), starter); err != nil {
		t.Fatal(err)
	}
	gone := map[any]any{}
	for range 2 {
		n := <-notices
		gone[n[0]] = len(n) > 1 && n[1] != nil
	}
	if gone["a/echo"] != false || gone["a/kept"] != false {
		t.Fatalf("removed plugins = %v", gone)
	}
}

const graceful = `
local bcn = require "bcn"

local busy, idle = 0, nil

bcn.start({
	ping = function()
		return "pong"
	end,
	work = function(ms)
		busy = busy + 1
		bcn.sleep(ms)
		busy = busy - 1
		if busy == 0 and idle then
			bcn.wakeup(idle)
		end
		return "done"
	end,
})

-- quit lets the work in hand finish before the service exits
local quit = bcn.quit
bcn.quit = function()
	if busy > 0 then
		idle = {}
		bcn.wait(idle)
	end
	quit()
end
`

func TestApplyLetsQuitFinishBeforeTheSuccessorStarts(t *testing.T) {
	notices := make(chan []any, 4)
	closed := make(chan struct{})
	starter := &bcn.GoPlugin{Name: "starter", Kind: bcn.KindStarlink, Revision: "1",
		New: func(ctx context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			return closer{handlerFunc(func(ctx context.Context, command string, args []any) ([]any, error) {
				switch command {
				case "start":
					return peer.Call(ctx, ".plugins", append([]any{"start"}, args...)...)
				case "plugin":
					notices <- args
				}
				return nil, nil
			}), closed}, nil
		}}
	slow := func(revision string) *bcn.LuaPlugin {
		return &bcn.LuaPlugin{Manifest: bcn.Manifest{Name: "slow", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files: fstest.MapFS{"main.lua": {Data: []byte(graceful)}}, Revision: revision}
	}
	node := pluginNode(t, starter, slow("1"))
	front := startInstance(t, node, "starlink", "starter")
	res, err := nodeCall(t, node, front, "start", "a/slow", "slow", "agent-1", "/work")
	if err != nil || res[0] != "ok" {
		t.Fatalf("start = %v %v", res, err)
	}
	old := res[1].(string)
	waitFor(t, func() bool { _, err := nodeCall(t, node, old, "ping"); return err == nil })

	worked := make(chan []any, 1)
	go func() {
		res, err := nodeCall(t, node, old, "work", int64(300))
		if err != nil {
			res = []any{err.Error()}
		}
		worked <- res
	}()
	time.Sleep(50 * time.Millisecond)
	if err := node.Apply(t.Context(), driverPluginFor(node), starter, slow("2")); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-notices:
		t.Fatalf("the successor started while work was in hand: %v", n)
	case res := <-worked:
		if res[0] != "done" {
			t.Fatalf("work = %v", res)
		}
	}
	notice := <-notices
	if notice[0] != "a/slow" || notice[1] == nil || notice[1] == old {
		t.Fatalf("notice = %v", notice)
	}

	if err := node.Apply(t.Context(), driverPluginFor(node), slow("2")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("a removed Go plugin was not closed")
	}
}

type closer struct {
	handlerFunc
	closed chan struct{}
}

func (c closer) Close() error {
	close(c.closed)
	return nil
}

func TestStartFailsWhenThePluginCannotComeUp(t *testing.T) {
	broken := &bcn.LuaPlugin{Manifest: bcn.Manifest{Name: "broken", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
		Files: fstest.MapFS{"main.lua": {Data: []byte(`error("no token")`)}}, Revision: "1"}
	node := pluginNode(t, broken)
	res, err := nodeCall(t, node, ".plugins", "start", "a/broken", "broken", "agent-1", "/work")
	if err != nil || res[0] != "error" || !strings.Contains(res[1].(string), "exited while starting") {
		t.Fatalf("start = %v %v", res, err)
	}
}

type allowCalls struct {
	*bcn.LuaPlugin
	allowed map[string]bool
}

type callGrant map[string]bool

func (a allowCalls) Grant(bcn.Instance) (bcn.Grant, error) { return callGrant(a.allowed), nil }

func (callGrant) Module(string) error     { return nil }
func (callGrant) Dial(bcn.Endpoint) error { return nil }
func (callGrant) Exec(bcn.Command) error  { return nil }
func (callGrant) Read(string) error       { return nil }
func (callGrant) Env(string) error        { return nil }
func (g callGrant) Call(service, method string) error {
	if g[service+"."+method] || g[service+".*"] {
		return nil
	}
	return errors.New("not granted: " + service + "." + method)
}

func TestGrantEnforcesCallAndSend(t *testing.T) {
	const script = `
local bcn = require "bcn"

bcn.start({
	call_ping = function()
		return bcn.call(".bcn", "ping")
	end,
	call_denied = function()
		local ok, err = pcall(bcn.call, ".config", "agents")
		return ok, tostring(err)
	end,
	send_denied = function()
		local ok, err = pcall(bcn.send, ".config", "update", "remove", "a")
		return ok, tostring(err)
	end,
	raw_handle_denied = function()
		local ok, err = pcall(bcn.call, 1, "agents")
		return ok, tostring(err)
	end,
	remote_denied = function()
		local ok, err = pcall(bcn.call, ".supervisor", "remote", "agent-configuration", "list")
		return ok, tostring(err)
	end,
	own_agent_other_cmd = function()
		local ok, err = pcall(bcn.call, ".agent." .. bcn.instance.agent, "configure", {})
		return ok, tostring(err)
	end,
	other_agent_inbound = function()
		local ok, err = pcall(bcn.send, ".agent.agent-2", "inbound", {})
		return ok, tostring(err)
	end,
	own_agent_inbound = function()
		local ok, err = pcall(bcn.send, ".agent." .. bcn.instance.agent, "inbound", {})
		return ok, tostring(err)
	end,
})
`
	pkg := allowCalls{
		LuaPlugin: &bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "restricted", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
			Revision: "1",
		},
		allowed: map[string]bool{"bcn.ping": true},
	}
	node := pluginNode(t, pkg)
	address := startInstance(t, node, "agent-1/channel:0", "restricted")

	if res, err := nodeCall(t, node, address, "call_ping"); err != nil || res[0] != "pong" {
		t.Fatalf("call_ping = %v %v", res, err)
	}
	for _, tc := range []struct {
		cmd  string
		want string
	}{
		{"call_denied", "not granted: config.agents"},
		{"send_denied", "not granted: config.update"},
		{"raw_handle_denied", "not granted: :00000001.agents"},
		{"remote_denied", "not granted: agent-configuration.list"},
		{"own_agent_other_cmd", "not granted: agent.agent-1.configure"},
		{"other_agent_inbound", "not granted: agent.agent-2.inbound"},
	} {
		res, err := nodeCall(t, node, address, tc.cmd)
		if err != nil || res[0] != false || !strings.Contains(res[1].(string), tc.want) {
			t.Fatalf("%s = %v %v, want %q", tc.cmd, res, err, tc.want)
		}
	}
	// Channel callback to its own agent passes sandbox grant check (even if no .agent.agent-1 service is registered).
	res, err := nodeCall(t, node, address, "own_agent_inbound")
	if err != nil {
		t.Fatalf("own_agent_inbound call failed: %v", err)
	}
	if res[0] == false && strings.Contains(res[1].(string), "not granted") {
		t.Fatalf("own_agent_inbound was refused by grant: %v", res)
	}
}

func TestRepeatedApplyWhileRemovedInstanceIsQuitting(t *testing.T) {
	notices := make(chan []any, 8)
	starter := &bcn.GoPlugin{Name: "starter", Kind: bcn.KindStarlink, Revision: "1",
		New: func(ctx context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			return handlerFunc(func(ctx context.Context, command string, args []any) ([]any, error) {
				switch command {
				case "start":
					return peer.Call(ctx, ".plugins", append([]any{"start"}, args...)...)
				case "plugin":
					notices <- args
				}
				return nil, nil
			}), nil
		}}
	slow := func(revision string) *bcn.LuaPlugin {
		return &bcn.LuaPlugin{Manifest: bcn.Manifest{Name: "slow", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files: fstest.MapFS{"main.lua": {Data: []byte(graceful)}}, Revision: revision}
	}
	node := pluginNode(t, starter, slow("1"))
	front := startInstance(t, node, "starlink", "starter")
	startSlow := func(id string) string {
		res, err := nodeCall(t, node, front, "start", id, "slow", "agent-1", "/work")
		if err != nil || res[0] != "ok" {
			t.Fatalf("start %s = %v %v", id, res, err)
		}
		addr := res[1].(string)
		waitFor(t, func() bool { _, err := nodeCall(t, node, addr, "ping"); return err == nil })
		return addr
	}

	// Case 1: two consecutive Apply calls removing slow while it is still quitting.
	old1 := startSlow("a/slow")
	worked1 := make(chan []any, 1)
	go func() {
		res, err := nodeCall(t, node, old1, "work", int64(250))
		if err != nil {
			res = []any{err.Error()}
		}
		worked1 <- res
	}()
	time.Sleep(50 * time.Millisecond)
	if err := node.Apply(t.Context(), driverPluginFor(node), starter); err != nil {
		t.Fatal(err)
	}
	if err := node.Apply(t.Context(), driverPluginFor(node), starter); err != nil {
		t.Fatal(err)
	}
	if res := <-worked1; res[0] != "done" {
		t.Fatalf("work1 = %v", res)
	}
	notice1 := <-notices
	if notice1[0] != "a/slow" || (len(notice1) > 1 && notice1[1] != nil) {
		t.Fatalf("notice1 = %v, want stop", notice1)
	}

	// Case 2: remove slow then re-add rev 2 while it is still quitting -> restarts rev 2 after exit.
	if err := node.Apply(t.Context(), driverPluginFor(node), starter, slow("1")); err != nil {
		t.Fatal(err)
	}
	old2 := startSlow("b/slow")
	worked2 := make(chan []any, 1)
	go func() {
		res, err := nodeCall(t, node, old2, "work", int64(250))
		if err != nil {
			res = []any{err.Error()}
		}
		worked2 <- res
	}()
	time.Sleep(50 * time.Millisecond)
	if err := node.Apply(t.Context(), driverPluginFor(node), starter); err != nil {
		t.Fatal(err)
	}
	if err := node.Apply(t.Context(), driverPluginFor(node), starter, slow("2")); err != nil {
		t.Fatal(err)
	}
	if res := <-worked2; res[0] != "done" {
		t.Fatalf("work2 = %v", res)
	}
	notice2 := <-notices
	if notice2[0] != "b/slow" || len(notice2) < 2 || notice2[1] == nil || notice2[1] == old2 {
		t.Fatalf("notice2 = %v, want restart from %s", notice2, old2)
	}
	waitFor(t, func() bool { _, err := nodeCall(t, node, notice2[1].(string), "ping"); return err == nil })
}

func TestPluginAssetPathAndLifecycle(t *testing.T) {
	const script = `
local bcn = require "bcn"

local busy, idle = 0, nil

bcn.start({
	asset = function(name)
		local ok, val = pcall(bcn.asset_path, name)
		return ok, val
	end,
	hold = function(ms, name)
		busy = busy + 1
		bcn.sleep(ms)
		local ok, val = pcall(bcn.asset_path, name)
		busy = busy - 1
		if busy == 0 and idle then
			bcn.wakeup(idle)
		end
		return ok, val
	end,
})

local quit = bcn.quit
bcn.quit = function()
	if busy > 0 then
		idle = {}
		bcn.wait(idle)
	end
	quit()
end
`
	makeAssetDir := func(t *testing.T, bridgeBody string) string {
		t.Helper()
		dir, err := filepath.Abs(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		sub := filepath.Join(dir, "assets")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "steer-patch.yml"), []byte("plugins:\n  ./bridge.mjs: {}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "bridge.mjs"), []byte(bridgeBody), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	makePkg := func(rev, assetDir string) *bcn.LuaPlugin {
		return &bcn.LuaPlugin{
			Manifest: bcn.Manifest{
				Name:    "asset-harness",
				Version: "1.0." + rev,
				Kind:    bcn.KindHarness,
				Main:    "main.lua",
				Assets:  []string{"assets/steer-patch.yml", "assets/bridge.mjs"},
			},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
			AssetDir: assetDir,
			Revision: rev,
		}
	}

	dir1 := makeAssetDir(t, "rev1")
	dir2 := makeAssetDir(t, "rev2")
	bridge1Path := filepath.Join(dir1, "assets", "bridge.mjs")
	bridge1Before, err := os.Lstat(bridge1Path)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Declaring assets with empty/relative AssetDir or on a locale package is rejected on startup.
	for _, tc := range []struct {
		name string
		pkg  *bcn.LuaPlugin
		want string
	}{
		{"missing AssetDir", makePkg("0", ""), "without AssetDir"},
		{"relative AssetDir", makePkg("0", "relative/assets"), "must be absolute"},
		{"locale with assets", &bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "loc", Version: "1.0.0", Kind: bcn.KindLocale, Locales: map[string]string{"en": "en.json"}, Assets: []string{"a.txt"}},
			Files:    fstest.MapFS{"en.json": {Data: []byte(`{}`)}},
			AssetDir: dir1,
			Revision: "0",
		}, "locale package"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := bcn.New(
				bcn.WithHome(testHome(t)),
				bcn.WithConfigSource(&memory{data: []byte(testDriverConfig)}),
				bcn.WithPlugin(newTestDriver().plugin(), tc.pkg),
			)
			if err != nil {
				if !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("bcn.New error = %v, want %q", err, tc.want)
				}
				return
			}
			runErr := n.Run(t.Context())
			_ = n.Close()
			if runErr == nil || !strings.Contains(runErr.Error(), tc.want) {
				t.Fatalf("node.Run error = %v, want %q", runErr, tc.want)
			}
		})
	}

	// 2. Valid caller-managed AssetDir resolves declared paths and refuses undeclared/traversal paths.
	//    Plugins without Manifest.Assets still work with empty AssetDir.
	node := pluginNode(t, makePkg("1", dir1), luaPackage("plain", "1"))
	addr1 := startInstance(t, node, "agent-1/harness:0", "asset-harness")
	plainAddr := startInstance(t, node, "agent-1/channel:0", "plain")
	if res, err := nodeCall(t, node, plainAddr, "echo", "ok"); err != nil || res[0] != "ok" {
		t.Fatalf("plain plugin without AssetDir failed: %v %v", res, err)
	}

	res, err := nodeCall(t, node, addr1, "asset", "assets/steer-patch.yml")
	if err != nil || res[0] != true || res[1] != filepath.Join(dir1, "assets", "steer-patch.yml") {
		t.Fatalf("asset(steer-patch.yml) = %v %v", res, err)
	}
	res, err = nodeCall(t, node, addr1, "asset", "assets/bridge.mjs")
	if err != nil || res[0] != true || res[1] != bridge1Path {
		t.Fatalf("asset(bridge.mjs) = %v %v", res, err)
	}
	for _, bad := range []string{"undeclared.txt", "../main.lua", "plugin.toml", "/etc/passwd"} {
		res, err := nodeCall(t, node, addr1, "asset", bad)
		if err != nil || res[0] != false {
			t.Fatalf("asset(%q) should fail, got %v %v", bad, res, err)
		}
	}

	// 3. A failing Apply (empty AssetDir) must leave running rev 1 undisturbed.
	if err := node.Apply(t.Context(), driverPluginFor(node), makePkg("bad", "")); err == nil || !strings.Contains(err.Error(), "without AssetDir") {
		t.Fatalf("Apply without AssetDir = %v, want error", err)
	}
	if res, err := nodeCall(t, node, addr1, "asset", "assets/bridge.mjs"); err != nil || res[0] != true || res[1] != bridge1Path {
		t.Fatalf("rev 1 after failed Apply = %v %v, want %q", res, err, bridge1Path)
	}

	// 4. Two revisions concurrently active: quitting rev 1 keeps reading dir1 while new rev 2 reads dir2.
	held := make(chan []any, 1)
	go func() {
		r, callErr := nodeCall(t, node, addr1, "hold", int64(300), "assets/bridge.mjs")
		if callErr != nil {
			r = []any{false, callErr.Error()}
		}
		held <- r
	}()
	time.Sleep(50 * time.Millisecond)
	if err := node.Apply(t.Context(), driverPluginFor(node), makePkg("2", dir2)); err != nil {
		t.Fatalf("Apply rev 2: %v", err)
	}
	addr2 := startInstance(t, node, "agent-1/harness:1", "asset-harness")
	res2, err := nodeCall(t, node, addr2, "asset", "assets/bridge.mjs")
	if err != nil || res2[0] != true || res2[1] != filepath.Join(dir2, "assets", "bridge.mjs") {
		t.Fatalf("rev 2 asset(bridge.mjs) = %v %v", res2, err)
	}
	res1 := <-held
	if res1[0] != true || res1[1] != bridge1Path {
		t.Fatalf("quitting rev 1 asset(bridge.mjs) = %v, want %q", res1, bridge1Path)
	}

	// 5. Removing the plugin and closing the node must not alter permissions or delete caller AssetDirs.
	if err := node.Apply(t.Context(), driverPluginFor(node)); err != nil {
		t.Fatalf("Apply remove: %v", err)
	}
	bridge1After, err := os.Lstat(bridge1Path)
	if err != nil {
		t.Fatalf("caller AssetDir file disappeared: %v", err)
	}
	if bridge1After.Mode() != bridge1Before.Mode() {
		t.Fatalf("caller AssetDir mode changed: %v -> %v", bridge1Before.Mode(), bridge1After.Mode())
	}
	if got, err := os.ReadFile(bridge1Path); err != nil || string(got) != "rev1" {
		t.Fatalf("caller AssetDir content changed: %q %v", got, err)
	}
}
