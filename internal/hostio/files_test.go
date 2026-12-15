package hostio

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/audit"
	"github.com/yuchanns/bazaar-compute-node/internal/events"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func startHostIOTestNode(t *testing.T, callTimeout time.Duration, pkgs ...plugin.Plugin) func(addr string, args ...any) ([]any, error) {
	t.Helper()
	node, err := spacenet.New(
		spacenet.WithContrib(
			contrib.New("bcn", contrib.WithFS(os.DirFS("../../lua")), contrib.WithPreloads(map[string]moelua.GoFunc{
				lualib.CoreModule:       lualib.Core,
				lualib.BackgroundModule: lualib.Background(nil),
			})),
			audit.Contrib(slog.New(slog.NewJSONHandler(io.Discard, nil))),
			events.Contrib(),
			plugin.Contrib(pkgs, "", nil),
			Contrib(),
		),
		spacenet.WithEnv("bcn_supervisor", "off"),
		spacenet.WithStart("bcn"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for node.Runtime().Handles().FindName("boot") == 0 {
		if time.Now().After(deadline) {
			t.Fatal(".boot did not register")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, name := range []string{audit.ServiceName, plugin.ServiceName, ServiceName} {
		if _, err := node.Launch(name, ""); err != nil {
			t.Fatalf("launch %s: %v", name, err)
		}
	}
	call := func(addr string, args ...any) ([]any, error) {
		ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
		defer cancel()
		return node.Call(ctx, addr, args...)
	}
	if _, err := call(".boot", "boot"); err != nil {
		t.Fatalf("boot: %v", err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		if _, err := call(".plugins", "stop", "none"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(".plugins did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
	return call
}

func TestInspectStampExpiresAfterTTL(t *testing.T) {
	prev := stampTTL
	stampTTL = 80 * time.Millisecond
	t.Cleanup(func() { stampTTL = prev })

	const script = `
local bcn = require "bcn"
local attachments = require "bcn.attachments"

bcn.start({
	inspect_and_expire = function(path, url)
		local facts = attachments.inspect { path = path, max_bytes = 100 }
		local first = attachments.upload { path = path, url = url, field = "file", stamp = facts.stamp }
		bcn.sleep(160)
		local ok, err = pcall(attachments.upload, { path = path, url = url, field = "file", stamp = facts.stamp })
		return first.status, ok, tostring(err)
	end,
})
`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		_, _ = io.Copy(io.Discard, f)
		io.WriteString(w, "ok")
	}))
	defer server.Close()

	workspace := t.TempDir()
	if err := os.WriteFile(filepath.Join(workspace, "a.txt"), []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}

	pkg := &plugin.Lua{
		Manifest: plugin.Manifest{Name: "ttl", Version: "1.0.0", Kind: plugin.Channel, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
		Revision: "1",
	}
	call := startHostIOTestNode(t, 5*time.Second, pkg)

	started, err := call(".plugins", "start", "agent-1/channel:ttl", "ttl", "agent-1", workspace)
	if err != nil || started[0] != "ok" {
		t.Fatalf("start = %v %v", started, err)
	}
	addr := started[1].(string)
	res, err := call(addr, "inspect_and_expire", "a.txt", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if res[0] != int64(200) || res[1] != false || !strings.Contains(res[2].(string), "changed after it was inspected") {
		t.Fatalf("inspect_and_expire = %v", res)
	}
}

func TestTrimNewline(t *testing.T) {
	for in, want := range map[string]string{"a\n": "a", "a\r\n": "a", "a\r": "a\r", "\n": "", "a": "a", "": ""} {
		if got := trimNewline(in); got != want {
			t.Fatalf("trimNewline(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestInspectAcceptsCanonicalPathThroughSymlinkedWorkspace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires elevated privileges on Windows")
	}
	base := t.TempDir()
	realWS := filepath.Join(base, "real-ws")
	linkWS := filepath.Join(base, "link-ws")
	if err := os.MkdirAll(realWS, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realWS, linkWS); err != nil {
		t.Fatal(err)
	}
	targetFile := filepath.Join(realWS, "hello.txt")
	if err := os.WriteFile(targetFile, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	innerLink := filepath.Join(realWS, "inner-link.txt")
	if err := os.Symlink(targetFile, innerLink); err != nil {
		t.Fatal(err)
	}
	canonicalRealWS, err := filepath.EvalSymlinks(realWS)
	if err != nil {
		t.Fatal(err)
	}

	const script = `
local bcn = require "bcn"
local attachments = require "bcn.attachments"

bcn.start({
	inspect = function(path)
		return attachments.inspect { path = path, max_bytes = 100 }
	end,
})
`
	pkg := &plugin.Lua{
		Manifest: plugin.Manifest{Name: "sym", Version: "1.0.0", Kind: plugin.Channel, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
		Revision: "1",
	}
	call := startHostIOTestNode(t, 5*time.Second, pkg)
	started, err := call(".plugins", "start", "agent-1/channel:sym", "sym", "agent-1", linkWS)
	if err != nil || started[0] != "ok" {
		t.Fatalf("start = %v %v", started, err)
	}
	addr := started[1].(string)

	// Canonical path (resolved workspace) must be accepted as inside and non-symlink.
	res, err := call(addr, "inspect", filepath.Join(canonicalRealWS, "hello.txt"))
	if err != nil {
		t.Fatal(err)
	}
	facts := res[0].(map[any]any)
	if facts["inside"] != true || facts["symlink"] != false || facts["regular"] != true || facts["size_bytes"] != int64(5) {
		t.Fatalf("canonical path facts = %#v", facts)
	}

	// Path via symlinked workspace must also be accepted as inside and non-symlink.
	res, err = call(addr, "inspect", filepath.Join(linkWS, "hello.txt"))
	if err != nil {
		t.Fatal(err)
	}
	facts = res[0].(map[any]any)
	if facts["inside"] != true || facts["symlink"] != false {
		t.Fatalf("workspace-link path facts = %#v", facts)
	}

	// An internal symlink inside the workspace must still be rejected as symlink=true.
	res, err = call(addr, "inspect", filepath.Join(canonicalRealWS, "inner-link.txt"))
	if err != nil {
		t.Fatal(err)
	}
	facts = res[0].(map[any]any)
	if facts["inside"] != true || facts["symlink"] != true {
		t.Fatalf("inner symlink facts = %#v", facts)
	}
}

type wsOnlyGrant struct{ root string }

func (g wsOnlyGrant) Module(name string) error {
	if name == "bcn.fs" {
		return nil
	}
	return os.ErrPermission
}
func (g wsOnlyGrant) Dial(plugin.Endpoint) error { return os.ErrPermission }
func (g wsOnlyGrant) Exec(plugin.Command) error  { return os.ErrPermission }
func (g wsOnlyGrant) Env(string) error           { return os.ErrPermission }
func (g wsOnlyGrant) Call(string, string) error  { return os.ErrPermission }
func (g wsOnlyGrant) Read(path string) error {
	rel, err := filepath.Rel(g.root, path)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil
	}
	return os.ErrPermission
}
func (g wsOnlyGrant) Write(path string) error { return g.Read(path) }

type grantedLua struct {
	*plugin.Lua
	grant plugin.Grant
}

func (g grantedLua) Grant(plugin.Instance) (plugin.Grant, error) { return g.grant, nil }

func TestFSListStatSkipsSymlinks(t *testing.T) {
	ws := t.TempDir()
	outside := t.TempDir()
	realWS, err := filepath.EvalSymlinks(ws)
	if err != nil {
		t.Fatal(err)
	}
	regular := filepath.Join(ws, "regular.txt")
	if err := os.WriteFile(regular, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(ws, "subdir")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secret, []byte("nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(regular, filepath.Join(ws, "in-link.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(ws, "escape-link.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(ws, "missing-target"), filepath.Join(ws, "broken-link.txt")); err != nil {
		t.Fatal(err)
	}

	const script = `
local bcn = require "bcn"
local fs = require "bcn.fs"

bcn.start({
	list = function(path, opts)
		local ok, res = pcall(fs.list, path, opts)
		if not ok then
			return false, type(res) == "table" and res.code or tostring(res)
		end
		return true, res
	end,
})
`
	pkg := grantedLua{
		Lua: &plugin.Lua{
			Manifest: plugin.Manifest{Name: "fslist", Version: "1.0.0", Kind: plugin.Starlink, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
			Revision: "1",
		},
		grant: wsOnlyGrant{root: realWS},
	}
	call := startHostIOTestNode(t, 5*time.Second, pkg)
	started, err := call(".plugins", "start", "node/starlink:fslist", "fslist", "", "")
	if err != nil || started[0] != "ok" {
		t.Fatalf("start = %v %v", started, err)
	}
	addr := started[1].(string)

	// Plain fs.list(ws) still returns all entry names.
	res, err := call(addr, "list", ws, nil)
	if err != nil || res[0] != true {
		t.Fatalf("plain list = %v %v", res, err)
	}
	plain := res[1].(map[any]any)
	if len(plain) != 5 {
		t.Fatalf("plain list count = %d, want 5 (%#v)", len(plain), plain)
	}

	// fs.list(ws, { stat = true }) skips all symlinks (internal, escaping, broken) in one call.
	res, err = call(addr, "list", ws, map[string]any{"stat": true})
	if err != nil || res[0] != true {
		t.Fatalf("stat list = %v %v", res, err)
	}
	items := res[1].(map[any]any)
	if len(items) != 2 {
		t.Fatalf("stat list count = %d, want 2 (%#v)", len(items), items)
	}
	first := items[int64(1)].(map[any]any)
	second := items[int64(2)].(map[any]any)
	if first["name"] != "regular.txt" || first["dir"] != false || first["size"] != int64(5) || first["modified_ms"].(int64) <= 0 {
		t.Fatalf("first entry = %#v", first)
	}
	if second["name"] != "subdir" || second["dir"] != true || second["modified_ms"].(int64) <= 0 {
		t.Fatalf("second entry = %#v", second)
	}

	// Outside grant is denied cleanly.
	res, err = call(addr, "list", outside, map[string]any{"stat": true})
	if err != nil || res[0] != false || res[1] != CodeGrantDenied {
		t.Fatalf("outside list = %v %v, want grant_denied", res, err)
	}

	// Empty or relative paths for a caller without a workspace (starlink) are rejected rather than resolved against cwd.
	for _, bad := range []string{"", ".", "relative.txt"} {
		res, err = call(addr, "list", bad, nil)
		if err != nil || res[0] != false || res[1] != CodeInvalidArgument {
			t.Fatalf("list(%q) = %v %v, want invalid_argument", bad, res, err)
		}
	}
}

func TestFSWriteAndRemove(t *testing.T) {
	ws := t.TempDir()
	outside := t.TempDir()
	realWS, err := filepath.EvalSymlinks(ws)
	if err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(outside, "keep.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	internalTarget := filepath.Join(ws, "target.txt")
	if err := os.WriteFile(internalTarget, []byte("orig"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ws, "existing-dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	hasSymlinks := runtime.GOOS != "windows"
	if hasSymlinks {
		if err := os.Symlink(internalTarget, filepath.Join(ws, "in-link.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideFile, filepath.Join(ws, "out-link.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(ws, "escape-dir")); err != nil {
			t.Fatal(err)
		}
	}

	const script = `
local bcn = require "bcn"
local fs = require "bcn.fs"

bcn.start({
	write = function(path, data, opts)
		local ok, res = pcall(fs.write, path, data, opts)
		if not ok then
			return false, type(res) == "table" and res.code or tostring(res)
		end
		return true, res
	end,
	remove = function(path, opts)
		local ok, res = pcall(fs.remove, path, opts)
		if not ok then
			return false, type(res) == "table" and res.code or tostring(res)
		end
		return true
	end,
	read = function(path)
		return fs.read(path)
	end,
})
`
	pkg := grantedLua{
		Lua: &plugin.Lua{
			Manifest: plugin.Manifest{Name: "fswrite", Version: "1.0.0", Kind: plugin.Harness, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
			Revision: "1",
		},
		grant: wsOnlyGrant{root: realWS},
	}
	call := startHostIOTestNode(t, 5*time.Second, pkg)
	started, err := call(".plugins", "start", "agent-1/harness:fswrite", "fswrite", "agent-1", ws)
	if err != nil || started[0] != "ok" {
		t.Fatalf("start = %v %v", started, err)
	}
	addr := started[1].(string)

	// Write nested file (creates missing parent dirs) and read back.
	res, err := call(addr, "write", ".bcn-dsh/bridge.mjs", "export const ok = 1;\n", nil)
	if err != nil || res[0] != true || res[1] != int64(21) {
		t.Fatalf("write nested = %v %v", res, err)
	}
	readRes, err := call(addr, "read", ".bcn-dsh/bridge.mjs")
	if err != nil || readRes[0] != "export const ok = 1;\n" {
		t.Fatalf("read back = %v %v", readRes, err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(ws, ".bcn-dsh", "bridge.mjs"))
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("default mode = %v %v, want 0600", info, err)
		}
	}

	// Overwrite with empty string and explicit mode.
	res, err = call(addr, "write", ".bcn-dsh/bridge.mjs", "", map[string]any{"mode": int64(0o640)})
	if err != nil || res[0] != true || res[1] != int64(0) {
		t.Fatalf("write empty = %v %v", res, err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(ws, ".bcn-dsh", "bridge.mjs"))
		if err != nil || info.Mode().Perm() != 0o640 {
			t.Fatalf("custom mode = %v %v, want 0640", info, err)
		}
	}

	// Reject invalid mode, directory target, empty path, and outside-grant target.
	res, err = call(addr, "write", "badmode.txt", "x", map[string]any{"mode": int64(0o1000)})
	if err != nil || res[0] != false || res[1] != CodeInvalidArgument {
		t.Fatalf("bad mode = %v %v, want invalid_argument", res, err)
	}
	res, err = call(addr, "write", "existing-dir", "x", nil)
	if err != nil || res[0] != false || res[1] != CodeInvalidArgument {
		t.Fatalf("dir target = %v %v, want invalid_argument", res, err)
	}
	res, err = call(addr, "write", "", "x", nil)
	if err != nil || res[0] != false || res[1] != CodeInvalidArgument {
		t.Fatalf("empty path = %v %v, want invalid_argument", res, err)
	}
	res, err = call(addr, "write", "trailing/", "x", nil)
	if err != nil || res[0] != false || res[1] != CodeInvalidArgument {
		t.Fatalf("trailing slash path = %v %v, want invalid_argument", res, err)
	}
	res, err = call(addr, "write", filepath.Join(outside, "nope.txt"), "x", nil)
	if err != nil || res[0] != false || res[1] != CodeGrantDenied {
		t.Fatalf("outside write = %v %v, want grant_denied", res, err)
	}

	if hasSymlinks {
		// Refuse writing through internal or escaping symlinks, and through escaping parent symlinks.
		for _, p := range []string{"in-link.txt", "out-link.txt"} {
			res, err = call(addr, "write", p, "clobber", nil)
			if err != nil || res[0] != false || res[1] != CodeInvalidArgument {
				t.Fatalf("symlink write(%q) = %v %v, want invalid_argument", p, res, err)
			}
		}
		res, err = call(addr, "write", "escape-dir/pwn.txt", "clobber", nil)
		if err != nil || res[0] != false || res[1] != CodeGrantDenied {
			t.Fatalf("escape-dir write = %v %v, want grant_denied", res, err)
		}
		res, err = call(addr, "remove", "escape-dir/keep.txt", nil)
		if err != nil || res[0] != false || res[1] != CodeGrantDenied {
			t.Fatalf("escape-dir remove = %v %v, want grant_denied", res, err)
		}
		// Removing a symlink inside workspace removes only the link, leaving the outside target intact.
		res, err = call(addr, "remove", "out-link.txt", nil)
		if err != nil || res[0] != true {
			t.Fatalf("remove symlink = %v %v", res, err)
		}
		if data, err := os.ReadFile(outsideFile); err != nil || string(data) != "secret" {
			t.Fatalf("outside target modified/removed: %q %v", data, err)
		}
		if data, err := os.ReadFile(internalTarget); err != nil || string(data) != "orig" {
			t.Fatalf("internal target modified: %q %v", data, err)
		}
	}

	// Refuse removing non-empty directory without recursive, then remove recursively.
	res, err = call(addr, "remove", ".bcn-dsh", nil)
	if err != nil || res[0] != false {
		t.Fatalf("non-recursive remove non-empty dir = %v %v, want error", res, err)
	}
	res, err = call(addr, "remove", ".bcn-dsh", map[string]any{"recursive": true})
	if err != nil || res[0] != true {
		t.Fatalf("recursive remove = %v %v", res, err)
	}
	if _, err := os.Stat(filepath.Join(ws, ".bcn-dsh")); !os.IsNotExist(err) {
		t.Fatalf(".bcn-dsh still exists after recursive remove: %v", err)
	}

	// Missing path returns not_found for both normal and recursive remove.
	for _, opts := range []any{nil, map[string]any{"recursive": true}} {
		res, err = call(addr, "remove", ".bcn-dsh", opts)
		if err != nil || res[0] != false || res[1] != CodeNotFound {
			t.Fatalf("remove missing(%v) = %v %v, want not_found", opts, res, err)
		}
	}

	// Refuse removing the workspace root itself or an outside path.
	res, err = call(addr, "remove", ".", map[string]any{"recursive": true})
	if err != nil || res[0] != false || res[1] != CodeInvalidArgument {
		t.Fatalf("remove workspace root = %v %v, want invalid_argument", res, err)
	}
	res, err = call(addr, "remove", outsideFile, nil)
	if err != nil || res[0] != false || res[1] != CodeGrantDenied {
		t.Fatalf("remove outside = %v %v, want grant_denied", res, err)
	}
}
