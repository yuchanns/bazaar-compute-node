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
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/timer"
)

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
	native := strings.Join([]string{timer.ServiceName, audit.ServiceName, plugin.ServiceName, ServiceName}, " ")
	node, err := spacenet.New(
		spacenet.WithContrib(
			contrib.New("bcn", contrib.WithFS(os.DirFS("../../lua")), contrib.WithPreloads(map[string]moelua.GoFunc{
				lualib.CoreModule:       lualib.Core,
				lualib.BackgroundModule: lualib.Background(nil),
			})),
			timer.Contrib(),
			audit.Contrib(slog.New(slog.NewJSONHandler(io.Discard, nil))),
			plugin.Contrib([]plugin.Plugin{pkg}),
			Contrib(),
		),
		spacenet.WithEnv("bcn_native", native),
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

	call := func(addr string, args ...any) ([]any, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		return node.Call(ctx, addr, args...)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := call(".plugins", "stop", "none"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(".plugins did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}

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
	native := strings.Join([]string{timer.ServiceName, audit.ServiceName, plugin.ServiceName, ServiceName}, " ")
	node, err := spacenet.New(
		spacenet.WithContrib(
			contrib.New("bcn", contrib.WithFS(os.DirFS("../../lua")), contrib.WithPreloads(map[string]moelua.GoFunc{
				lualib.CoreModule:       lualib.Core,
				lualib.BackgroundModule: lualib.Background(nil),
			})),
			timer.Contrib(),
			audit.Contrib(slog.New(slog.NewJSONHandler(io.Discard, nil))),
			plugin.Contrib([]plugin.Plugin{pkg}),
			Contrib(),
		),
		spacenet.WithEnv("bcn_native", native),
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
	call := func(addr string, args ...any) ([]any, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		return node.Call(ctx, addr, args...)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := call(".plugins", "stop", "none"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(".plugins did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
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
