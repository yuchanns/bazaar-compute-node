package bcn

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func startPrimitivesNode(t *testing.T, script string, workspace string, deny map[string]string) (*Node, string) {
	t.Helper()
	bin := t.TempDir()
	name := "bcnhelper"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, name), data, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	p := ioPackage{&LuaPlugin{
		Manifest: Manifest{Name: "prim", Version: "1.0.0", Kind: KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
		Revision: "1",
	}, ioGrant{deny}}
	node := pluginNode(t, p)
	res, err := nodeCall(t, node, ".plugins", "start", "agent-1/harness:prim", "prim", "agent-1", workspace)
	if err != nil || res[0] != "ok" {
		t.Fatalf("start = %v %v", res, err)
	}
	address := res[1].(string)
	waitFor(t, func() bool { _, err := nodeCall(t, node, address, "ping"); return err == nil })
	return node, address
}

func TestPluginSandboxHostPrimitives(t *testing.T) {
	const script = `
local bcn = require "bcn"
bcn.start({
	ping = function() return "pong" end,
	check = function()
		assert(bcn.json.is_array(bcn.json.decode("[]")) == true)
		assert(bcn.json.is_array({}) == false)
		assert(bcn.yaml.is_array(bcn.yaml.decode("[]")) == true)
		local dec = bcn.json.decode('{"a":null,"b":[1,null,2]}', { omit_null = true })
		assert(dec.a == nil and #dec.b == 2 and bcn.json.is_array(dec.b) == true)
		local stripped = bcn.json.strip_nulls({ a = bcn.json.null, b = { 1, bcn.json.null, 2 } })
		assert(bcn.json.encode(stripped) == '{"b":[1,2]}')
		assert(bcn.text.trim(" \u{3000}hi\t") == "hi")
		assert(bcn.text.is_blank("\u{00a0}\x1f\r\n") == true)
		assert(bcn.text.replace("a%1b", "%1", "$") == "a$b")
		assert(bcn.text.replace("abc", "", "x") == "abc")
		local lines = bcn.text.splitlines("a\r\nb\n")
		assert(#lines == 2 and lines[1] == "a" and lines[2] == "b")
		assert(bcn.path.ext("foo/bar.md") == ".md")
		assert(bcn.path.to_file_uri("/tmp/a b?c#d") == "file:///tmp/a%20b%3Fc%23d")
		return true
	end,
})
`
	node, addr := startPrimitivesNode(t, script, t.TempDir(), nil)
	res := ioCall(t, node, addr, "check")
	if len(res) != 1 || res[0] != true {
		t.Fatalf("check = %v", res)
	}
}

func TestInspectRelativePathAndBoundaries(t *testing.T) {
	const script = `
local bcn = require "bcn"
local attachments = require "bcn.attachments"

bcn.start({
	ping = function() return "pong" end,
	inspect = function(path, max_bytes)
		local facts = attachments.inspect { path = path, max_bytes = max_bytes }
		local has_stamp = facts.stamp ~= nil
		if has_stamp then
			attachments.release(facts.stamp)
		end
		return facts.inside, facts.relative_path, facts.symlink, facts.regular, facts.too_large == true, has_stamp
	end,
})
`
	base := t.TempDir()
	realWS := filepath.Join(base, "ws")
	siblingWS := filepath.Join(base, "ws-sibling")
	subDir := filepath.Join(realWS, "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(siblingWS, 0o755); err != nil {
		t.Fatal(err)
	}
	targetFile := filepath.Join(subDir, "a.txt")
	if err := os.WriteFile(targetFile, []byte("hello world"), 0o600); err != nil {
		t.Fatal(err)
	}
	siblingFile := filepath.Join(siblingWS, "a.txt")
	if err := os.WriteFile(siblingFile, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}

	wsForNode := realWS
	if runtime.GOOS != "windows" {
		linkWS := filepath.Join(base, "ws-link")
		if err := os.Symlink(realWS, linkWS); err != nil {
			t.Fatal(err)
		}
		wsForNode = linkWS
		innerLink := filepath.Join(realWS, "link.txt")
		if err := os.Symlink(targetFile, innerLink); err != nil {
			t.Fatal(err)
		}
	}

	node, addr := startPrimitivesNode(t, script, wsForNode, nil)

	// Relative path inside symlinked workspace
	res := ioCall(t, node, addr, "inspect", filepath.Join("sub", "a.txt"), int64(100))
	if res[0] != true || res[1] != "sub/a.txt" || res[2] != false || res[3] != true || res[4] != false || res[5] != true {
		t.Fatalf("relative inspect = %v", res)
	}

	// Absolute path inside workspace (via symlinked workspace path)
	res = ioCall(t, node, addr, "inspect", filepath.Join(wsForNode, "sub", "a.txt"), int64(100))
	if res[0] != true || res[1] != "sub/a.txt" || res[3] != true || res[5] != true {
		t.Fatalf("abs inspect = %v", res)
	}

	// Outside workspace with same-prefix sibling directory
	res = ioCall(t, node, addr, "inspect", siblingFile, int64(100))
	if res[0] != false || res[1] != nil || res[3] != false || res[5] != false {
		t.Fatalf("sibling inspect = %v", res)
	}

	// Directory inside workspace (non-regular, no stamp)
	res = ioCall(t, node, addr, "inspect", "sub", int64(100))
	if res[0] != true || res[1] != "sub" || res[3] != false || res[5] != false {
		t.Fatalf("dir inspect = %v", res)
	}

	// Too large (no stamp)
	res = ioCall(t, node, addr, "inspect", "sub/a.txt", int64(3))
	if res[0] != true || res[1] != "sub/a.txt" || res[3] != true || res[4] != true || res[5] != false {
		t.Fatalf("too_large inspect = %v", res)
	}

	// Internal symlink (symlink=true, regular=false, no stamp)
	if runtime.GOOS != "windows" {
		res = ioCall(t, node, addr, "inspect", "link.txt", int64(100))
		if res[0] != true || res[1] != "link.txt" || res[2] != true || res[3] != false || res[5] != false {
			t.Fatalf("symlink inspect = %v", res)
		}
	}
}

func TestProcessRunAndWriteLine(t *testing.T) {
	const script = `
local bcn = require "bcn"
local process = require "bcn.process"

bcn.start({
	ping = function() return "pong" end,
	run = function(opts)
		local ok, res = pcall(process.run, opts)
		if not ok then
			return false, type(res) == "table" and res.code or nil, tostring(res)
		end
		return true, res.code, res.stdout, res.stderr, res.truncated
	end,
	start_long = function(beat)
		bcn.fork(function()
			pcall(process.run, {
				command = "bcnhelper",
				env = { BCN_IO_HELPER = "tree_hold_pipes", BCN_IO_BEAT = beat },
			})
		end)
		return true
	end,
	concurrent_write_line = function()
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "echo_lines" }, trim_newline = true }
		local longA = string.rep("A", 5000)
		local shortB = string.rep("B", 120)
		local done = 0
		local parent = coroutine.running()
		local function finish()
			done = done + 1
			if done == 2 then
				bcn.wakeup(parent)
			end
		end
		bcn.fork(function()
			for i = 1, 10 do
				p:write_line(longA)
				p:write_line("")
			end
			finish()
		end)
		bcn.fork(function()
			for i = 1, 10 do
				p:write_line(shortB)
				p:write("RAW\n")
			end
			finish()
		end)
		while done < 2 do
			bcn.wait(parent)
		end
		p:close_stdin()
		local counts = { longA = 0, shortB = 0, empty = 0, raw = 0, bad = 0 }
		while true do
			local line = p:read_line()
			if line == nil then break end
			if line == longA then
				counts.longA = counts.longA + 1
			elseif line == shortB then
				counts.shortB = counts.shortB + 1
			elseif line == "" then
				counts.empty = counts.empty + 1
			elseif line == "RAW" then
				counts.raw = counts.raw + 1
			else
				counts.bad = counts.bad + 1
			end
		end
		local code = p:wait()
		return code, counts.longA, counts.shortB, counts.empty, counts.raw, counts.bad
	end,
})
`
	workspace := t.TempDir()
	node, addr := startPrimitivesNode(t, script, workspace, nil)

	t.Run("concurrent_flood_no_newline", func(t *testing.T) {
		res := ioCall(t, node, addr, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "flood"},
			"timeout_ms": int64(5000),
		})
		if res[0] != true || res[1] != int64(0) || res[4] != false {
			t.Fatalf("flood = %v", res)
		}
		if got := res[2].(string); len(got) != 256*1024 || strings.Trim(got, "O") != "" {
			t.Fatalf("stdout len=%d", len(got))
		}
		if got := res[3].(string); len(got) != 256*1024 || strings.Trim(got, "E") != "" {
			t.Fatalf("stderr len=%d", len(got))
		}
	})

	t.Run("stdin_eof_and_payload", func(t *testing.T) {
		// No stdin -> immediately closed (EOF)
		res := ioCall(t, node, addr, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "read_stdin"},
			"timeout_ms": int64(5000),
		})
		if res[0] != true || res[1] != int64(0) || res[2] != "" {
			t.Fatalf("empty stdin = %v", res)
		}
		// With stdin containing NUL
		payload := "hello\x00world\nsecond"
		res = ioCall(t, node, addr, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "read_stdin"},
			"stdin":      payload,
			"timeout_ms": int64(5000),
		})
		if res[0] != true || res[1] != int64(0) || res[2] != payload {
			t.Fatalf("payload stdin = %v", res)
		}
	})

	t.Run("raw_bytes_and_nonzero_exit", func(t *testing.T) {
		res := ioCall(t, node, addr, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "raw_bytes"},
			"timeout_ms": int64(5000),
		})
		if res[0] != true || res[1] != int64(7) || res[2] != "line1\r\n\r\n\x00tail" || res[3] != "err\x00\n\nend" {
			t.Fatalf("raw_bytes = %q", res)
		}
	})

	t.Run("max_output_bytes_truncates_without_deadlock", func(t *testing.T) {
		res := ioCall(t, node, addr, "run", map[string]any{
			"command":          "bcnhelper",
			"env":              map[string]any{"BCN_IO_HELPER": "flood", "BCN_IO_FLOOD_SIZE": "small"},
			"max_output_bytes": int64(64),
			"timeout_ms":       int64(5000),
		})
		if res[0] != true || res[1] != int64(0) || res[4] != true {
			t.Fatalf("truncated = %v", res)
		}
		if len(res[2].(string)) != 64 || len(res[3].(string)) != 64 {
			t.Fatalf("expected 64/64 bytes, got %d/%d", len(res[2].(string)), len(res[3].(string)))
		}
	})

	t.Run("timeout_unconsumed_stdin", func(t *testing.T) {
		started := time.Now()
		res := ioCall(t, node, addr, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "ignore_stdin"},
			"stdin":      strings.Repeat("X", 512*1024),
			"timeout_ms": int64(200),
		})
		if res[0] != false || res[1] != "timeout" {
			t.Fatalf("timeout_unconsumed_stdin = %v", res)
		}
		if time.Since(started) > 5*time.Second {
			t.Fatalf("took too long: %v", time.Since(started))
		}
	})

	t.Run("timeout_kills_process_tree", func(t *testing.T) {
		beat := filepath.Join(workspace, "run-timeout-beat")
		res := ioCall(t, node, addr, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "tree_hold_pipes", "BCN_IO_BEAT": beat},
			"timeout_ms": int64(250),
		})
		if res[0] != false || res[1] != "timeout" {
			t.Fatalf("timeout_kills_process_tree = %v", res)
		}
		time.Sleep(100 * time.Millisecond)
		if beating(beat) {
			t.Fatal("grandchild outlived process.run timeout")
		}
	})

	t.Run("orphan_descendant_reaped_after_direct_exit", func(t *testing.T) {
		beat := filepath.Join(workspace, "run-orphan-beat")
		res := ioCall(t, node, addr, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "orphan", "BCN_IO_BEAT": beat},
			"timeout_ms": int64(5000),
		})
		if res[0] != true || res[1] != int64(7) || res[2] != "parent-done\n" {
			t.Fatalf("orphan = %v", res)
		}
		time.Sleep(100 * time.Millisecond)
		if beating(beat) {
			t.Fatal("orphan grandchild outlived direct exit")
		}
	})

	t.Run("errors_and_grants", func(t *testing.T) {
		res := ioCall(t, node, addr, "run", map[string]any{"command": "definitely-not-a-bcn-cmd-xyz"})
		if res[0] != false || res[1] != "not_found" {
			t.Fatalf("missing cmd = %v", res)
		}
		res = ioCall(t, node, addr, "run", map[string]any{
			"command": "bcnhelper",
			"dir":     filepath.Join(workspace, "does-not-exist-dir"),
			"env":     map[string]any{"BCN_IO_HELPER": "read_stdin"},
		})
		if res[0] != false || res[1] != "not_found" {
			t.Fatalf("invalid dir = %v", res)
		}
		notADir := filepath.Join(workspace, "not-a-dir.txt")
		if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		res = ioCall(t, node, addr, "run", map[string]any{
			"command": "bcnhelper",
			"dir":     notADir,
			"env":     map[string]any{"BCN_IO_HELPER": "read_stdin"},
		})
		if res[0] != false || res[1] != "invalid_argument" {
			t.Fatalf("file as dir = %v", res)
		}
		res = ioCall(t, node, addr, "run", map[string]any{"command": "./bcnhelper"})
		if res[0] != false || res[1] != "invalid_argument" {
			t.Fatalf("non-bare cmd = %v", res)
		}
		res = ioCall(t, node, addr, "run", map[string]any{"command": "bcnhelper", "timeout_ms": int64(-1)})
		if res[0] != false || res[1] != "invalid_argument" {
			t.Fatalf("neg timeout = %v", res)
		}
		res = ioCall(t, node, addr, "run", map[string]any{"command": "bcnhelper", "max_output_bytes": int64(-1)})
		if res[0] != false || res[1] != "invalid_argument" {
			t.Fatalf("neg max_output_bytes = %v", res)
		}

		deniedNode, deniedAddr := startPrimitivesNode(t, script, t.TempDir(), map[string]string{"exec": "bcnhelper"})
		res = ioCall(t, deniedNode, deniedAddr, "run", map[string]any{"command": "bcnhelper"})
		if res[0] != false || res[1] != "grant_denied" {
			t.Fatalf("grant denied = %v", res)
		}
	})

	t.Run("concurrent_write_line_and_write", func(t *testing.T) {
		res := ioCall(t, node, addr, "concurrent_write_line")
		if res[0] != int64(0) || res[1] != int64(10) || res[2] != int64(10) || res[3] != int64(10) || res[4] != int64(10) || res[5] != int64(0) {
			t.Fatalf("concurrent_write_line = %v", res)
		}
	})

	t.Run("owner_exit_cleans_tree_and_next_run_works", func(t *testing.T) {
		ws := t.TempDir()
		n, a := startPrimitivesNode(t, script, ws, nil)
		beat := filepath.Join(ws, "owner-exit-beat")
		ioCall(t, n, a, "start_long", beat)
		waitFor(t, func() bool { _, err := os.Stat(beat); return err == nil })
		if _, err := nodeCall(t, n, ".plugins", "stop", "agent-1/harness:prim"); err != nil {
			t.Fatalf("stop owner: %v", err)
		}
		time.Sleep(150 * time.Millisecond)
		if beating(beat) {
			t.Fatal("child outlived owner exit")
		}
		// Subsequent independent instance still runs cleanly.
		started, err := nodeCall(t, n, ".plugins", "start", "agent-1/harness:prim2", "prim", "agent-1", ws)
		if err != nil || started[0] != "ok" {
			t.Fatalf("restart = %v %v", started, err)
		}
		a2 := started[1].(string)
		waitFor(t, func() bool { _, err := nodeCall(t, n, a2, "ping"); return err == nil })
		res := ioCall(t, n, a2, "run", map[string]any{
			"command":    "bcnhelper",
			"env":        map[string]any{"BCN_IO_HELPER": "read_stdin"},
			"stdin":      "after-stop",
			"timeout_ms": int64(5000),
		})
		if res[0] != true || res[1] != int64(0) || res[2] != "after-stop" {
			t.Fatalf("post-stop run = %v", res)
		}
	})
}

func TestFSWatch(t *testing.T) {
	const script = `
local bcn = require "bcn"
local fs = require "bcn.fs"

local watchers = {}
local events = {}
local next_id = 0

bcn.start({
	ping = function() return "pong" end,
	open = function(paths)
		local ok, w = pcall(fs.watch, paths)
		if not ok then
			return false, type(w) == "table" and w.code or nil, tostring(w)
		end
		next_id = next_id + 1
		local id = next_id
		watchers[id] = w
		events[id] = {}
		bcn.fork(function()
			while true do
				local path, kind, detail = w:next()
				if path == nil then
					events[id][#events[id] + 1] = { closed = true }
					break
				end
				events[id][#events[id] + 1] = { path = path, kind = kind, detail = detail }
			end
		end)
		return true, id
	end,
	drain = function(id)
		local list = events[id] or {}
		events[id] = {}
		return bcn.json.encode(bcn.json.array(list))
	end,
	close = function(id)
		local w = watchers[id]
		if w then
			w:close()
			w:close() -- idempotent
		end
		return true
	end,
})
`
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", homeDir)
	}
	workspace := t.TempDir()
	sessionWS := t.TempDir()
	node, addr := startPrimitivesNode(t, script, workspace, nil)

	openWatch := func(paths []any) int64 {
		t.Helper()
		res := ioCall(t, node, addr, "open", paths)
		if res[0] != true {
			t.Fatalf("open(%v) failed: %v", paths, res)
		}
		return res[1].(int64)
	}
	drain := func(id int64) string {
		t.Helper()
		res := ioCall(t, node, addr, "drain", id)
		return res[0].(string)
	}
	waitEvent := func(t *testing.T, id int64, wantSubstr string) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		var seen strings.Builder
		for time.Now().Before(deadline) {
			chunk := drain(id)
			if chunk != "[]" {
				seen.WriteString(chunk)
				if strings.Contains(seen.String(), wantSubstr) {
					return
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %q on watcher %d; saw %s", wantSubstr, id, seen.String())
	}
	assertNoEvent := func(t *testing.T, id int64, dur time.Duration) {
		t.Helper()
		time.Sleep(dur)
		if got := drain(id); got != "[]" {
			t.Fatalf("unexpected events on watcher %d: %s", id, got)
		}
	}

	t.Run("existing_write_and_unrelated_ignored", func(t *testing.T) {
		target := filepath.Join(workspace, "existing.md")
		if err := os.WriteFile(target, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		id := openWatch([]any{"existing.md"})
		defer ioCall(t, node, addr, "close", id)

		// Unrelated sibling in same directory must not trigger an event.
		if err := os.WriteFile(filepath.Join(workspace, "unrelated.md"), []byte("noise"), 0o600); err != nil {
			t.Fatal(err)
		}
		assertNoEvent(t, id, 150*time.Millisecond)

		if err := os.WriteFile(target, []byte("v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"existing.md"`)
	})

	t.Run("missing_file_created", func(t *testing.T) {
		id := openWatch([]any{"later.md"})
		defer ioCall(t, node, addr, "close", id)

		if err := os.WriteFile(filepath.Join(workspace, "later.md"), []byte("created"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"later.md"`)
	})

	t.Run("missing_multilevel_parents", func(t *testing.T) {
		id := openWatch([]any{".agents/nested/AGENTS.md"})
		defer ioCall(t, node, addr, "close", id)

		// Creating only an empty parent directory must not emit a spurious target change.
		if err := os.Mkdir(filepath.Join(workspace, ".agents"), 0o755); err != nil {
			t.Fatal(err)
		}
		assertNoEvent(t, id, 150*time.Millisecond)

		// Fast nested mkdir + file write (tests re-watch window).
		nested := filepath.Join(workspace, ".agents", "nested")
		if err := os.MkdirAll(nested, 0o755); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(nested, "AGENTS.md")
		if err := os.WriteFile(target, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":".agents/nested/AGENTS.md"`)

		// Subsequent modification still observed.
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)
		if err := os.WriteFile(target, []byte("v2-longer"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":".agents/nested/AGENTS.md"`)
	})

	t.Run("atomic_rename_replace_twice_and_write", func(t *testing.T) {
		target := filepath.Join(workspace, "atomic.json")
		if err := os.WriteFile(target, []byte("v0"), 0o600); err != nil {
			t.Fatal(err)
		}
		id := openWatch([]any{"atomic.json"})
		defer ioCall(t, node, addr, "close", id)

		for i := 1; i <= 2; i++ {
			tmp := filepath.Join(workspace, fmt.Sprintf(".atomic.tmp.%d", i))
			if err := os.WriteFile(tmp, []byte(fmt.Sprintf("v%d", i)), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(tmp, target); err != nil {
				t.Fatal(err)
			}
			waitEvent(t, id, `"path":"atomic.json"`)
			time.Sleep(50 * time.Millisecond)
			_ = drain(id)
		}
		// Direct write after atomic replaces still observed.
		if err := os.WriteFile(target, []byte("v3-direct"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"atomic.json"`)
	})

	t.Run("delete_and_recreate_target", func(t *testing.T) {
		target := filepath.Join(workspace, "recreate.md")
		if err := os.WriteFile(target, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		id := openWatch([]any{"recreate.md"})
		defer ioCall(t, node, addr, "close", id)

		if err := os.Remove(target); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"recreate.md"`)
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)

		if err := os.WriteFile(target, []byte("v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"recreate.md"`)
	})

	t.Run("parent_dir_rename_and_delete_recreate", func(t *testing.T) {
		sub := filepath.Join(workspace, "sub")
		target := filepath.Join(sub, "cfg.md")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		id := openWatch([]any{"sub/cfg.md"})
		defer ioCall(t, node, addr, "close", id)

		// Rename parent dir away, recreate, and write target.
		backup := filepath.Join(workspace, "sub.bak")
		if err := os.Rename(sub, backup); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"sub/cfg.md"`)
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)

		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte("v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"sub/cfg.md"`)
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)

		// Remove parent dir completely, recreate, and write target again.
		if err := os.RemoveAll(sub); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"sub/cfg.md"`)
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)

		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte("v3"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"sub/cfg.md"`)
	})

	t.Run("session_workspace_and_tilde_home", func(t *testing.T) {
		sessionFile := filepath.Join(sessionWS, "AGENTS.md")
		id := openWatch([]any{sessionFile, "~/.claude/CLAUDE.md"})
		defer ioCall(t, node, addr, "close", id)

		if err := os.WriteFile(sessionFile, []byte("session"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"kind":"change"`)
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)

		claudeDir := filepath.Join(homeDir, ".claude")
		if err := os.MkdirAll(claudeDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(claudeDir, "CLAUDE.md"), []byte("home"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"~/.claude/CLAUDE.md"`)
	})

	t.Run("independent_watchers_and_idempotent_close", func(t *testing.T) {
		target := filepath.Join(workspace, "shared.md")
		if err := os.WriteFile(target, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		idA := openWatch([]any{"shared.md"})
		idB := openWatch([]any{"shared.md"})
		defer ioCall(t, node, addr, "close", idB)

		// Close A (idempotent, wakes its blocked next() coroutine)
		ioCall(t, node, addr, "close", idA)
		waitEvent(t, idA, `"closed":true`)

		// B must still observe changes to the same path
		if err := os.WriteFile(target, []byte("v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, idB, `"path":"shared.md"`)
	})

	t.Run("grant_denied_dangling_symlink_and_invalid_args", func(t *testing.T) {
		ws := t.TempDir()
		secretDir := filepath.Join(ws, "secret")
		if err := os.MkdirAll(secretDir, 0o755); err != nil {
			t.Fatal(err)
		}
		deniedNode, deniedAddr := startPrimitivesNode(t, script, ws, map[string]string{"read": "secret"})

		res := ioCall(t, deniedNode, deniedAddr, "open", []any{filepath.Join("secret", "a.md")})
		if res[0] != false || res[1] != "grant_denied" {
			t.Fatalf("denied watch = %v", res)
		}

		res = ioCall(t, deniedNode, deniedAddr, "open", []any{})
		if res[0] != false || res[1] != "invalid_argument" {
			t.Fatalf("empty watch = %v", res)
		}

		if runtime.GOOS != "windows" {
			dangling := filepath.Join(ws, "dangling.md")
			if err := os.Symlink(filepath.Join(secretDir, "missing.md"), dangling); err != nil {
				t.Fatal(err)
			}
			res = ioCall(t, deniedNode, deniedAddr, "open", []any{"dangling.md"})
			if res[0] != false || res[1] != "grant_denied" {
				t.Fatalf("dangling symlink watch = %v", res)
			}
		}
	})

	t.Run("owner_exit_releases_watcher", func(t *testing.T) {
		ws := t.TempDir()
		target := filepath.Join(ws, "owned.md")
		if err := os.WriteFile(target, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		n, a := startPrimitivesNode(t, script, ws, nil)
		res := ioCall(t, n, a, "open", []any{"owned.md"})
		if res[0] != true {
			t.Fatalf("open = %v", res)
		}
		if _, err := nodeCall(t, n, ".plugins", "stop", "agent-1/harness:prim"); err != nil {
			t.Fatalf("stop owner: %v", err)
		}
		// Writing after owner exit must not panic, send late messages, or block Close().
		if err := os.WriteFile(target, []byte("v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	})

	t.Run("parent_symlink_retarget", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlink test requires Unix")
		}
		realA := filepath.Join(workspace, "real-a")
		realB := filepath.Join(workspace, "real-b")
		for _, d := range []string{realA, realB} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(d, "config.md"), []byte(d), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		alias := filepath.Join(workspace, "alias")
		if err := os.Symlink(realA, alias); err != nil {
			t.Fatal(err)
		}
		id := openWatch([]any{"alias/config.md"})
		defer ioCall(t, node, addr, "close", id)

		// Initial target write is observed.
		if err := os.WriteFile(filepath.Join(realA, "config.md"), []byte("a-v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"alias/config.md"`)
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)

		// Atomically retarget alias -> real-b.
		nextLink := filepath.Join(workspace, "alias-next")
		if err := os.Symlink(realB, nextLink); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(nextLink, alias); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"alias/config.md"`)
		time.Sleep(50 * time.Millisecond)
		_ = drain(id)

		// Writing new destination real-b/config.md is observed; old real-a is ignored.
		if err := os.WriteFile(filepath.Join(realA, "config.md"), []byte("a-stale"), 0o600); err != nil {
			t.Fatal(err)
		}
		assertNoEvent(t, id, 150*time.Millisecond)

		if err := os.WriteFile(filepath.Join(realB, "config.md"), []byte("b-v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, id, `"path":"alias/config.md"`)
	})

	t.Run("parent_and_leaf_become_denied_symlink_and_recover", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlink test requires Unix")
		}
		ws := t.TempDir()
		secretDir := filepath.Join(ws, "secret")
		if err := os.MkdirAll(secretDir, 0o755); err != nil {
			t.Fatal(err)
		}
		secretFile := filepath.Join(secretDir, "config.md")
		if err := os.WriteFile(secretFile, []byte("secret-v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		dn, da := startPrimitivesNode(t, script, ws, map[string]string{"read": "secret"})
		openD := func(paths []any) int64 {
			t.Helper()
			r := ioCall(t, dn, da, "open", paths)
			if r[0] != true {
				t.Fatalf("open(%v) = %v", paths, r)
			}
			return r[1].(int64)
		}
		drainD := func(id int64) string {
			return ioCall(t, dn, da, "drain", id)[0].(string)
		}
		waitD := func(id int64, want string) string {
			t.Helper()
			deadline := time.Now().Add(4 * time.Second)
			var seen strings.Builder
			for time.Now().Before(deadline) {
				if chunk := drainD(id); chunk != "[]" {
					seen.WriteString(chunk)
					if strings.Contains(seen.String(), want) {
						return seen.String()
					}
				}
				time.Sleep(25 * time.Millisecond)
			}
			t.Fatalf("timed out waiting for %q; saw %s", want, seen.String())
			return ""
		}

		// Case A: missing parent becomes symlink to denied secret dir.
		id := openD([]any{"later/config.md"})
		defer ioCall(t, dn, da, "close", id)

		laterLink := filepath.Join(ws, "later")
		if err := os.Symlink(secretDir, laterLink); err != nil {
			t.Fatal(err)
		}
		got := waitD(id, `"kind":"error"`)
		if strings.Contains(got, `"kind":"change"`) {
			t.Fatalf("denied parent symlink must not emit change: %s", got)
		}
		time.Sleep(50 * time.Millisecond)
		_ = drainD(id)

		// Direct write to denied secret dir must produce zero events.
		if err := os.WriteFile(secretFile, []byte("secret-v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
		if extra := drainD(id); extra != "[]" {
			t.Fatalf("denied target write leaked events: %s", extra)
		}

		// Removing bad symlink and creating real directory recovers watching.
		if err := os.Remove(laterLink); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(laterLink, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(laterLink, "config.md"), []byte("ok-v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		waitD(id, `"kind":"change"`)

		// Case B: missing leaf becomes symlink to denied secret file.
		leafID := openD([]any{"leaf.md"})
		defer ioCall(t, dn, da, "close", leafID)

		leafLink := filepath.Join(ws, "leaf.md")
		if err := os.Symlink(secretFile, leafLink); err != nil {
			t.Fatal(err)
		}
		gotLeaf := waitD(leafID, `"kind":"error"`)
		if strings.Contains(gotLeaf, `"kind":"change"`) {
			t.Fatalf("denied leaf symlink must not emit change: %s", gotLeaf)
		}
		time.Sleep(50 * time.Millisecond)
		_ = drainD(leafID)
		if err := os.WriteFile(secretFile, []byte("secret-v3"), 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
		if extra := drainD(leafID); extra != "[]" {
			t.Fatalf("denied leaf target write leaked events: %s", extra)
		}
	})
}
