package bcn

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/coder/websocket"
	"github.com/yuchanns/moelua"
)

// The test binary stands in for a harness CLI: BCN_IO_HELPER picks what it does.
func TestMain(m *testing.M) {
	switch os.Getenv("BCN_IO_HELPER") {
	case "":
		os.Exit(m.Run())
	case "echo":
		fmt.Fprintln(os.Stderr, "ready")
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			fmt.Println("echo:" + scanner.Text())
		}
		os.Exit(3)
	case "tree":
		// a child that outlives nothing: it beats until its tree is ended
		child := exec.Command(os.Args[0])
		child.Env = append(os.Environ(), "BCN_IO_HELPER=beat")
		if err := child.Start(); err != nil {
			os.Exit(1)
		}
		fmt.Println("started")
		select {}
	case "beat":
		for {
			os.WriteFile(os.Getenv("BCN_IO_BEAT"), []byte(time.Now().String()), 0o600)
			time.Sleep(20 * time.Millisecond)
		}
	case "orphan":
		child := exec.Command(os.Args[0])
		child.Env = append(os.Environ(), "BCN_IO_HELPER=beat")
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		if err := child.Start(); err != nil {
			os.Exit(1)
		}
		fmt.Println("parent-done")
		os.Exit(7)
	case "flood":
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = io.WriteString(os.Stdout, strings.Repeat("O", 256*1024)) })
		wg.Go(func() { _, _ = io.WriteString(os.Stderr, strings.Repeat("E", 256*1024)) })
		wg.Wait()
		os.Exit(0)
	case "raw_eof":
		data, _ := io.ReadAll(os.Stdin)
		_, _ = os.Stdout.Write(append([]byte("line1\r\n\x00"), data...))
		_, _ = os.Stderr.Write([]byte("err\x00end"))
		os.Exit(7)
	}
}

const ioPlugin = `
local bcn = require "bcn"

bcn.start({
	ping = function()
		return "pong"
	end,
	echo = function()
		local process = require "bcn.process"
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "echo" } }
		local err = p:read_error_line()
		p:write("a\nb\n")
		p:close_stdin()
		local lines = {}
		while true do
			local line = p:read_line()
			if not line then
				break
			end
			lines[#lines + 1] = line
		end
		return err, table.concat(lines), p:wait()
	end,
	spawn = function()
		local process = require "bcn.process"
		local ok, err = pcall(process.spawn, { command = "bcnhelper" })
		return ok, tostring(err), type(err) == "table" and err.code or nil
	end,
	codes = function(url, missing_url, closed_url)
		local process = require "bcn.process"
		local fs = require "bcn.fs"
		local http = require "bcn.http"
		local attachments = require "bcn.attachments"
		local out = {}
		local function code(fn, ...)
			local ok, err = pcall(fn, ...)
			if ok then
				out[#out + 1] = "ok"
			elseif type(err) == "table" then
				local extra = err.status ~= nil and ("|status=" .. tostring(err.status)) or ""
				out[#out + 1] = err.code .. extra .. "|" .. tostring(err)
			else
				out[#out + 1] = "string|" .. tostring(err)
			end
		end
		code(process.spawn, { command = "bcn-no-such-executable" })
		code(process.spawn, { command = "bin/bcnhelper" })
		code(fs.read, "missing.txt")
		code(fs.read, "secret.txt")
		code(http.request, { url = url, timeout_ms = 100 })
		code(http.request, { url = closed_url, timeout_ms = 10000 })
		code(attachments.download, { url = missing_url, attachment_id = bcn.uuid.v7(), name = "a.txt" })
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "echo" } }
		p:close_stdin()
		code(p.write, p, "late\n")
		p:wait()
		return table.concat(out, "\n"), bcn.log.enabled("debug"), bcn.log.enabled("info"), bcn.log.enabled("error"), bcn.log.enabled("nope")
	end,
	trimmed = function()
		local process = require "bcn.process"
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "echo" }, trim_newline = true }
		local err = p:read_error_line()
		p:write("a\nb\n\n")
		p:close_stdin()
		local lines = {}
		while true do
			local line = p:read_line()
			if not line then
				break
			end
			lines[#lines + 1] = "[" .. line .. "]"
		end
		return err, table.concat(lines), p:wait()
	end,
	tree = function(beat)
		local process = require "bcn.process"
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "tree", BCN_IO_BEAT = beat } }
		local started = p:read_line()
		local fs = require "bcn.fs"
		while not pcall(fs.stat, beat) do
			bcn.sleep(10)
		end
		if beat:find "kill" then
			p:kill()
			return started, p:wait()
		end
		return started
	end,
	get = function(url)
		local http = require "bcn.http"
		local ok, res = pcall(http.request, { url = url, headers = { ["X-Probe"] = "1" }, timeout_ms = 2000 })
		if not ok then
			return false, tostring(res)
		end
		return res.status, res.body, res.headers["x-answer"]
	end,
	slow = function(url)
		local http = require "bcn.http"
		local ok, err = pcall(http.request, { url = url, timeout_ms = 100 })
		return ok, tostring(err), type(err) == "table" and err.code or nil
	end,
	socket = function(url)
		local websocket = require "bcn.websocket"
		local ws = websocket.connect(url)
		ws:send("ping")
		local reply = ws:receive()
		ws:close()
		local after, reason = ws:receive()
		return reply, after, reason
	end,
	thumbnail = function(path, max_side)
		local attachments = require "bcn.attachments"
		local facts = attachments.inspect { path = path, max_bytes = 1 << 20 }
		local ok, res = pcall(attachments.thumbnail, { stamp = facts.stamp, max_side = max_side })
		attachments.release(facts.stamp)
		if not ok then
			return false, type(res) == "table" and res.code or tostring(res)
		end
		return res.data, res.width, res.height, res.source_width, res.source_height
	end,
	writer = function(kept, dropped)
		local attachments = require "bcn.attachments"
		local w = attachments.create { attachment_id = kept, name = "note.txt" }
		w:write("first ")
		w:write("second")
		local saved = w:commit()
		local ok, err = pcall(w.write, w, "late")
		do
			local d <close> = attachments.create { attachment_id = dropped, media_type = "image/png" }
			d:write("discarded")
		end
		return saved.relative_path, saved.size_bytes, saved.name, saved.media_type, ok, type(err) == "table" and err.code or tostring(err)
	end,
	tcp = function(address)
		local tcp = require "bcn.tcp"
		local conn <close> = tcp.connect(address, { timeout_ms = 2000 })
		conn:write("he")
		conn:write("llo\n")
		local head = conn:read_exact(3)
		local tail = conn:read_exact(6)
		local rest, reason = conn:read()
		local after, after_reason = conn:read()
		return head, tail, rest, reason, after, after_reason
	end,
	tcp_denied = function(address)
		local tcp = require "bcn.tcp"
		local ok, err = pcall(tcp.connect, address)
		return ok, type(err) == "table" and err.code or tostring(err)
	end,
	tcp_hold = function(address)
		local tcp = require "bcn.tcp"
		tcp.connect(address)
		bcn.fork(function() bcn.exit() end)
	end,
	hold = function(url, beat)
		local websocket = require "bcn.websocket"
		websocket.connect(url)
		local process = require "bcn.process"
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "tree", BCN_IO_BEAT = beat } }
		p:read_line()
		local fs = require "bcn.fs"
		while not pcall(fs.stat, beat) do
			bcn.sleep(10)
		end
		bcn.fork(function() bcn.exit() end)
	end,
	files = function()
		local fs = require "bcn.fs"
		local ok, err = pcall(fs.read, "secret.txt")
		return fs.read("notes/hello.txt"), table.concat(fs.list("notes"), ","), fs.stat("notes/hello.txt").size, ok, tostring(err)
	end,
	transfer = function(url)
		local attachments = require "bcn.attachments"
		local file = attachments.download {
			url = url .. "/file", attachment_id = "0193a4f2-6b1c-7d3e-8f4a-5b6c7d8e9f01", name = "../photo", media_type = "image/jpeg",
		}
		local facts = attachments.inspect { path = file.relative_path, max_bytes = 100 }
		local sent = attachments.upload {
			path = file.relative_path, url = url .. "/upload", field = "file", fields = { chat = "7" },
			content_type = "image/jpeg", stamp = facts.stamp,
		}
		local small = attachments.inspect { path = file.relative_path, max_bytes = 4 }
		local outside = attachments.inspect { path = "../elsewhere", max_bytes = 4 }
		return file.relative_path, file.size_bytes, sent.status, sent.body,
			facts.regular, facts.symlink, facts.size_bytes, small.too_large == true, outside.inside
	end,
	orphan = function(beat)
		local process = require "bcn.process"
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "orphan", BCN_IO_BEAT = beat } }
		local lines = {}
		while true do
			local line = p:read_line()
			if not line then
				break
			end
			lines[#lines + 1] = line
		end
		return table.concat(lines), p:wait()
	end,
	pending_ws = function(url)
		local websocket = require "bcn.websocket"
		bcn.fork(function()
			pcall(websocket.connect, url)
		end)
	end,
	exit_now = function()
		bcn.fork(function() bcn.exit() end)
	end,
	wait_then_read = function()
		local process = require "bcn.process"
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "echo" } }
		p:write("a\nb\n")
		p:close_stdin()
		local code = p:wait()
		local lines = {}
		while true do
			local line = p:read_line()
			if not line then
				break
			end
			lines[#lines + 1] = line
		end
		local err_lines = {}
		while true do
			local line = p:read_error_line()
			if not line then
				break
			end
			err_lines[#err_lines + 1] = line
		end
		return code, table.concat(lines), table.concat(err_lines), p:read_line(), p:read_error_line(), p:wait()
	end,
	bad_upload = function(path, url, method)
		local attachments = require "bcn.attachments"
		local ok, err = pcall(attachments.upload, { path = path, url = url, method = method, field = "file", fields = { chat = "7" } })
		return ok, tostring(err)
	end,
	inspect_path = function(path, max_bytes)
		local attachments = require "bcn.attachments"
		local facts = attachments.inspect { path = path, max_bytes = max_bytes or 100 }
		return facts.inside, facts.symlink, facts.regular, facts.too_large == true, facts.stamp ~= nil
	end,
	stamp_retry_and_release = function(path, url)
		local attachments = require "bcn.attachments"
		local facts = attachments.inspect { path = path, max_bytes = 100 }
		local r1 = attachments.upload { path = path, url = url, field = "file", stamp = facts.stamp }
		local r2 = attachments.upload { path = path, url = url, field = "file", stamp = facts.stamp }
		attachments.release(facts.stamp)
		local ok3, err3 = pcall(attachments.upload, { path = path, url = url, field = "file", stamp = facts.stamp })
		return r1.status, r2.status, ok3, tostring(err3)
	end,
	ws_close_drops_late = function(url)
		local websocket = require "bcn.websocket"
		local ws = websocket.connect(url)
		local first = ws:receive()
		local waiter_done = false
		local waiter_val = "unset"
		bcn.fork(function()
			waiter_val = ws:receive()
			waiter_done = true
		end)
		bcn.sleep(30)
		ws:close()
		bcn.sleep(80)
		local after_close = ws:receive()
		return first, waiter_done, waiter_val == nil, after_close == nil
	end,
	io_late_event_during_concurrent_open = function(url_a, url_b)
		local websocket = require "bcn.websocket"
		local ws_a = websocket.connect(url_a)
		local first = ws_a:receive()
		-- Close ws_a before starting ws_b; while ws_b is blocked in connect's handshake,
		-- server A attempts to write a late frame, then server B accepts and sends "from-b".
		ws_a:close()
		local ws_b = websocket.connect(url_b)
		local after_close = ws_a:receive()
		local from_b = ws_b:receive()
		ws_b:close()
		return first, after_close == nil, from_b
	end,
	abandoned_process_close = function(beat_scoped, beat_close)
		local process = require "bcn.process"
		local p_close = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "tree", BCN_IO_BEAT = beat_close } }
		local line1 = p_close:read_line()
		p_close:close()
		p_close:close()
		local line2
		do
			local p <close> = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "tree", BCN_IO_BEAT = beat_scoped } }
			line2 = p:read_line()
		end
		return line1, line2
	end,
	run_proc = function(opts)
		local process = require "bcn.process"
		local ok, res = pcall(process.run, opts)
		if not ok then
			return false, type(res) == "table" and res.code or nil, tostring(res)
		end
		return true, res.code, res.stdout, res.stderr, res.truncated
	end,
	write_lines = function()
		local process = require "bcn.process"
		local p = process.spawn { command = "bcnhelper", env = { BCN_IO_HELPER = "echo" }, trim_newline = true }
		p:read_error_line()
		local longA, shortB = string.rep("A", 5000), string.rep("B", 100)
		local done, parent = 0, coroutine.running()
		local function fin() done = done + 1; if done == 2 then bcn.wakeup(parent) end end
		bcn.fork(function() for _ = 1, 5 do p:write_line(longA); p:write_line("") end; fin() end)
		bcn.fork(function() for _ = 1, 5 do p:write_line(shortB); p:write("RAW\n") end; fin() end)
		while done < 2 do bcn.wait(parent) end
		p:close_stdin()
		local a, b, e, r, bad = 0, 0, 0, 0, 0
		while true do
			local line = p:read_line()
			if not line then break end
			if line == "echo:" .. longA then a = a + 1
			elseif line == "echo:" .. shortB then b = b + 1
			elseif line == "echo:" then e = e + 1
			elseif line == "echo:RAW" then r = r + 1
			else bad = bad + 1 end
		end
		return p:wait(), a, b, e, r, bad
	end,
	watch_open = function(paths)
		local fs = require "bcn.fs"
		local ok, w = pcall(fs.watch, paths)
		if not ok then
			return false, type(w) == "table" and w.code or nil, tostring(w)
		end
		_G._watchers = _G._watchers or {}
		_G._wevents = _G._wevents or {}
		local id = #_G._watchers + 1
		_G._watchers[id], _G._wevents[id] = w, {}
		bcn.fork(function()
			while true do
				local path, kind = w:next()
				if path == nil then
					_G._wevents[id][#_G._wevents[id] + 1] = "closed"
					break
				end
				_G._wevents[id][#_G._wevents[id] + 1] = path .. ":" .. tostring(kind)
			end
		end)
		return true, id
	end,
	watch_drain = function(id)
		local ev = _G._wevents[id] or {}
		_G._wevents[id] = {}
		return table.concat(ev, "|")
	end,
	watch_close = function(id)
		local w = _G._watchers and _G._watchers[id]
		if w then w:close(); w:close() end
		return true
	end,
})
`

type ioGrant struct{ deny map[string]string }

func (g ioGrant) refuse(kind, target string) error {
	if g.deny[kind] != "" && strings.Contains(target, g.deny[kind]) {
		return errors.New("refused " + kind + " " + target)
	}
	return nil
}
func (g ioGrant) Module(name string) error  { return g.refuse("module", name) }
func (g ioGrant) Dial(e Endpoint) error     { return g.refuse("dial", e.Host+" "+e.Addr.String()) }
func (g ioGrant) Exec(c Command) error      { return g.refuse("exec", c.Name) }
func (g ioGrant) Read(path string) error    { return g.refuse("read", path) }
func (g ioGrant) Call(string, string) error { return nil }
func (g ioGrant) Env(field string) error    { return g.refuse("env", field) }

type ioPackage struct {
	*LuaPlugin
	grant ioGrant
}

func (p ioPackage) Grant(Instance) (Grant, error) { return p.grant, nil }

func ioNode(t *testing.T, deny map[string]string) (*Node, string, string) {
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
	workspace := t.TempDir()
	p := ioPackage{&LuaPlugin{
		Manifest: Manifest{Name: "io", Version: "1.0.0", Kind: KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(ioPlugin)}},
		Revision: "1",
	}, ioGrant{deny}}
	node := pluginNode(t, p)
	res, err := nodeCall(t, node, ".plugins", "start", "agent-1/harness:0", "io", "agent-1", workspace)
	if err != nil || res[0] != "ok" {
		t.Fatalf("start = %v %v", res, err)
	}
	address := res[1].(string)
	waitFor(t, func() bool { _, err := nodeCall(t, node, address, "ping"); return err == nil })
	return node, address, workspace
}

func ioCall(t *testing.T, node *Node, address string, args ...any) []any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	res, err := node.sn.Call(ctx, address, args...)
	if err != nil {
		t.Fatalf("%v: %v", args, err)
	}
	return res
}

func beating(path string) bool {
	before, _ := os.ReadFile(path)
	time.Sleep(150 * time.Millisecond)
	after, _ := os.ReadFile(path)
	return len(after) > 0 && string(before) != string(after)
}

func TestProcessLinesAndExit(t *testing.T) {
	node, address, _ := ioNode(t, nil)
	res := ioCall(t, node, address, "echo")
	if res[0] != "ready\n" || res[1] != "echo:a\necho:b\n" || res[2] != int64(3) {
		t.Fatalf("echo = %q", res)
	}
}

func TestProcessKillEndsTree(t *testing.T) {
	node, address, workspace := ioNode(t, nil)
	beat := filepath.Join(workspace, "kill-beat")
	res := ioCall(t, node, address, "tree", beat)
	if res[0] != "started\n" {
		t.Fatalf("tree = %q", res)
	}
	time.Sleep(100 * time.Millisecond)
	if beating(beat) {
		t.Fatal("the child outlived the kill")
	}
}

func TestGrantRefusesExec(t *testing.T) {
	node, address, _ := ioNode(t, map[string]string{"exec": "bcnhelper"})
	if res := ioCall(t, node, address, "spawn"); res[0] != false || !strings.Contains(res[1].(string), "refused exec bcnhelper") || res[2] != "grant_denied" {
		t.Fatalf("spawn = %v", res)
	}
}

// .io failures reach Lua as bcn.error tables whose code is classified from the Go
// error chain, never from the message.
func TestIOErrorsCarryCodes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/missing" {
			http.Error(w, "nope", http.StatusNotFound)
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()
	closed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	node, address, workspace := ioNode(t, map[string]string{"read": "secret"})
	os.WriteFile(filepath.Join(workspace, "secret.txt"), []byte("no"), 0o600)
	res := ioCall(t, node, address, "codes", server.URL, server.URL+"/missing", closedURL)
	lines := strings.Split(res[0].(string), "\n")
	want := []string{
		"not_found|",
		"invalid_argument|io: command must be a bare executable name",
		"not_found|",
		"grant_denied|refused read",
		"timeout|io: timed out after 100ms",
		"transport|",
		"http_status|status=404|io: download answered 404",
		"closed|",
	}
	if len(lines) != len(want) {
		t.Fatalf("codes = %q", lines)
	}
	for i, w := range want {
		if !strings.HasPrefix(lines[i], w) {
			t.Fatalf("codes[%d] = %q, want prefix %q (all %q)", i, lines[i], w, lines)
		}
	}
	// the default logger records info and above, so debug is skipped in Lua
	if res[1] != false || res[2] != true || res[3] != true || res[4] != false {
		t.Fatalf("log enabled = %v", res[1:])
	}
}

func TestProcessTrimNewline(t *testing.T) {
	node, address, _ := ioNode(t, nil)
	res := ioCall(t, node, address, "trimmed")
	if res[0] != "ready" || res[1] != "[echo:a][echo:b][echo:]" || res[2] != int64(3) {
		t.Fatalf("trimmed = %q", res)
	}
}

func TestHTTPRequestAndGrant(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			<-r.Context().Done()
			return
		}
		w.Header().Set("X-Answer", r.Header.Get("X-Probe"))
		io.WriteString(w, "hello")
	}))
	defer server.Close()
	node, address, _ := ioNode(t, nil)
	if res := ioCall(t, node, address, "get", server.URL); res[0] != int64(200) || res[1] != "hello" || res[2] != "1" {
		t.Fatalf("get = %v", res)
	}
	if res := ioCall(t, node, address, "slow", server.URL+"/slow"); res[0] != false || !strings.Contains(res[1].(string), "timed out") || res[2] != "timeout" {
		t.Fatalf("slow = %v", res)
	}

	refused, refusedAt, _ := ioNode(t, map[string]string{"dial": "127.0.0.1"})
	if res := ioCall(t, refused, refusedAt, "get", server.URL); res[0] != false || !strings.Contains(res[1].(string), "refused dial") {
		t.Fatalf("refused get = %v", res)
	}
}

func echoSocket(closed chan<- struct{}) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			kind, data, err := conn.Read(r.Context())
			if err != nil {
				if closed != nil {
					close(closed)
				}
				return
			}
			conn.Write(r.Context(), kind, append([]byte("re:"), data...))
		}
	}))
}

func TestWebSocketMessages(t *testing.T) {
	server := echoSocket(nil)
	defer server.Close()
	node, address, _ := ioNode(t, nil)
	res := ioCall(t, node, address, "socket", "ws"+strings.TrimPrefix(server.URL, "http"))
	if res[0] != "re:ping" || res[1] != nil || res[2] == nil {
		t.Fatalf("socket = %v", res)
	}
}

// echoTCP answers each connection with "re:" and what it read up to a newline,
// then closes; done receives what was read before the peer closed.
func echoTCP(t *testing.T) (string, <-chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	done := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		line, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			done <- line
			return
		}
		io.WriteString(conn, "re:"+line)
		done <- line
	}()
	return ln.Addr().String(), done
}

func TestAttachmentThumbnail(t *testing.T) {
	node, plugin, workspace := ioNode(t, nil)
	img := image.NewNRGBA(image.Rect(0, 0, 400, 200))
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(workspace, "wide.png"), buf.Bytes(), 0o600)
	os.WriteFile(filepath.Join(workspace, "text.png"), []byte("not an image"), 0o600)
	res := ioCall(t, node, plugin, "thumbnail", "wide.png", 100)
	if res[1] != int64(100) || res[2] != int64(50) || res[3] != int64(400) || res[4] != int64(200) {
		t.Fatalf("thumbnail = %v", res[1:])
	}
	cfg, err := jpeg.DecodeConfig(strings.NewReader(res[0].(string)))
	if err != nil || cfg.Width != 100 || cfg.Height != 50 {
		t.Fatalf("thumbnail JPEG = %+v %v", cfg, err)
	}
	if res := ioCall(t, node, plugin, "thumbnail", "wide.png", 1000); res[1] != int64(400) || res[2] != int64(200) {
		t.Fatalf("an image within max_side was resized to %vx%v", res[1], res[2])
	}
	if res := ioCall(t, node, plugin, "thumbnail", "text.png", 100); res[0] != false || res[1] != "invalid_argument" {
		t.Fatalf("thumbnail of a non-image = %v", res)
	}
}

func TestAttachmentWriter(t *testing.T) {
	node, plugin, workspace := ioNode(t, nil)
	kept, dropped := "0190a7a4-0000-7000-8000-000000000001", "0190a7a4-0000-7000-8000-000000000002"
	res := ioCall(t, node, plugin, "writer", kept, dropped)
	if res[0] != "attachments/"+kept+".txt" || res[1] != int64(12) || res[2] != "note.txt" || res[3] != "text/plain; charset=utf-8" || res[4] != false || res[5] != "not_found" {
		t.Fatalf("writer = %q", res)
	}
	data, err := os.ReadFile(filepath.Join(workspace, "attachments", kept+".txt"))
	if err != nil || string(data) != "first second" {
		t.Fatalf("saved = %q %v", data, err)
	}
	entries, _ := os.ReadDir(filepath.Join(workspace, "attachments"))
	if len(entries) != 1 {
		t.Fatalf("attachments/ holds %d entries, want only the committed one", len(entries))
	}
}

func TestTCPConnection(t *testing.T) {
	address, _ := echoTCP(t)
	node, plugin, _ := ioNode(t, nil)
	res := ioCall(t, node, plugin, "tcp", address)
	if res[0] != "re:" || res[1] != "hello\n" || res[2] != nil || res[3] != "eof" || res[4] != nil || res[5] != "eof" {
		t.Fatalf("tcp = %q", res)
	}
}

func TestTCPRefusedByGrant(t *testing.T) {
	address, _ := echoTCP(t)
	node, plugin, _ := ioNode(t, map[string]string{"dial": "127.0.0.1"})
	if res := ioCall(t, node, plugin, "tcp_denied", address); res[0] != false || res[1] != "grant_denied" {
		t.Fatalf("tcp_denied = %v", res)
	}
}

func TestTCPClosesWhenInstanceExits(t *testing.T) {
	address, done := echoTCP(t)
	node, plugin, _ := ioNode(t, nil)
	ioCall(t, node, plugin, "tcp_hold", address)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the connection stayed open after its instance exited")
	}
}

func TestHandlesCloseWhenInstanceExits(t *testing.T) {
	closed := make(chan struct{})
	server := echoSocket(closed)
	defer server.Close()
	node, address, workspace := ioNode(t, nil)
	beat := filepath.Join(workspace, "hold-beat")
	ioCall(t, node, address, "hold", "ws"+strings.TrimPrefix(server.URL, "http"), beat)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the socket stayed open after its instance exited")
	}
	time.Sleep(100 * time.Millisecond)
	if beating(beat) {
		t.Fatal("the process tree outlived its instance")
	}
}

func TestFilesReadInWorkspaceAndGrant(t *testing.T) {
	node, address, workspace := ioNode(t, map[string]string{"read": "secret"})
	os.MkdirAll(filepath.Join(workspace, "notes"), 0o700)
	os.WriteFile(filepath.Join(workspace, "notes", "hello.txt"), []byte("hi"), 0o600)
	os.WriteFile(filepath.Join(workspace, "secret.txt"), []byte("no"), 0o600)
	res := ioCall(t, node, address, "files")
	if res[0] != "hi" || res[1] != "hello.txt" || res[2] != int64(2) || res[3] != false || !strings.Contains(res[4].(string), "refused read") {
		t.Fatalf("files = %v", res)
	}
}

func TestAttachmentsDownloadAndUpload(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/file":
			w.Header().Set("Content-Type", "image/jpeg")
			io.WriteString(w, "jpeg-bytes")
		case "/upload":
			file, header, err := r.FormFile("file")
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			data, _ := io.ReadAll(file)
			fmt.Fprintf(w, "%s %s %s %s", r.FormValue("chat"), header.Filename, header.Header.Get("Content-Type"), data)
		}
	}))
	defer server.Close()
	node, address, workspace := ioNode(t, nil)
	res := ioCall(t, node, address, "transfer", server.URL)
	if res[0] != "attachments/0193a4f2-6b1c-7d3e-8f4a-5b6c7d8e9f01.jpg" || res[1] != int64(10) {
		t.Fatalf("download = %v", res)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "attachments", "0193a4f2-6b1c-7d3e-8f4a-5b6c7d8e9f01.jpg")); err != nil || string(data) != "jpeg-bytes" {
		t.Fatalf("saved %q %v", data, err)
	}
	if res[2] != int64(200) || res[3] != "7 0193a4f2-6b1c-7d3e-8f4a-5b6c7d8e9f01.jpg image/jpeg jpeg-bytes" {
		t.Fatalf("upload = %v", res)
	}
	if res[4] != true || res[5] != false || res[6] != int64(10) || res[7] != true || res[8] != false {
		t.Fatalf("inspect = %v", res[4:])
	}
}

// An option configured as field_env reaches the instance as field, read by the node
// from the variable the user named, when the grant allows the field.
func TestPluginOptionsFromEnvironment(t *testing.T) {
	node, _, _ := ioNode(t, map[string]string{"env": "secret"})
	t.Setenv("BCN_TEST_TOKEN", "t0ken")
	options := func(values map[string]any) ([]any, error) {
		return nodeCall(t, node, ".plugins", "options", "agent-1/harness:0", values)
	}
	res, err := options(map[string]any{"token_env": "BCN_TEST_TOKEN", "name": "bot"})
	if err != nil || res[0] != "ok" {
		t.Fatalf("options = %v %v", res, err)
	}
	if got := fmt.Sprint(res[1]); got != "map[name:bot token:t0ken]" {
		t.Fatalf("options = %s", got)
	}
	for _, c := range []struct {
		values map[string]any
		want   string
	}{
		{map[string]any{"secret_env": "BCN_TEST_TOKEN"}, "refused env secret"},
		{map[string]any{"token_env": "BCN_TEST_UNSET"}, "BCN_TEST_UNSET for token is not set"},
		{map[string]any{"token": "x", "token_env": "BCN_TEST_TOKEN"}, "configure token or token_env, not both"},
	} {
		res, err := options(c.values)
		if err != nil || res[0] != "error" || !strings.Contains(fmt.Sprint(res[1]), c.want) {
			t.Fatalf("options(%v) = %v %v, want %q", c.values, res, err, c.want)
		}
	}
}

func TestLuaPluginUsesIODuringStartInit(t *testing.T) {
	const initReader = `
local bcn = require "bcn"
local fs = require "bcn.fs"

local loaded
bcn.start({
	loaded = function()
		return loaded
	end,
}, function()
	loaded = fs.read("boot.txt")
end)
`
	workspace := t.TempDir()
	if err := os.WriteFile(filepath.Join(workspace, "boot.txt"), []byte("from-init"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := &LuaPlugin{
		Manifest: Manifest{Name: "initio", Version: "1.0.0", Kind: KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(initReader)}},
		Revision: "1",
	}
	node := pluginNode(t, p)
	res, err := nodeCall(t, node, ".plugins", "start", "agent-1/harness:init", "initio", "agent-1", workspace)
	if err != nil || res[0] != "ok" {
		t.Fatalf("start = %v %v", res, err)
	}
	address := res[1].(string)
	if res := ioCall(t, node, address, "loaded"); res[0] != "from-init" {
		t.Fatalf("loaded = %v", res)
	}
}

func TestProcessExitsPromptlyWhenDescendantHoldsPipes(t *testing.T) {
	node, address, workspace := ioNode(t, nil)
	beat := filepath.Join(workspace, "orphan-beat")
	res := ioCall(t, node, address, "orphan", beat)
	if res[0] != "parent-done\n" || res[1] != int64(7) {
		t.Fatalf("orphan = %q", res)
	}
	time.Sleep(100 * time.Millisecond)
	if beating(beat) {
		t.Fatal("descendant outlived direct child exit")
	}
}

func TestPendingWebSocketHandshakeCancelsOnInstanceExit(t *testing.T) {
	reached := make(chan struct{})
	canceled := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(reached)
		<-r.Context().Done()
		close(canceled)
	}))
	defer server.Close()

	node, address, _ := ioNode(t, nil)
	ioCall(t, node, address, "pending_ws", "ws"+strings.TrimPrefix(server.URL, "http"))
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("websocket dial did not reach server")
	}
	ioCall(t, node, address, "exit_now")
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("pending websocket handshake was not canceled when owner exited")
	}
}

func TestProcessWaitPreservesUnreadOutput(t *testing.T) {
	node, address, _ := ioNode(t, nil)
	res := ioCall(t, node, address, "wait_then_read")
	if res[0] != int64(3) || res[1] != "echo:a\necho:b\n" || res[2] != "ready\n" ||
		res[3] != nil || res[4] != nil || res[5] != int64(3) {
		t.Fatalf("wait_then_read = %q", res)
	}
}

func TestHTTPClientReusesConnectionsAndClosesIdleOnExit(t *testing.T) {
	var (
		mu       sync.Mutex
		opened   int
		active   int
		allClose = make(chan struct{})
		signaled bool
	)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		mu.Lock()
		defer mu.Unlock()
		switch state {
		case http.StateNew:
			opened++
			active++
		case http.StateClosed:
			active--
			if opened > 0 && active == 0 && !signaled {
				signaled = true
				close(allClose)
			}
		}
	}
	server.Start()
	defer server.Close()

	node, address, _ := ioNode(t, nil)
	for range 2 {
		if res := ioCall(t, node, address, "get", server.URL); res[0] != int64(200) || res[1] != "ok" {
			t.Fatalf("get = %v", res)
		}
	}
	mu.Lock()
	gotOpened := opened
	mu.Unlock()
	if gotOpened != 1 {
		t.Fatalf("expected keep-alive reuse (1 connection), got %d", gotOpened)
	}

	ioCall(t, node, address, "exit_now")
	select {
	case <-allClose:
	case <-time.After(5 * time.Second):
		t.Fatal("idle HTTP connection stayed open after plugin instance exited")
	}
}

func TestMultipartUploadRequestErrorDoesNotLeakGoroutines(t *testing.T) {
	node, address, workspace := ioNode(t, nil)
	sample := filepath.Join(workspace, "sample.txt")
	if err := os.WriteFile(sample, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Warm up any one-time goroutines.
	if res := ioCall(t, node, address, "bad_upload", sample, "://bad-url", "POST"); res[0] != false {
		t.Fatalf("expected error on bad URL, got %v", res)
	}
	before := runtime.NumGoroutine()
	for range 20 {
		if res := ioCall(t, node, address, "bad_upload", sample, "://bad-url", "POST"); res[0] != false {
			t.Fatalf("expected error on bad URL, got %v", res)
		}
		if res := ioCall(t, node, address, "bad_upload", sample, "http://127.0.0.1:1/upload", "BAD METHOD"); res[0] != false {
			t.Fatalf("expected error on bad method, got %v", res)
		}
	}
	waitFor(t, func() bool {
		return runtime.NumGoroutine() <= before+5
	})
}

func TestInspectStampRetryAndRelease(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		_, _ = io.Copy(io.Discard, file)
		io.WriteString(w, "ok")
	}))
	defer server.Close()

	node, address, workspace := ioNode(t, nil)
	sample := filepath.Join(workspace, "retry.txt")
	if err := os.WriteFile(sample, []byte("retry-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	res := ioCall(t, node, address, "stamp_retry_and_release", "retry.txt", server.URL)
	if res[0] != int64(200) || res[1] != int64(200) || res[2] != false || !strings.Contains(res[3].(string), "changed after it was inspected") {
		t.Fatalf("stamp_retry_and_release = %v", res)
	}
	// Rejected inspections must not return a stamp.
	outside := ioCall(t, node, address, "inspect_path", "../outside.txt", int64(100))
	if outside[0] != false || outside[4] != false {
		t.Fatalf("outside inspect = %v", outside)
	}
	tooLarge := ioCall(t, node, address, "inspect_path", "retry.txt", int64(4))
	if tooLarge[3] != true || tooLarge[4] != false {
		t.Fatalf("too_large inspect = %v", tooLarge)
	}
}

func TestWebSocketCloseDropsLateEventsAndProcessGC(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_ = conn.Write(r.Context(), websocket.MessageText, []byte("hello"))
		// Hold the socket open while the client blocks in ws:receive() and calls ws:close().
		time.Sleep(120 * time.Millisecond)
		_ = conn.Write(r.Context(), websocket.MessageText, []byte("late"))
	}))
	defer server.Close()

	node, address, workspace := ioNode(t, nil)
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	res := ioCall(t, node, address, "ws_close_drops_late", wsURL)
	if res[0] != "hello" || res[1] != true || res[2] != true || res[3] != true {
		t.Fatalf("ws_close_drops_late = %#v, want [hello true true true]", res)
	}

	beatScoped := filepath.Join(workspace, "scoped-beat")
	beatClose := filepath.Join(workspace, "close-beat")
	procRes := ioCall(t, node, address, "abandoned_process_close", beatScoped, beatClose)
	if procRes[0] != "started\n" || procRes[1] != "started\n" {
		t.Fatalf("abandoned_process_close = %#v", procRes)
	}
	waitFor(t, func() bool { return !beating(beatClose) && !beating(beatScoped) })
}

func TestClosedHandleDropsLateEventsDuringConcurrentOpen(t *testing.T) {
	bHandshakeStarted := make(chan struct{})
	lateFrameSent := make(chan struct{})

	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_ = conn.Write(r.Context(), websocket.MessageText, []byte("hello-a"))
		// Wait until client has forgotten A and started opening B, then emit a late frame on A.
		select {
		case <-bHandshakeStarted:
		case <-r.Context().Done():
			return
		}
		_ = conn.Write(r.Context(), websocket.MessageText, []byte("late-a"))
		close(lateFrameSent)
		// Keep connection A open until client closes it so close-EOF doesn't race with the late frame.
		_, _, _ = conn.Read(r.Context())
	}))
	defer serverA.Close()

	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(bHandshakeStarted)
		select {
		case <-lateFrameSent:
		case <-r.Context().Done():
			return
		}
		// Give .io time to deliver the late event for A to the actor mailbox while B's open is still in flight.
		time.Sleep(60 * time.Millisecond)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_ = conn.Write(r.Context(), websocket.MessageText, []byte("from-b"))
		_, _, _ = conn.Read(r.Context())
	}))
	defer serverB.Close()

	node, address, _ := ioNode(t, nil)
	urlA := "ws" + strings.TrimPrefix(serverA.URL, "http")
	urlB := "ws" + strings.TrimPrefix(serverB.URL, "http")
	res := ioCall(t, node, address, "io_late_event_during_concurrent_open", urlA, urlB)
	if res[0] != "hello-a" || res[1] != true || res[2] != "from-b" {
		t.Fatalf("io_late_event_during_concurrent_open = %#v, want [hello-a true from-b]", res)
	}
}

func TestIOLuaDropsLateEventForForgottenHandleDuringConcurrentOpen(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("lua", "lualib", "bcn", "io.lua"))
	if err != nil {
		t.Fatalf("read io.lua: %v", err)
	}
	s := moelua.New()
	defer s.Close()

	// Stub spacenet / bcn / bcn.io.core so we can drive the exact R4 interleaving:
	// 1. open id_a -> forget id_a (no concurrent open in flight)
	// 2. start concurrent io.open for id_b (yields mid-call)
	// 3. late io.event(id_a, "message", "late-a") arrives while id_b's open is in flight
	// 4. id_b's open completes -> id_a must NOT have a recreated handle or queued event,
	//    and id_b must receive its subsequent events normally.
	if _, err := s.DoString(`
		local next_id = 0
		local open_waiter = nil
		local stub_spacenet = {
			call = function(addr, proto, op, ...)
				assert(addr == ".io" and proto == "lua")
				next_id = next_id + 1
				local id = next_id
				if op == "slow_open" then
					open_waiter = id
					coroutine.yield("in_open")
				end
				return "ok", id
			end,
			send = function() end,
			register_protocol = function() end,
			unpack = function(...) return ... end,
			wait = function() coroutine.yield("wait") end,
			wakeup = function() end,
		}
		package.loaded["spacenet"] = stub_spacenet
		package.loaded["bcn"] = {
			error = function(code, msg) error(tostring(code) .. ":" .. tostring(msg), 0) end,
		}
		package.loaded["bcn.io.core"] = { protocol = 200 }
	`); err != nil {
		t.Fatalf("setup stubs: %v", err)
	}

	vals, err := s.DoString(string(src))
	if err != nil {
		t.Fatalf("load io.lua: %v", err)
	}
	if err := s.Globals().SetString("bcn_io", vals[0]); err != nil {
		t.Fatalf("set bcn_io: %v", err)
	}

	if _, err := s.DoString(`
		local id_a = bcn_io.open("fast_open")
		bcn_io.event(id_a, "message", "hello-a")
		assert(bcn_io.next(id_a, "message") == "hello-a")

		-- Forget id_a while no other io.open is active.
		bcn_io.forget(id_a)

		-- Start a concurrent io.open in a coroutine; it yields mid-open.
		local id_b
		local co = coroutine.create(function()
			id_b = bcn_io.open("slow_open")
		end)
		local ok, tag = coroutine.resume(co)
		assert(ok and tag == "in_open", "expected coroutine to yield inside io.open")

		-- Late event for already-forgotten id_a arrives while id_b's open is in flight.
		bcn_io.event(id_a, "message", "late-a")
		assert(not bcn_io.peek(id_a, "message"), "late event for forgotten handle must not be queued during concurrent open")

		-- Finish id_b's open and verify id_a stays gone while id_b receives normally.
		local ok2 = coroutine.resume(co)
		assert(ok2 and id_b ~= nil and id_b ~= id_a)
		assert(not bcn_io.peek(id_a, "message"), "forgotten handle must stay absent after concurrent open finishes")
		assert(bcn_io.next(id_a, "message") == nil, "next on forgotten handle must return nil")

		bcn_io.event(id_b, "message", "from-b")
		assert(bcn_io.peek(id_b, "message"), "new handle must queue events")
		assert(bcn_io.next(id_b, "message") == "from-b", "new handle must deliver events")
	`); err != nil {
		t.Fatalf("io.lua R4 interleaving failed: %v", err)
	}
}

func TestProcessRunAndWriteLine(t *testing.T) {
	node, addr, workspace := ioNode(t, nil)

	// Concurrent stdout+stderr flood without trailing newline
	res := ioCall(t, node, addr, "run_proc", map[string]any{"command": "bcnhelper", "env": map[string]any{"BCN_IO_HELPER": "flood"}, "timeout_ms": int64(5000)})
	if res[0] != true || res[1] != int64(0) || len(res[2].(string)) != 256*1024 || len(res[3].(string)) != 256*1024 || res[4] != false {
		t.Fatalf("flood = %v", res)
	}
	// Closed stdin + raw bytes/NUL + non-zero exit
	res = ioCall(t, node, addr, "run_proc", map[string]any{"command": "bcnhelper", "env": map[string]any{"BCN_IO_HELPER": "raw_eof"}, "timeout_ms": int64(5000)})
	if res[0] != true || res[1] != int64(7) || res[2] != "line1\r\n\x00" || res[3] != "err\x00end" {
		t.Fatalf("raw_eof = %q", res)
	}
	// Output cap drains without deadlock
	res = ioCall(t, node, addr, "run_proc", map[string]any{"command": "bcnhelper", "env": map[string]any{"BCN_IO_HELPER": "flood"}, "max_output_bytes": int64(64), "timeout_ms": int64(5000)})
	if res[0] != true || len(res[2].(string)) != 64 || len(res[3].(string)) != 64 || res[4] != true {
		t.Fatalf("capped = %v", res)
	}
	// Timeout kills child + descendant tree
	beat := filepath.Join(workspace, "run-timeout-beat")
	res = ioCall(t, node, addr, "run_proc", map[string]any{"command": "bcnhelper", "env": map[string]any{"BCN_IO_HELPER": "tree", "BCN_IO_BEAT": beat}, "timeout_ms": int64(250)})
	if res[0] != false || res[1] != "timeout" {
		t.Fatalf("timeout = %v", res)
	}
	time.Sleep(100 * time.Millisecond)
	if beating(beat) {
		t.Fatal("descendant outlived process.run timeout")
	}
	// Direct child exit reaps orphan holding pipes
	orphanBeat := filepath.Join(workspace, "run-orphan-beat")
	res = ioCall(t, node, addr, "run_proc", map[string]any{"command": "bcnhelper", "env": map[string]any{"BCN_IO_HELPER": "orphan", "BCN_IO_BEAT": orphanBeat}, "timeout_ms": int64(5000)})
	if res[0] != true || res[1] != int64(7) || res[2] != "parent-done\n" || beating(orphanBeat) {
		t.Fatalf("orphan = %v", res)
	}
	// Missing dir -> not_found across OSes; grant denied -> grant_denied
	res = ioCall(t, node, addr, "run_proc", map[string]any{"command": "bcnhelper", "dir": filepath.Join(workspace, "no-such-dir")})
	if res[0] != false || res[1] != "not_found" {
		t.Fatalf("missing dir = %v", res)
	}
	dn, da, _ := ioNode(t, map[string]string{"exec": "bcnhelper"})
	res = ioCall(t, dn, da, "run_proc", map[string]any{"command": "bcnhelper"})
	if res[0] != false || res[1] != "grant_denied" {
		t.Fatalf("grant denied = %v", res)
	}
	// Concurrent write_line + write never interleave
	res = ioCall(t, node, addr, "write_lines")
	if res[0] != int64(3) || res[1] != int64(5) || res[2] != int64(5) || res[3] != int64(5) || res[4] != int64(5) || res[5] != int64(0) {
		t.Fatalf("write_lines = %v", res)
	}
}

func TestFSWatch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
	}
	node, addr, workspace := ioNode(t, nil)
	waitEv := func(id int64, want string) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		var got strings.Builder
		for time.Now().Before(deadline) {
			if s := ioCall(t, node, addr, "watch_drain", id)[0].(string); s != "" {
				got.WriteString(s)
				if strings.Contains(got.String(), want) {
					return
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %q; got %q", want, got.String())
	}

	// Watch existing file, missing nested config dir, and missing ~/.claude config.
	existing := filepath.Join(workspace, "AGENTS.md")
	_ = os.WriteFile(existing, []byte("v1"), 0o600)
	res := ioCall(t, node, addr, "watch_open", []any{"AGENTS.md", ".agents/AGENTS.md", "~/.claude/CLAUDE.md"})
	if res[0] != true {
		t.Fatalf("watch_open = %v", res)
	}
	id := res[1].(int64)

	// Unrelated sibling ignored
	_ = os.WriteFile(filepath.Join(workspace, "other.txt"), []byte("noise"), 0o600)
	time.Sleep(150 * time.Millisecond)
	if s := ioCall(t, node, addr, "watch_drain", id)[0].(string); s != "" {
		t.Fatalf("unexpected unrelated event: %s", s)
	}
	// Existing write + atomic rename-replace twice
	_ = os.WriteFile(existing, []byte("v2"), 0o600)
	waitEv(id, "AGENTS.md:change")
	for i := 1; i <= 2; i++ {
		time.Sleep(40 * time.Millisecond)
		_ = ioCall(t, node, addr, "watch_drain", id)
		tmp := filepath.Join(workspace, ".agents.tmp")
		_ = os.WriteFile(tmp, []byte(fmt.Sprintf("r%d", i)), 0o600)
		if err := os.Rename(tmp, existing); err != nil {
			t.Fatal(err)
		}
		waitEv(id, "AGENTS.md:change")
	}
	// Missing parent dir (.agents) + target created, then modified again
	_ = os.MkdirAll(filepath.Join(workspace, ".agents"), 0o755)
	nested := filepath.Join(workspace, ".agents", "AGENTS.md")
	_ = os.WriteFile(nested, []byte("n1"), 0o600)
	waitEv(id, ".agents/AGENTS.md:change")
	time.Sleep(40 * time.Millisecond)
	_ = ioCall(t, node, addr, "watch_drain", id)
	_ = os.WriteFile(nested, []byte("n2-longer"), 0o600)
	waitEv(id, ".agents/AGENTS.md:change")

	// Missing ~/.claude created
	_ = os.MkdirAll(filepath.Join(home, ".claude"), 0o755)
	_ = os.WriteFile(filepath.Join(home, ".claude", "CLAUDE.md"), []byte("c1"), 0o600)
	waitEv(id, "~/.claude/CLAUDE.md:change")

	// Idempotent close wakes blocked next()
	ioCall(t, node, addr, "watch_close", id)
	waitEv(id, "closed")

	// Grant denied & empty path list rejected
	dn, da, _ := ioNode(t, map[string]string{"read": "secret"})
	if r := ioCall(t, dn, da, "watch_open", []any{"secret/CLAUDE.md"}); r[0] != false || r[1] != "grant_denied" {
		t.Fatalf("denied watch = %v", r)
	}
	if r := ioCall(t, dn, da, "watch_open", []any{}); r[0] != false || r[1] != "invalid_argument" {
		t.Fatalf("empty watch = %v", r)
	}
}
