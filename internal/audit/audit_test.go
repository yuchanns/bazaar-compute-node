package audit

import (
	"bytes"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

const auditProbeScript = `
local spacenet = require "spacenet"
require "spacenet.manager"
local audit_core = require "bcn.audit.core"

local name, mode, filter = ...
local received = {}

spacenet.start(function()
	spacenet.dispatch("lua", function(_, _, cmd, ...)
		if cmd == "audit" then
			received[#received + 1] = table.pack(...)
			return
		end
		if cmd == "count" then
			spacenet.ret(spacenet.pack(#received))
			return
		end
		if cmd == "get" then
			local idx = ...
			local row = received[idx]
			if row == nil then
				spacenet.ret(spacenet.pack(nil))
				return
			end
			spacenet.ret(spacenet.pack(row.n, table.unpack(row, 1, row.n)))
			return
		end
		if cmd == "unsubscribe" then
			spacenet.call(".audit", "lua", "unsubscribe")
			spacenet.ret(spacenet.pack(true))
			return
		end
		if cmd == "publish" then
			audit_core.publish(...)
			spacenet.ret(spacenet.pack(true))
			return
		end
		if cmd == "flush" then
			spacenet.call(".audit", "lua", "flush")
			spacenet.ret(spacenet.pack(true))
			return
		end
		if cmd == "spawn" then
			local child_name, child_mode, child_filter = ...
			if child_filter ~= nil then
				spacenet.newservice("auditprobe", child_name, child_mode, child_filter)
			elseif child_mode ~= nil then
				spacenet.newservice("auditprobe", child_name, child_mode)
			else
				spacenet.newservice("auditprobe", child_name)
			end
			spacenet.ret(spacenet.pack(true))
			return
		end
	end)
	if name == "boot" then
		spacenet.launch("bcn_audit")
		spacenet.register(".boot")
		return
	end
	if filter ~= nil and filter ~= "" then
		spacenet.call(".audit", "lua", "subscribe", mode, filter)
	elseif mode ~= nil and mode ~= "" then
		spacenet.call(".audit", "lua", "subscribe", mode)
	else
		spacenet.call(".audit", "lua", "subscribe")
	end
	spacenet.register(name)
end)
`

func TestAuditActivitySubscriptionFilteringAndScalars(t *testing.T) {
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	scripts := contrib.New("auditprobe", contrib.WithFS(fstest.MapFS{
		"service/auditprobe.lua": {Data: []byte(auditProbeScript)},
	}))
	node, err := spacenet.New(
		spacenet.WithContrib(Contrib(discard), scripts),
		spacenet.WithStart("auditprobe boot"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := node.Call(t.Context(), ".boot", "flush"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for .boot")
		}
		time.Sleep(10 * time.Millisecond)
	}

	spawn := func(name, mode, filter string) {
		t.Helper()
		args := []any{"spawn", name}
		if mode != "" || filter != "" {
			args = append(args, mode)
		}
		if filter != "" {
			args = append(args, filter)
		}
		if _, err := node.Call(t.Context(), ".boot", args...); err != nil {
			t.Fatalf("spawn(%s, %q, %q): %v", name, mode, filter, err)
		}
	}

	spawn(".act_a", "activity", "agent-a")
	spawn(".act_b", "activity", "agent-b")
	spawn(".rec_a", "record", "agent-a")
	spawn(".rec_all", "", "")
	spawn(".raw_all", "raw", "")

	aud, ok := From(node.Runtime())
	if !ok {
		t.Fatal("audit extension missing")
	}

	// 1. High-volume delta for agent-a with large payload: activity receives only (name, occurred_at_ms).
	aud.Publish(Event{
		Name:         "harness.content.delta",
		Context:      map[string]any{"agent_id": "agent-a", "session_id": "s1"},
		Payload:      map[string]any{"delta": "hello", "nested": map[string]any{"huge": "payload"}},
		OccurredAtMs: 1001,
	})
	// 2. Usage update for agent-a: activity receives flat usage scalars.
	aud.Publish(Event{
		Name:    "harness.usage.updated",
		Context: map[string]any{"agent_id": "agent-a"},
		Payload: map[string]any{
			"session_id": "sess-1",
			"payload": map[string]any{
				"total": map[string]any{
					"input_tokens":             int64(100),
					"cache_write_input_tokens": int64(25),
					"output_tokens":            int64(40),
					"cached_input_tokens":      int64(10),
				},
				"cost_usd": 0.125,
			},
		},
		OccurredAtMs: 1002,
	})
	// 3. Channel events for agent-b: agent-a must NOT receive them; agent-b receives flat scalars.
	aud.Publish(Event{
		Name:         "channel.connection.connected",
		Context:      map[string]any{"agent_id": "agent-b", "connection": "telegram:0"},
		Payload:      map[string]any{"extra": "ignored"},
		OccurredAtMs: 1003,
	})
	aud.Publish(Event{
		Name:         "channel.connection.failed",
		Context:      map[string]any{"agent_id": "agent-b", "connection": "telegram:0"},
		Payload:      map[string]any{"retry_in_ms": int64(500)},
		Error:        &Error{Kind: "network", Message: "dial reset"},
		OccurredAtMs: 1004,
	})

	if _, err := node.Call(t.Context(), ".boot", "flush"); err != nil {
		t.Fatal(err)
	}

	assertCount := func(name string, want int64) {
		t.Helper()
		res, err := node.Call(t.Context(), name, "count")
		if err != nil {
			t.Fatalf("%s count: %v", name, err)
		}
		if got := res[0].(int64); got != want {
			t.Fatalf("%s count = %d, want %d", name, got, want)
		}
	}

	assertCount(".act_a", 2)
	assertCount(".act_b", 2)
	assertCount(".rec_a", 2)
	assertCount(".rec_all", 4)
	assertCount(".raw_all", 4)

	// Verify actA[1]: flat (name, occurred_at_ms) with no payload table.
	r, err := node.Call(t.Context(), ".act_a", "get", int64(1))
	if err != nil {
		t.Fatal(err)
	}
	if r[0].(int64) != 2 || r[1] != "harness.content.delta" || r[2].(int64) != 1001 {
		t.Fatalf(".act_a[1] = %#v, want (2, harness.content.delta, 1001)", r)
	}

	// Verify actA[2]: flat usage scalars.
	r, err = node.Call(t.Context(), ".act_a", "get", int64(2))
	if err != nil {
		t.Fatal(err)
	}
	if r[0].(int64) != 8 || r[1] != "harness.usage.updated" || r[2].(int64) != 1002 ||
		r[3] != "sess-1" || r[4].(int64) != 100 || r[5].(int64) != 25 ||
		r[6].(int64) != 40 || r[7].(int64) != 10 || r[8].(float64) != 0.125 {
		t.Fatalf(".act_a[2] = %#v, unexpected usage scalars", r)
	}

	// Verify actB[1]: channel.connection.connected flat scalars.
	r, err = node.Call(t.Context(), ".act_b", "get", int64(1))
	if err != nil {
		t.Fatal(err)
	}
	if r[0].(int64) != 3 || r[1] != "channel.connection.connected" || r[2].(int64) != 1003 || r[3] != "telegram:0" {
		t.Fatalf(".act_b[1] = %#v, want (3, channel.connection.connected, 1003, telegram:0)", r)
	}

	// Verify actB[2]: channel.connection.failed flat scalars.
	r, err = node.Call(t.Context(), ".act_b", "get", int64(2))
	if err != nil {
		t.Fatal(err)
	}
	if r[0].(int64) != 5 || r[1] != "channel.connection.failed" || r[2].(int64) != 1004 ||
		r[3] != "telegram:0" || r[4] != "dial reset" || r[5] != true {
		t.Fatalf(".act_b[2] = %#v, want (5, channel.connection.failed, 1004, telegram:0, dial reset, true)", r)
	}

	// Unsubscribe .act_a and ensure further events for agent-a are not delivered to it.
	if _, err := node.Call(t.Context(), ".act_a", "unsubscribe"); err != nil {
		t.Fatal(err)
	}
	aud.Publish(Event{
		Name:         "harness.completed",
		Context:      map[string]any{"agent_id": "agent-a"},
		OccurredAtMs: 1005,
	})
	if _, err := node.Call(t.Context(), ".boot", "flush"); err != nil {
		t.Fatal(err)
	}
	assertCount(".act_a", 2)
	assertCount(".rec_a", 3)
}

func TestAuditPreloadToStringValue(t *testing.T) {
	modes := []struct {
		name string
		opts []moelua.Option
	}{
		{name: "interpreter"},
		{name: "jit", opts: []moelua.Option{moelua.WithJIT()}},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			opts := append([]moelua.Option{moelua.WithOutput(io.Discard)}, mode.opts...)
			s, err := moelua.New(opts...)
			if err != nil {
				t.Fatalf("moelua.New: %v", err)
			}
			defer s.Close()

			mods, err := newPreload(logger)(s, nil)
			if err != nil {
				t.Fatalf("newPreload: %v", err)
			}
			if err := s.Globals().SetString("audit_core", mods[0]); err != nil {
				t.Fatalf("set audit_core: %v", err)
			}

			if _, err := s.DoString(`
				local custom = setmetatable({}, { __tostring = function() return "custom-repr" end })
				audit_core.log("info", "pub", "test.lua", 12, custom)
				audit_core.print("pub", "test.lua", 13, "a", 42, true, custom)

				local bad_err = setmetatable({}, { __tostring = function() error("boom-tostring") end })
				local ok1, err1 = pcall(audit_core.log, "info", "pub", "test.lua", 14, bad_err)
				assert(not ok1 and string.find(tostring(err1), "boom-tostring", 1, true), "expected __tostring error: " .. tostring(err1))

				local bad_ret = setmetatable({}, { __tostring = function() return {} end })
				local ok2 = pcall(audit_core.print, "pub", "test.lua", 15, bad_ret)
				assert(not ok2, "expected non-string __tostring return to error")

				local function close_order(fn)
					local trace = {}
					local v = setmetatable({}, {
						__tostring = function()
							local h <close> = setmetatable({}, {
								__close = function(_, e)
									trace[#trace + 1] = "close=" .. tostring(e)
								end,
							})
							error("oops", 0)
						end,
					})
					local ok, res = xpcall(function() fn(v) end, function(ex)
						trace[#trace + 1] = "handler=" .. tostring(ex)
						return "handled"
					end)
					assert(not ok)
					return table.concat(trace, ",") .. ",res=" .. tostring(res)
				end

				local want = close_order(print)
				assert(want == "handler=oops,close=handled,res=handled", "unexpected native print order: " .. want)
				local got_print = close_order(function(x) audit_core.print("pub", "test.lua", 16, x) end)
				assert(got_print == want, "audit_core.print order mismatch: got " .. got_print .. ", want " .. want)
				local got_log = close_order(function(x) audit_core.log("info", "pub", "test.lua", 17, x) end)
				assert(got_log == want, "audit_core.log order mismatch: got " .. got_log .. ", want " .. want)
			`); err != nil {
				t.Fatalf("audit_core tostring test failed: %v", err)
			}
			out := buf.String()
			if !strings.Contains(out, "custom-repr") || !strings.Contains(out, "a\\t42\\ttrue\\tcustom-repr") {
				t.Fatalf("unexpected log output:\n%s", out)
			}
		})
	}
}
