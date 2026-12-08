package tests

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
)

const probe = `
local bcn = require "bcn"

local order = {}
local events = {}
local last_record
local received = {}

bcn.start({
	queued = function(key, label, ms)
		return bcn.queue(key)(function()
			bcn.sleep(ms)
			order[#order + 1] = label
			return table.concat(order, ",")
		end)
	end,
	timeouts = function()
		local fired = {}
		bcn.timeout(0, function() fired[#fired + 1] = "zero" end)
		local zero_dropped = bcn.timeout(0, function() fired[#fired + 1] = "zero_dropped" end)
		zero_dropped.cancel()
		bcn.timeout(20, function() fired[#fired + 1] = "kept" end)
		local dropped = bcn.timeout(20, function() fired[#fired + 1] = "dropped" end)
		dropped.cancel()
		dropped.cancel()
		local dropped_colon = bcn.timeout(20, function() fired[#fired + 1] = "dropped_colon" end)
		dropped_colon:cancel()
		local async_dropped = bcn.timeout(5000, function() fired[#fired + 1] = "async_dropped" end)
		local sleep_token = {}
		local wake_res
		bcn.fork(function()
			wake_res = bcn.sleep(5000, sleep_token)
		end)
		bcn.sleep(0)
		local t0 = bcn.monotonic_ms()
		local ns0 = bcn.monotonic_ns()
		bcn.sleep(25)
		local elapsed = bcn.monotonic_ms() - t0
		local ns_delta = bcn.monotonic_ns() - ns0
		async_dropped.cancel()
		bcn.wakeup(sleep_token)
		local bad_sleep, bad_sleep_err = pcall(bcn.sleep, -1)
		local bad_timeout, bad_timeout_err = pcall(bcn.timeout, -1, function() fired[#fired + 1] = "bad" end)
		local bad_nan, bad_nan_err = pcall(bcn.sleep, 0 / 0)
		local bad_float, bad_float_err = pcall(bcn.sleep, 1.5)
		local bad_over, bad_over_err = pcall(bcn.timeout, bcn.timer_max_delay_ms + 1, function() fired[#fired + 1] = "over" end)
		bcn.sleep(100)
		local long_timeout = bcn.timeout(5000, function() fired[#fired + 1] = "long_timeout" end)
		bcn.sleep(10)
		long_timeout.cancel()
		return table.concat(fired, ","),
			bad_sleep, type(bad_sleep_err) == "table" and bad_sleep_err.code or "",
			bad_timeout, type(bad_timeout_err) == "table" and bad_timeout_err.code or "",
			bad_nan, type(bad_nan_err) == "table" and bad_nan_err.code or "",
			bad_float, type(bad_float_err) == "table" and bad_float_err.code or "",
			bad_over, type(bad_over_err) == "table" and bad_over_err.code or "",
			wake_res, elapsed >= 20, ns_delta >= 20000000
	end,
	helpers = function()
		local decoded = bcn.json.decode(bcn.json.encode({ name = "x", list = bcn.json.array({}) }))
		return decoded.name, bcn.json.encode(decoded.list),
			bcn.uuid.v5(bcn.uuid.url, "bcn:agent:message:x"), #bcn.uuid.v7(),
			bcn.hex.encode(bcn.crypto.sha256("abc")), math.type(bcn.now())
	end,
	json = function()
		local encoded = bcn.json.encode({ b = 1, a = { 1, 2, bcn.json.null }, c = 1.5, d = {}, e = bcn.json.array() })
		local sparse = bcn.json.encode({ [-1] = "neg", [1] = "one", [3] = "three" })
		local decoded = bcn.json.decode('{"x":[1,null,2.5],"y":null,"z":"\\u00e9"}')
		local ok = pcall(bcn.json.decode, "{")
		return encoded, math.type(decoded.x[1]), decoded.x[2] == bcn.json.null, math.type(decoded.x[3]),
			decoded.y == bcn.json.null, decoded.z, bcn.json.encode(decoded.x), ok, sparse
	end,
	db = function()
		return pcall(bcn.db.nothing.here, nil, 1)
	end,
	background = function(job)
		local sets = bcn.background(job)
		return #sets, sets[1].tenant, sets[2].tenant, sets[2].job
	end,
	caller = function()
		return bcn.caller()
	end,
	report = function(name)
		bcn.audit.publish(name, { agent_id = "a1", thread_id = "t1" }, {
			n = 1,
			items = { 1, 2 },
			empty = bcn.json.array(),
			obj = {},
			sparse = { [-1] = "neg", [1] = "one", [3] = "three" },
			gone = bcn.json.null,
		}, nil, { kind = "timeout", message = "late" })
		bcn.log.warning("reported %s", name)
	end,
	audit = function(_, _, line)
		local record = bcn.json.decode(line)
		events[#events + 1] = record.event_name .. ":" .. record.level
		last_record = line
	end,
	last_audit = function()
		return last_record
	end,
	event = function(record)
		received[#received + 1] = record.event_name .. ":" .. tostring(record.context.agent_id)
			.. ":" .. tostring(record.payload and record.payload.n)
	end,
	events_roundtrip = function()
		local before = bcn.events.subscribed("demo.one")
		bcn.events.publish("demo.one", { agent_id = "a1" }, { n = 0 })
		bcn.events.subscribe("demo.")
		bcn.events.subscribe("only.a1", "a1")
		local during = bcn.events.subscribed("demo.one") and bcn.events.subscribed("only.a1")
			and not bcn.events.subscribed("demo") and not bcn.events.subscribed("other.one")
		bcn.events.publish("demo.one", { agent_id = "a1" }, { n = 1 })
		bcn.events.publish("other.one", { agent_id = "a1" }, { n = 2 })
		bcn.events.publish("only.a1", { agent_id = "a2" }, { n = 3 })
		bcn.events.publish("only.a1", { agent_id = "a1" }, { n = 4 }, 1234)
		bcn.events.unsubscribe("demo.")
		bcn.events.publish("demo.one", { agent_id = "a1" }, { n = 5 })
		local after = bcn.events.subscribed("demo.one")
		-- events sent before a call to .events are handled before its answer
		bcn.events.unsubscribe()
		return before, during, after, bcn.events.subscribed("only.a1"), table.concat(received, ",")
	end,
	events = function()
		return table.concat(events, ",")
	end,
}, function()
	bcn.launch("bcn_audit")
	bcn.launch("bcn_events")
	bcn.launch("bcn_db")
	bcn.call(".audit", "subscribe", "raw")
	bcn.register(".probe")
end)
`

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type single struct{ db *sql.DB }

func (s single) Resolve(context.Context, map[string]string) (*sql.DB, error) { return s.db, nil }

func (single) Rebind(q string) string { return q }

func (single) Greatest(exprs ...string) string { return "MAX(" + strings.Join(exprs, ", ") + ")" }

func (single) CharLength(expr string) string { return "LENGTH(" + expr + ")" }

func (single) Contains(expr string) string { return "instr(lower(" + expr + "), lower(?)) > 0" }

func (single) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT message_id FROM messages WHERE rowid IN (SELECT rowid FROM message_search WHERE message_search MATCH ?))", func(t string) any { return t }
}

func startProbe(t *testing.T) (*spacenet.Node, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	scripts := contrib.New("probe", contrib.WithFS(fstest.MapFS{"service/probe.lua": {Data: []byte(probe)}}))
	contribs, _ := services(slog.New(slog.NewJSONHandler(logs, nil)), func(job string) []map[string]string {
		return []map[string]string{{"tenant": "a", "job": job}, {"tenant": "b", "job": job}}
	})
	store, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "node.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	contribs = append(contribs, db.Contrib(single{store}, single{store}, nil))
	node, err := spacenet.New(
		spacenet.WithContrib(append(contribs, scripts)...),
		spacenet.WithStart("probe"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, err := tryCall(t, node, "events"); return err == nil })
	return node, logs
}

func tryCall(t *testing.T, node *spacenet.Node, args ...any) ([]any, error) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	return node.Call(ctx, ".probe", args...)
}

func call(t *testing.T, node *spacenet.Node, args ...any) []any {
	t.Helper()
	res, err := tryCall(t, node, args...)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func waitFor(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTemplateQueueKeepsArrivalOrderPerKey(t *testing.T) {
	node, _ := startProbe(t)
	done := make(chan []any, 1)
	go func() { done <- call(t, node, "queued", "k", "first", 150) }()
	time.Sleep(30 * time.Millisecond)
	if got := call(t, node, "queued", "k", "second", 0); got[0] != "first,second" {
		t.Fatalf("second saw %v", got)
	}
	<-done
	if got := call(t, node, "queued", "other", "third", 0); got[0] != "first,second,third" {
		t.Fatalf("got %v", got)
	}
}

func TestTemplateJSON(t *testing.T) {
	node, _ := startProbe(t)
	got := call(t, node, "json")
	want := []any{`{"a":[1,2,null],"b":1,"c":1.5,"d":{},"e":[]}`, "integer", true, "float", true, "é", "[1,null,2.5]", false, `{"-1":"neg","1":"one","3":"three"}`}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("json[%d] = %v, want %v", i, got[i], want[i])
		}
	}
}

func TestTemplateTimeoutAndCancel(t *testing.T) {
	node, _ := startProbe(t)
	got := call(t, node, "timeouts")
	want := []any{
		"zero,kept",
		false, "INVALID_DELAY",
		false, "INVALID_DELAY",
		false, "INVALID_DELAY",
		false, "INVALID_DELAY",
		false, "INVALID_DELAY",
		"BREAK", true, true,
	}
	if len(got) != len(want) {
		t.Fatalf("timeouts len = %d (%v), want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("timeouts[%d] = %v (%v), want %v", i, got[i], got, want[i])
		}
	}
	if pending := node.Runtime().Timer().Pending(); pending != 0 {
		t.Fatalf("Timer().Pending() after canceled/woken Lua timers = %d, want 0", pending)
	}
}

func TestSpaceNetWheelGoTimers(t *testing.T) {
	node, _ := startProbe(t)

	ctx, cancel, err := node.WithTimeout(t.Context(), 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("wheel context did not expire")
	}
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) || !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		t.Fatalf("err=%v cause=%v", ctx.Err(), context.Cause(ctx))
	}

	ran := make(chan struct{}, 1)
	h, err := node.After(30*time.Millisecond, func() { ran <- struct{}{} })
	if err != nil {
		t.Fatal(err)
	}
	if !h.Cancel() {
		t.Fatal("Cancel returned false for pending timer")
	}
	select {
	case <-ran:
		t.Fatal("canceled timer fired")
	case <-time.After(120 * time.Millisecond):
	}

	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := node.After(10*time.Millisecond, func() {}); !errors.Is(err, runtime.ErrTimerClosed) {
		t.Fatalf("After after Close = %v, want ErrTimerClosed", err)
	}
	if _, _, err := node.WithTimeout(t.Context(), 10*time.Millisecond); !errors.Is(err, runtime.ErrTimerClosed) {
		t.Fatalf("WithTimeout after Close = %v, want ErrTimerClosed", err)
	}
}

func TestTemplateHelpers(t *testing.T) {
	node, _ := startProbe(t)
	got := call(t, node, "helpers")
	want := []any{"x", "[]", "c99df7e8-afeb-5d32-ac6b-8a803424d8ca", int64(36),
		"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "integer"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("helpers[%d] = %v, want %v", i, got[i], want[i])
		}
	}
	if got := call(t, node, "db"); got[0] != false || !strings.Contains(got[1].(string), `unknown operation "nothing.here"`) {
		t.Fatalf("db = %v", got)
	}
	if got := call(t, node, "background", "unread.recover"); got[0] != int64(2) || got[1] != "a" || got[2] != "b" || got[3] != "unread.recover" {
		t.Fatalf("background = %v", got)
	}
	if call(t, node, "caller")[0] == nil {
		t.Fatal("caller is unknown")
	}
}

func TestTemplateEvents(t *testing.T) {
	node, logs := startProbe(t)
	got := call(t, node, "events_roundtrip")
	want := []any{false, true, false, false, "demo.one:a1:1,only.a1:a1:4"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("events_roundtrip[%d] = %v, want %v (all %v)", i, got[i], want[i], got)
		}
	}
	if strings.Contains(logs.String(), "demo.one") {
		t.Fatalf("an event was logged: %s", logs.String())
	}
}

func TestTemplateAuditAndLog(t *testing.T) {
	node, logs := startProbe(t)
	call(t, node, "report", "turn.failed")
	waitFor(t, func() bool { return call(t, node, "events")[0] == "turn.failed:error" })
	waitFor(t, func() bool { return strings.Contains(logs.String(), "reported turn.failed") })

	// the audit event reaches its subscriber; only the explicit log line is written
	var warning map[string]any
	for line := range strings.Lines(logs.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		if rec["publisher"] == "audit" {
			t.Fatalf("audit event written to the log: %v", rec)
		}
		if rec["msg"] == "reported turn.failed" {
			warning = rec
		}
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(call(t, node, "last_audit")[0].(string)), &event); err != nil {
		t.Fatal(err)
	}
	if event["event_name"] != "turn.failed" || event["level"] != "error" {
		t.Fatalf("audit record %v", event)
	}
	if event["error"].(map[string]any)["kind"] != "timeout" || event["context"].(map[string]any)["thread_id"] != "t1" {
		t.Fatalf("event %v", event)
	}
	payload := event["payload"].(map[string]any)
	if items := payload["items"].([]any); len(items) != 2 {
		t.Fatalf("payload %v", payload)
	}
	if empty, ok := payload["empty"].([]any); !ok || len(empty) != 0 {
		t.Fatalf("empty array lost shape: %#v", payload["empty"])
	}
	if obj, ok := payload["obj"].(map[string]any); !ok || len(obj) != 0 {
		t.Fatalf("empty object lost shape: %#v", payload["obj"])
	}
	if sparse, ok := payload["sparse"].(map[string]any); !ok || sparse["-1"] != "neg" || sparse["1"] != "one" || sparse["3"] != "three" {
		t.Fatalf("sparse object lost shape: %#v", payload["sparse"])
	}
	// null crosses to .audit as null
	if gone, ok := payload["gone"]; !ok || gone != nil {
		t.Fatalf("payload %v", payload)
	}
	if warning["level"] != "WARN" || warning["publisher"] != "probe" || !strings.Contains(warning["source"].(string), "service/probe.lua:") {
		t.Fatalf("warning log %v", warning)
	}
}
