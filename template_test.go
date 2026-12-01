package bcn

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json/v2"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"
	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
)

const probe = `
local bcn = require "bcn"

local order = {}
local events = {}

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
		bcn.timeout(20, function() fired[#fired + 1] = "kept" end)
		local dropped = bcn.timeout(20, function() fired[#fired + 1] = "dropped" end)
		dropped.cancel()
		dropped.cancel()
		local dropped_colon = bcn.timeout(20, function() fired[#fired + 1] = "dropped_colon" end)
		dropped_colon:cancel()
		bcn.sleep(0)
		local bad_sleep = pcall(bcn.sleep, -1)
		local bad_timeout = pcall(bcn.timeout, -1, function() fired[#fired + 1] = "bad" end)
		bcn.sleep(100)
		return table.concat(fired, ","), bad_sleep, bad_timeout
	end,
	helpers = function()
		local decoded = bcn.json.decode(bcn.json.encode({ name = "x", list = bcn.json.array({}) }))
		return decoded.name, bcn.json.encode(decoded.list),
			bcn.uuid.v5(bcn.uuid.url, "bcn:agent:message:x"), #bcn.uuid.v7(),
			bcn.sha256("abc"), math.type(bcn.now())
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
	audit = function(record)
		events[#events + 1] = record.event_name .. ":" .. record.level
	end,
	events = function()
		return table.concat(events, ",")
	end,
}, function()
	bcn.launch("bcn_timer")
	bcn.launch("bcn_audit")
	bcn.launch("bcn_db")
	bcn.call(".audit", "subscribe")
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
	return rowKey + " IN (SELECT rowid FROM message_search WHERE message_search MATCH ?)", func(t string) any { return t }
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
	if got := call(t, node, "timeouts"); got[0] != "kept" || got[1] != false || got[2] != false {
		t.Fatalf("fired %v", got)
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

func TestTemplateAuditAndLog(t *testing.T) {
	node, logs := startProbe(t)
	call(t, node, "report", "turn.failed")
	waitFor(t, func() bool { return call(t, node, "events")[0] == "turn.failed:error" })
	waitFor(t, func() bool { return strings.Contains(logs.String(), "reported turn.failed") })

	var audit, warning map[string]any
	for line := range strings.Lines(logs.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		switch {
		case rec["publisher"] == "audit":
			audit = rec
		case rec["msg"] == "reported turn.failed":
			warning = rec
		}
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(audit["msg"].(string)), &event); err != nil {
		t.Fatal(err)
	}
	if audit["level"] != "ERROR" || event["event_name"] != "turn.failed" || event["level"] != "error" {
		t.Fatalf("audit log %v", audit)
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
