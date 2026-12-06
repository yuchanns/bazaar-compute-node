package bcn

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/fstest"
)

const kvChannel = `
local bcn = require "bcn"
local http = require "bcn.http"

bcn.start({
	connect = function(_, options)
		local kv = bcn.kv
		local report = { before = kv.get("token") == nil, empty = #kv.list() }
		kv.set("token", "\0\1first")
		kv.set("token", "\0\2second")
		kv.set("other", "x")
		report.token = bcn.hex.encode(kv.get("token"))
		report.prefixed = kv.list("to")
		kv.delete("other")
		kv.delete("missing")
		report.after = kv.list()
		http.request { method = "POST", url = options.server .. "/report", body = bcn.json.encode(report) }
		return { id = "bot-1", name = "Store Bot" }
	end,
	prepare_send = function() return "x", {} end,
	send_part = function() return { status = "confirmed" } end,
	release = function() end,
})
`

func TestChannelValues(t *testing.T) {
	var mu sync.Mutex
	var report map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_ = json.UnmarshalRead(r.Body, &report)
	}))
	defer server.Close()
	socket, _, _ := startNode(t, &memory{},
		WithPlugin(&LuaPlugin{Manifest: Manifest{Name: "store", Version: "1.0.0", Kind: KindChannel, Main: "main.lua"},
			Files: fstest.MapFS{"main.lua": {Data: []byte(kvChannel)}}, Revision: "1"}),
		WithPlugin(newTestHarness().plugin("claudecode")),
	)
	values := map[string]any{}
	for k, v := range agentValues {
		values[k] = v
	}
	values["channel"] = []any{map[string]any{"kind": "store", "server": server.URL}}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return report != nil })
	mu.Lock()
	defer mu.Unlock()
	data, _ := json.Marshal(report, json.Deterministic(true))
	want := `{"after":["token"],"before":true,"empty":0,"prefixed":["token"],"token":"00027365636f6e64"}`
	if string(data) != want {
		t.Fatalf("report = %s, want %s", data, want)
	}
}
