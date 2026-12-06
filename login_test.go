package bcn

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
)

// loginChannel connects only once a login stored its token; the login answers
// right away with the token a test passes as an option.
const loginChannel = `
local bcn = require "bcn"
local http = require "bcn.http"

bcn.start({
	connect = function(_, options)
		local token = bcn.kv.get("token")
		if token == nil then
			error("not logged in")
		end
		http.request { method = "POST", url = options.server .. "/connected", body = token }
		return { id = "bot-1", name = "Login Bot" }
	end,
	login_start = function(input, options)
		bcn.kv.set("pending", options.token)
		return { qrcode_png = "\137PNG\r\n\26\n", message = input.headless and "headless" or "scan" }
	end,
	login_wait = function()
		bcn.kv.set("token", bcn.kv.get("pending"))
		bcn.kv.delete("pending")
		return { identity = { id = "bot-1", name = "Login Bot" } }
	end,
	prepare_send = function() return "x", {} end,
	send_part = function() return { status = "confirmed" } end,
	release = function() end,
})
`

func TestChannelLogin(t *testing.T) {
	var connected atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, 64)
		n, _ := r.Body.Read(body)
		connected.Store(string(body[:n]))
	}))
	defer server.Close()
	socket, _, _ := startNode(t, &memory{},
		WithPlugin(&LuaPlugin{Manifest: Manifest{Name: "login", Version: "1.0.0", Kind: KindChannel, Main: "main.lua"},
			Files: fstest.MapFS{"main.lua": {Data: []byte(loginChannel)}}, Revision: "1"}),
		WithPlugin(newTestHarness().plugin("claudecode")),
	)
	values := map[string]any{}
	for k, v := range agentValues {
		values[k] = v
	}
	values["channel"] = []any{map[string]any{"kind": "login", "server": server.URL, "token": "secret"}}
	// the channel cannot connect before it logged in; the agent is saved and retries it
	if _, err := remote(socket, "agent-configuration", "add", values); err == nil || !strings.Contains(err.Error(), "saved but not applied") {
		t.Fatalf("add = %v", err)
	}
	// let the backoff grow: attempts at 0s, 1s and 3s, the next not before 7s
	time.Sleep(3500 * time.Millisecond)
	if _, err := remote(socket, "channel", "login_start", "kana", "telegram"); err == nil {
		t.Fatal("a channel the agent lacks started a login")
	}
	start, err := remote(socket, "channel", "login_start", "kana")
	if err != nil {
		t.Fatal(err)
	}
	info := start.(map[string]any)
	png, _ := base64.StdEncoding.DecodeString(info["qrcode_png"].(string))
	if string(png) != "\x89PNG\r\n\x1a\n" || info["message"] != "scan" || info["channel"] != "login:0" {
		t.Fatalf("login_start = %v", info)
	}
	if _, err := remote(socket, "channel", "login_start", "kana", "login"); err == nil {
		t.Fatal("a second login of the same channel started")
	}
	done, err := remote(socket, "channel", "login_wait", info["agent_id"], info["login_id"])
	if err != nil {
		t.Fatal(err)
	}
	if done.(map[string]any)["identity"].(map[string]any)["id"] != "bot-1" {
		t.Fatalf("login_wait = %v", done)
	}
	// the login reconnects the channel instead of leaving it to the backoff
	deadline := time.Now().Add(2 * time.Second)
	for v, _ := connected.Load().(string); v != "secret"; v, _ = connected.Load().(string) {
		if time.Now().After(deadline) {
			t.Fatal("the channel did not reconnect after its login")
		}
		time.Sleep(20 * time.Millisecond)
	}

	again, err := remote(socket, "channel", "login_start", "kana", nil, true)
	if err != nil || again.(map[string]any)["message"] != "headless" {
		t.Fatalf("headless login_start = %v %v", again, err)
	}
	// a late cancel of the finished login leaves the new one alone
	if _, err := remote(socket, "channel", "login_cancel", info["agent_id"], info["login_id"]); err != nil {
		t.Fatal(err)
	}
	if _, err := remote(socket, "channel", "login_wait", info["agent_id"], again.(map[string]any)["login_id"]); err != nil {
		t.Fatalf("login_wait after a stale cancel = %v", err)
	}

	third, err := remote(socket, "channel", "login_start", "kana")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote(socket, "channel", "login_cancel", info["agent_id"], third.(map[string]any)["login_id"]); err != nil {
		t.Fatal(err)
	}
	if _, err := remote(socket, "channel", "login_wait", info["agent_id"], third.(map[string]any)["login_id"]); err == nil {
		t.Fatal("a canceled login could still be waited on")
	}
}
