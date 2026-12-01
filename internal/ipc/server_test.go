package ipc

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

const ipcProbeLua = `
local spacenet = require "spacenet"
require "spacenet.manager"

local waiting = {}

spacenet.start(function()
	spacenet.launch("bcn_ipc")
	spacenet.dispatch("lua", function(_, _, op, arg)
		if op == "hold" then
			local co = coroutine.running()
			waiting[arg] = co
			spacenet.wait(co)
			spacenet.retpack("ok", "released:" .. tostring(arg))
			return
		end
		if op == "release" then
			local co = waiting[arg]
			waiting[arg] = nil
			if co then
				spacenet.wakeup(co)
			end
			spacenet.retpack("ok", true)
			return
		end
		if op == "ping" then
			spacenet.retpack("ok", arg)
			return
		end
		spacenet.retpack("error", "unknown op")
	end)
	spacenet.register(".probe")
end)
`

func startIPCProbe(t *testing.T) (string, *spacenet.Node) {
	t.Helper()
	home, err := os.MkdirTemp("", "bcn-ipc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	endpoint := Endpoint(home)
	route := func(r Request) (string, []any) {
		return ".probe", append([]any{r.Method}, r.Args...)
	}
	node, err := spacenet.New(
		spacenet.WithContrib(
			Contrib(endpoint, route, nil),
			contrib.New("probe", contrib.WithFS(fstest.MapFS{"service/probe.lua": {Data: []byte(ipcProbeLua)}})),
		),
		spacenet.WithStart("probe"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		v, err := Call(ctx, endpoint, Request{Service: "probe", Method: "ping", Args: []any{"ready"}})
		cancel()
		if err == nil && v == "ready" {
			return endpoint, node
		}
		if time.Now().After(deadline) {
			t.Fatalf("ipc probe did not become ready: %v %v", v, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDuplicateInFlightRequestIDIsRejectedWithoutPanicking(t *testing.T) {
	endpoint, _ := startIPCProbe(t)

	conn, err := dial(context.Background(), endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	scanner := bufio.NewScanner(conn)

	// Start a blocking call under id "dup-1".
	if err := writeJSON(conn, frame{
		Kind:    "call",
		ID:      "dup-1",
		Request: &Request{Service: "probe", Method: "hold", Args: []any{"k1"}},
	}); err != nil {
		t.Fatal(err)
	}
	// Send a second call reusing the same in-flight ID on the same connection.
	if err := writeJSON(conn, frame{
		Kind:    "call",
		ID:      "dup-1",
		Request: &Request{Service: "probe", Method: "ping", Args: []any{"second"}},
	}); err != nil {
		t.Fatal(err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if !scanner.Scan() {
		t.Fatalf("expected duplicate-id error reply, err=%v", scanner.Err())
	}
	var dupReply reply
	if err := json.Unmarshal(scanner.Bytes(), &dupReply, lualib.Int64Numbers); err != nil {
		t.Fatal(err)
	}
	if dupReply.ID != "dup-1" || dupReply.Response.Kind != "error" || !strings.Contains(dupReply.Response.Message, "duplicate") {
		t.Fatalf("duplicate reply = %+v", dupReply)
	}

	// Release the first call; it must complete normally without crashing the server.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := Call(ctx, endpoint, Request{Service: "probe", Method: "release", Args: []any{"k1"}}); err != nil {
		t.Fatal(err)
	}
	if !scanner.Scan() {
		t.Fatalf("expected original call reply, err=%v", scanner.Err())
	}
	var firstReply reply
	if err := json.Unmarshal(scanner.Bytes(), &firstReply, lualib.Int64Numbers); err != nil {
		t.Fatal(err)
	}
	if firstReply.ID != "dup-1" || firstReply.Response.Kind != "result" || firstReply.Response.Value != "released:k1" {
		t.Fatalf("first reply = %+v", firstReply)
	}
}

func TestCloseClosesAcceptedConnections(t *testing.T) {
	endpoint, node := startIPCProbe(t)

	conn, err := dial(context.Background(), endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	scanner := bufio.NewScanner(conn)

	// Confirm the persistent connection is accepted and served.
	if err := writeJSON(conn, frame{
		Kind:    "call",
		ID:      "p1",
		Request: &Request{Service: "probe", Method: "ping", Args: []any{"alive"}},
	}); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if !scanner.Scan() {
		t.Fatalf("ping reply failed: %v", scanner.Err())
	}

	// Shut down the node while the persistent connection is still open.
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	// The client connection must see EOF/close promptly rather than hanging open.
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if scanner.Scan() {
		t.Fatalf("unexpected frame after node shutdown: %s", scanner.Text())
	}
	if err := scanner.Err(); err != nil {
		var netErr net.Error
		if errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			t.Fatalf("persistent connection remained open after node.Close(): %v", err)
		}
	}
}
