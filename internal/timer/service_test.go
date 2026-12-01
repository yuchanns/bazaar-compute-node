package timer_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/timer"
)

var probe = `
local spacenet = require "spacenet"
require "spacenet.manager"

local fired = {}

spacenet.register_protocol {
	name = "timer",
	id = ` + strconv.Itoa(timer.PType) + `,
	unpack = spacenet.unpack,
	dispatch = function(_, _, token)
		fired[#fired + 1] = token
	end,
}

spacenet.start(function()
	spacenet.launch("bcn_timer")
	spacenet.dispatch("lua", function(session, _, cmd, ...)
		if cmd == "create" then
			spacenet.send(".timer", "lua", "create", ...)
		elseif cmd == "cancel" then
			spacenet.send(".timer", "lua", "cancel", ...)
		elseif cmd == "invalid" then
			spacenet.retpack(spacenet.call(".timer", "lua", "create", -1, "bad"))
			return
		end
		if session ~= 0 then
			spacenet.retpack(table.concat(fired, ","))
		end
	end)
	spacenet.register(".probe")
end)
`

func newNode(t *testing.T) *spacenet.Node {
	t.Helper()
	node, err := spacenet.New(
		spacenet.WithFS(fstest.MapFS{"service/probe.lua": {Data: []byte(probe)}}),
		spacenet.WithContrib(timer.Contrib()),
		spacenet.WithStart("probe"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	return node
}

func call(t *testing.T, node *spacenet.Node, args ...any) []any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		res, err := node.Call(ctx, ".probe", args...)
		cancel()
		if err == nil {
			return res
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func eventually(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLuaTimersFireAndCancel(t *testing.T) {
	node := newNode(t)
	call(t, node, "create", 200, "late")
	call(t, node, "create", 20, "soon")
	call(t, node, "create", 60, "dropped")
	call(t, node, "cancel", "dropped")

	eventually(t, func() bool { return call(t, node, "fired")[0] == "soon" })
	eventually(t, func() bool { return call(t, node, "fired")[0] == "soon,late" })
	time.Sleep(100 * time.Millisecond)
	if got := call(t, node, "fired")[0]; got != "soon,late" {
		t.Fatalf("fired = %v", got)
	}
}

func TestLuaCreateRejectsInvalidDelay(t *testing.T) {
	node := newNode(t)
	if got := call(t, node, "invalid"); len(got) != 1 || got[0] != timer.ErrDelay.Error() {
		t.Fatalf("reply = %v", got)
	}
}

func TestGoContextIsCanceledByTheWheel(t *testing.T) {
	node := newNode(t)
	call(t, node, "fired")
	timers, ok := timer.From(node.Runtime())
	if !ok {
		t.Fatal(".timer did not start")
	}

	ctx, cancel, err := timers.Context(t.Context(), 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("context was not canceled")
	}
	if !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		t.Fatalf("cause = %v", context.Cause(ctx))
	}

	ran := make(chan struct{}, 1)
	stop, err := timers.After(30*time.Millisecond, func() { ran <- struct{}{} })
	if err != nil {
		t.Fatal(err)
	}
	stop()
	select {
	case <-ran:
		t.Fatal("stopped timer fired")
	case <-time.After(150 * time.Millisecond):
	}
}

func TestGoTimersReturnErrorAfterStop(t *testing.T) {
	node := newNode(t)
	call(t, node, "fired")
	timers, ok := timer.From(node.Runtime())
	if !ok {
		t.Fatal(".timer did not start")
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := timers.After(10*time.Millisecond, func() {}); err == nil {
		t.Fatal("After after node.Close returned nil error")
	}
	if _, _, err := timers.Context(t.Context(), 10*time.Millisecond); err == nil {
		t.Fatal("Context after node.Close returned nil error")
	}
}
