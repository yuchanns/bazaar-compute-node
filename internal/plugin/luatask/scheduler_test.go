package luatask

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	spnrt "github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

func newTestLoop(t *testing.T, opts Options) *Loop {
	t.Helper()
	return newTestLoopWithStateOpts(t, opts, moelua.WithLibs(moelua.LibSafe|moelua.LibPackageSafe), moelua.WithJIT())
}

func newTestLoopWithStateOpts(t *testing.T, opts Options, stateOpts ...moelua.Option) *Loop {
	t.Helper()
	var loopPtr atomic.Pointer[Loop]
	c := contrib.New("luatask_test", contrib.WithService("luatask_test", func() spnrt.ServiceHandler {
		return &testActorSvc{
			stateOpts:    stateOpts,
			opts:         opts,
			initTestHost: true,
			onReady: func(l *Loop) {
				loopPtr.Store(l)
			},
		}
	}))
	sn, err := spacenet.New(
		spacenet.WithDisableOSFS(),
		spacenet.WithLogOutput(io.Discard),
		spacenet.WithThreads(2),
		spacenet.WithContrib(c),
	)
	if err != nil {
		t.Fatalf("spacenet.New: %v", err)
	}
	if _, err := sn.Launch("luatask_test", ""); err != nil {
		_ = sn.Close()
		t.Fatalf("spacenet.Launch: %v", err)
	}
	loop := loopPtr.Load()
	if loop == nil {
		_ = sn.Close()
		t.Fatal("expected Loop initialized synchronously by Init")
	}
	t.Cleanup(func() {
		loop.Terminate()
		_ = sn.Close()
	})
	return loop
}

func runLuaTask(t *testing.T, l *Loop, src string) (any, error) {
	t.Helper()
	ch, err := moelua.Compile("=test", src)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	resCh := make(chan struct {
		val any
		err error
	}, 1)
	if !l.RunOnLoop(func(s *moelua.State) {
		fn, loadErr := s.Load(ch)
		if loadErr != nil {
			resCh <- struct {
				val any
				err error
			}{nil, loadErr}
			return
		}
		pin := s.Pin(fn)
		dispatchErr := l.Dispatch(fn, nil, func(val any, callErr error) {
			resCh <- struct {
				val any
				err error
			}{val, callErr}
		})
		pin.Release()
		if dispatchErr != nil {
			resCh <- struct {
				val any
				err error
			}{nil, dispatchErr}
		}
	}) {
		t.Fatal("RunOnLoop returned false")
	}

	select {
	case out := <-resCh:
		return out.val, out.err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for luatask coroutine")
		return nil, nil
	}
}

func TestSchedulerForkWaitWakeupMultiReturn(t *testing.T) {
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)

	// Register a multi-return async Go function to test both suspension and immediate return.
	s := l.State()
	hostTbl := s.TableOf(s.GetGlobal("testHost"))
	if err := l.SetAsyncMethod(hostTbl, "fetchPair", "testHost.fetchPair", func(s *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
		tag, _ := ArgString(s, args, 0)
		if tag == "fast" {
			v1, _ := s.TryString("instant")
			return 0, []moelua.Value{v1, moelua.Int(7)}, nil
		}
		opID, resolve := l.NewAsyncOp()
		go func() {
			time.Sleep(15 * time.Millisecond)
			resolve(func(s *moelua.State) ([]moelua.Value, error) {
				v1, err := s.TryString("async:" + tag)
				if err != nil {
					return nil, err
				}
				return []moelua.Value{v1, moelua.Int(42)}, nil
			})
		}()
		return opID, nil, nil
	}); err != nil {
		t.Fatalf("SetAsyncMethod: %v", err)
	}

	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	val, err := runLuaTask(t, l, `
		local task = require("bazaar.task")
		local a, an = testHost.fetchPair("fast")
		assert(a == "instant" and an == 7)

		local tok = {}
		task.fork(function()
			local b, bn = testHost.fetchPair("slow")
			task.wakeup(tok, b, bn, "extra")
		end)
		local r1, r2, r3 = task.wait(tok)
		return { r1 = r1, r2 = r2, r3 = r3 }
	`)
	if err != nil {
		t.Fatalf("runLuaTask: %v", err)
	}
	m, ok := val.(map[string]any)
	if !ok || m["r1"] != "async:slow" || m["r2"] != int64(42) || m["r3"] != "extra" {
		t.Fatalf("unexpected result: %#v", val)
	}
}

func TestSchedulerMultiWaitAndInterrupt(t *testing.T) {
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	val, err := runLuaTask(t, l, `
		local task = require("bazaar.task")
		local ready = {}
		local results = {}
		for i = 1, 3 do
			task.fork(function()
				local v = task.multi_wait(ready)
				results[i] = v + i
			end)
		end
		task.yield()
		assert(task.multi_wakeup(ready, 10))
		task.yield()

		local errTok = {}
		local caught
		task.fork(function()
			local ok, msg = pcall(task.wait, errTok)
			assert(not ok)
			caught = tostring(msg)
		end)
		task.yield()
		assert(task.interrupt(errTok, "aborted"))
		task.yield()
		return { sum = results[1] + results[2] + results[3], caught = caught }
	`)
	if err != nil {
		t.Fatalf("runLuaTask: %v", err)
	}
	m := val.(map[string]any)
	if m["sum"] != int64(36) || !strings.Contains(m["caught"].(string), "aborted") {
		t.Fatalf("unexpected result: %#v", m)
	}
}

func TestSchedulerChannelBoundedAndClose(t *testing.T) {
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	val, err := runLuaTask(t, l, `
		local task = require("bazaar.task")
		local ch = task.channel(2)
		local order = {}
		task.fork(function()
			for i = 1, 5 do
				ch:send(i)
				order[#order + 1] = "s" .. i
			end
			ch:close()
		end)
		local sum = 0
		for v in ch:iter() do
			sum = sum + v
			order[#order + 1] = "r" .. v
		end
		local afterVal, afterOk = ch:recv()
		assert(afterVal == nil and afterOk == false)
		assert(ch:closed())
		local sendOk = pcall(function() ch:send(99) end)
		assert(not sendOk)
		return { sum = sum, count = #order }
	`)
	if err != nil {
		t.Fatalf("runLuaTask: %v", err)
	}
	m := val.(map[string]any)
	if m["sum"] != int64(15) || m["count"] != int64(10) {
		t.Fatalf("unexpected channel result: %#v", m)
	}
}

func TestSchedulerParallelAndUserCoroutineTransparency(t *testing.T) {
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)

	s := l.State()
	hostTbl := s.TableOf(s.GetGlobal("testHost"))
	if err := l.SetSimpleAsyncMethod(hostTbl, "delayEcho", "testHost.delayEcho", func(s *moelua.State, args []moelua.Value) (int64, error) {
		ms, _ := ArgNumber(args, 0)
		label, _ := ArgString(s, args, 1)
		opID, resolve := l.NewAsyncOp()
		go func() {
			time.Sleep(time.Duration(ms) * time.Millisecond)
			ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
				return s.TryString(label)
			})
		}()
		return opID, nil
	}); err != nil {
		t.Fatalf("SetSimpleAsyncMethod: %v", err)
	}
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	val, err := runLuaTask(t, l, `
		local task = require("bazaar.task")
		-- Test user coroutine transparently yielding across host async I/O.
		local gen = coroutine.wrap(function()
			coroutine.yield(testHost.delayEcho(10, "first"))
			coroutine.yield(testHost.delayEcho(10, "second"))
			return "done"
		end)
		local g1 = gen()
		local g2 = gen()
		local g3 = gen()

		-- Test ltask-style task.parallel completing in arrival order.
		local completed = {}
		local tasks = {
			{ testHost.delayEcho, 40, "slow" },
			{ testHost.delayEcho, 5, "fast" },
		}
		for req, resp in task.parallel(tasks) do
			completed[#completed + 1] = resp[1]
		end
		return { g = g1 .. "," .. g2 .. "," .. g3, first = completed[1], second = completed[2] }
	`)
	if err != nil {
		t.Fatalf("runLuaTask: %v", err)
	}
	m := val.(map[string]any)
	if m["g"] != "first,second,done" || m["first"] != "fast" || m["second"] != "slow" {
		t.Fatalf("unexpected result: %#v", m)
	}
}

func TestSchedulerToBeClosedOnShutdown(t *testing.T) {
	var closedCount atomic.Int32
	l := newTestLoop(t, Options{})
	s := l.State()
	hostTbl := s.TableOf(s.GetGlobal("testHost"))
	markClosed, err := s.TryNewFunc1("markClosed", func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
		closedCount.Add(1)
		return moelua.Nil(), nil
	})
	if err != nil {
		t.Fatalf("TryNewFunc1: %v", err)
	}
	if err := hostTbl.SetString("markClosed", markClosed); err != nil {
		t.Fatalf("SetString: %v", err)
	}
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	ready := make(chan struct{})
	_ = l.RunOnLoop(func(s *moelua.State) {
		signalReady, _ := s.TryNewFunc1("signalReady", func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			close(ready)
			return moelua.Nil(), nil
		})
		_ = s.TableOf(s.GetGlobal("testHost")).SetString("signalReady", signalReady)
		ch, _ := moelua.Compile("=tbc", `
			local task = require("bazaar.task")
			local guard <close> = setmetatable({}, {
				__close = function() testHost.markClosed() end
			})
			task.fork(function()
				testHost.signalReady()
			end)
			task.wait({})
		`)
		fn, _ := s.Load(ch)
		_ = l.Dispatch(fn, nil, nil)
	})

	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for suspended task")
	}
	l.Terminate()
	if closedCount.Load() != 1 {
		t.Fatalf("expected <close> metamethod to run once on Terminate, got %d", closedCount.Load())
	}
}

func TestConvertCyclicTableRejected(t *testing.T) {
	s := moelua.New(moelua.WithLibs(moelua.LibSafe))
	defer s.Close()
	ch, err := moelua.Compile("=cycle", `local t = {}; t.self = t; return t`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	fn, err := s.Load(ch)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	v, err := s.Call1(fn)
	if err != nil {
		t.Fatalf("Call1: %v", err)
	}
	if _, err := ToGo(s, v); err == nil || !strings.Contains(err.Error(), "cyclic") {
		t.Fatalf("expected cyclic table error, got %v", err)
	}
}

func TestMemoryLimitWrapsErrMemoryLimit(t *testing.T) {
	loop := newTestLoopWithStateOpts(t, Options{}, moelua.WithLibs(moelua.LibSafe), moelua.WithMemoryLimit(1<<20))
	if err := loop.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err := runLuaTask(t, loop, `
		local s = "x"
		for i = 1, 30 do
			s = s .. s
		end
		return #s
	`)
	if err == nil || !errors.Is(err, ErrMemoryLimit) {
		t.Fatalf("expected ErrMemoryLimit, got %v", err)
	}
}

func TestSchedulerYieldLoopDoesNotStarveAsyncIO(t *testing.T) {
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)

	s := l.State()
	hostTbl := s.TableOf(s.GetGlobal("testHost"))
	if err := l.SetSimpleAsyncMethod(hostTbl, "delaySignal", "testHost.delaySignal", func(_ *moelua.State, _ []moelua.Value) (int64, error) {
		opID, resolve := l.NewAsyncOp()
		go func() {
			time.Sleep(25 * time.Millisecond)
			ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
				return moelua.Bool(true), nil
			})
		}()
		return opID, nil
	}); err != nil {
		t.Fatalf("SetSimpleAsyncMethod: %v", err)
	}
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	val, err := runLuaTask(t, l, `
		local task = require("bazaar.task")
		local done = false
		local yields = 0
		task.fork(function()
			done = testHost.delaySignal()
		end)
		while not done do
			yields = yields + 1
			task.yield()
		end
		return yields
	`)
	if err != nil {
		t.Fatalf("yield loop failed: %v", err)
	}
	if n, ok := val.(int64); !ok || n < 1 {
		t.Fatalf("expected positive yield count before async IO completed, got %#v", val)
	}
}

func TestSchedulerToBeClosedInfiniteLoopBounded(t *testing.T) {
	l := newTestLoop(t, Options{CloseTimeout: 100 * time.Millisecond})
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	ready := make(chan struct{})
	_ = l.RunOnLoop(func(s *moelua.State) {
		signalReady, _ := s.TryNewFunc1("signalReady", func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			close(ready)
			return moelua.Nil(), nil
		})
		_ = s.TableOf(s.GetGlobal("testHost")).SetString("signalReady", signalReady)
		ch, _ := moelua.Compile("=hang_tbc", `
			local task = require("bazaar.task")
			local guard <close> = setmetatable({}, {
				__close = function()
					while true do end
				end
			})
			task.fork(function() testHost.signalReady() end)
			task.wait({})
		`)
		fn, _ := s.Load(ch)
		_ = l.Dispatch(fn, nil, nil)
	})
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for task suspension")
	}

	start := time.Now()
	l.Terminate()
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Terminate was not bounded by CloseTimeout: %v", elapsed)
	}
}

func TestSchedulerDrainsModuleScopeTasksOnStart(t *testing.T) {
	l := newTestLoop(t, Options{})

	ran := make(chan string, 1)
	signalRan, err := l.State().TryNewFunc1("signalRan", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		msg, _ := s.ToString(Arg(args, 0))
		select {
		case ran <- msg:
		default:
		}
		return moelua.Nil(), nil
	})
	if err != nil {
		t.Fatalf("TryNewFunc1: %v", err)
	}
	if err := l.State().TableOf(l.State().GetGlobal("testHost")).SetString("signalRan", signalRan); err != nil {
		t.Fatalf("set signalRan: %v", err)
	}

	// Simulate top-level plugin module evaluation queuing a task before Loop.Start().
	ch, err := moelua.Compile("=module_scope", `
		local task = require("bazaar.task")
		task.fork(function()
			task.yield()
			testHost.signalRan("booted")
		end)
	`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	fn, err := l.State().Load(ch)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, err := l.State().Call(fn); err != nil {
		t.Fatalf("module eval: %v", err)
	}

	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Do NOT dispatch any call — the module-scope task must run immediately on Start().
	select {
	case got := <-ran:
		if got != "booted" {
			t.Fatalf("unexpected signal value %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("module-scope task.fork did not run after Loop.Start()")
	}
}

func TestSchedulerCanceledChannelWaitersDoNotLoseOrInjectMessages(t *testing.T) {
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)

	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	dispatchCall := func(ctx context.Context, code string) (any, error) {
		type res struct {
			v   any
			err error
		}
		ch := make(chan res, 1)
		ok := l.RunOnLoop(func(s *moelua.State) {
			chunk, err := moelua.Compile("=chan_cancel", code)
			if err != nil {
				ch <- res{err: err}
				return
			}
			fn, err := s.Load(chunk)
			if err != nil {
				ch <- res{err: err}
				return
			}
			if err := l.DispatchWithContext(ctx, fn, nil, func(v any, err error) {
				ch <- res{v: v, err: err}
			}); err != nil {
				ch <- res{err: err}
			}
		})
		if !ok {
			t.Fatal("loop closed")
		}
		select {
		case r := <-ch:
			return r.v, r.err
		case <-time.After(3 * time.Second):
			t.Fatal("dispatchCall timed out")
			return nil, nil
		}
	}

	// Create a retained capacity-1 channel on _G.
	if _, err := dispatchCall(t.Context(), `
		local task = require("bazaar.task")
		_G.testCh = task.channel(1)
	`); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	// Part 1: Canceled blocked receiver must not silently swallow a subsequent send.
	recvCtx, recvCancel := context.WithCancel(t.Context())
	recvDone := make(chan error, 1)
	go func() {
		_, err := dispatchCall(recvCtx, `return _G.testCh:recv()`)
		recvDone <- err
	}()
	time.Sleep(40 * time.Millisecond)
	recvCancel()
	if err := <-recvDone; err == nil {
		t.Fatal("expected canceled recv call to return an error")
	}
	// Allow cancel_call to run on the scheduler loop before sending.
	got, err := dispatchCall(t.Context(), `
		assert(_G.testCh:try_send("preserved") == true)
		local v, ok = _G.testCh:recv()
		assert(ok == true)
		return v
	`)
	if err != nil {
		t.Fatalf("send/recv after canceled receiver failed: %v", err)
	}
	if got != "preserved" {
		t.Fatalf("expected 'preserved' to reach live receiver, got %#v", got)
	}

	// Part 2: Canceled blocked sender must not inject its abandoned value on a later recv.
	if _, err := dispatchCall(t.Context(), `assert(_G.testCh:try_send("first") == true)`); err != nil {
		t.Fatalf("seed channel: %v", err)
	}
	sendCtx, sendCancel := context.WithCancel(t.Context())
	sendDone := make(chan error, 1)
	go func() {
		_, err := dispatchCall(sendCtx, `return _G.testCh:send("abandoned")`)
		sendDone <- err
	}()
	time.Sleep(40 * time.Millisecond)
	sendCancel()
	if err := <-sendDone; err == nil {
		t.Fatal("expected canceled blocked send call to return an error")
	}
	got2, err := dispatchCall(t.Context(), `
		local v1, ok1 = _G.testCh:try_recv()
		assert(ok1 == true and v1 == "first")
		local v2, ok2 = _G.testCh:try_recv()
		return { ok2 = ok2, v2 = v2 }
	`)
	if err != nil {
		t.Fatalf("drain after canceled sender failed: %v", err)
	}
	m := got2.(map[string]any)
	if m["ok2"] != false {
		t.Fatalf("expected canceled sender value to be discarded, got %+v", m)
	}
}

func TestDispatchWithContextPreservesValuesAndLoopCancel(t *testing.T) {
	type ctxKey struct{}
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	var gotSyncVal string
	var gotAsyncVal string
	asyncStarted := make(chan struct{})
	asyncCtxDone := make(chan error, 1)

	setupDone := make(chan error, 1)
	ok := l.RunOnLoop(func(s *moelua.State) {
		tbl, err := s.TryNewTable(0, 2)
		if err != nil {
			setupDone <- err
			return
		}
		fn, err := s.TryNewFunc1("ctxtest.syncVal", func(cs *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			v, _ := l.CurrentCallContext().Value(ctxKey{}).(string)
			gotSyncVal = v
			return cs.TryString(v)
		})
		if err != nil {
			setupDone <- err
			return
		}
		if err := tbl.SetString("syncVal", fn); err != nil {
			setupDone <- err
			return
		}
		if err := l.SetSimpleAsyncMethod(tbl, "blockAsync", "ctxtest.blockAsync", func(_ *moelua.State, _ []moelua.Value) (int64, error) {
			cctx := l.CurrentCallContext()
			gotAsyncVal, _ = cctx.Value(ctxKey{}).(string)
			opID, resolve := l.NewAsyncOp()
			go func() {
				close(asyncStarted)
				<-cctx.Done()
				asyncCtxDone <- cctx.Err()
				ResolveErr(resolve, cctx.Err())
			}()
			return opID, nil
		}); err != nil {
			setupDone <- err
			return
		}
		s.SetGlobal("ctxtest", tbl.Value())
		setupDone <- nil
	})
	if !ok {
		t.Fatal("loop closed")
	}
	if err := <-setupDone; err != nil {
		t.Fatalf("setup ctxtest: %v", err)
	}

	reqCtx := context.WithValue(t.Context(), ctxKey{}, "tenant-alpha")
	doneCh := make(chan any, 1)
	errCh := make(chan error, 1)
	l.RunOnLoop(func(s *moelua.State) {
		chunk, err := moelua.Compile("=ctx_sync", "return ctxtest.syncVal()")
		if err != nil {
			errCh <- err
			return
		}
		fn, err := s.Load(chunk)
		if err != nil {
			errCh <- err
			return
		}
		if err := l.DispatchWithContext(reqCtx, fn, nil, func(v any, err error) {
			if err != nil {
				errCh <- err
				return
			}
			doneCh <- v
		}); err != nil {
			errCh <- err
		}
	})
	select {
	case err := <-errCh:
		t.Fatalf("syncVal failed: %v", err)
	case v := <-doneCh:
		if v != "tenant-alpha" || gotSyncVal != "tenant-alpha" {
			t.Fatalf("expected tenant-alpha preserved in CurrentCallContext, got v=%#v sync=%q", v, gotSyncVal)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for syncVal")
	}

	// Verify async op receives request context value AND cancels when the loop shuts down.
	l.RunOnLoop(func(s *moelua.State) {
		chunk, err := moelua.Compile("=ctx_async", "return ctxtest.blockAsync()")
		if err != nil {
			return
		}
		fn, err := s.Load(chunk)
		if err != nil {
			return
		}
		_ = l.DispatchWithContext(reqCtx, fn, nil, nil)
	})
	select {
	case <-asyncStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async op to start")
	}
	if gotAsyncVal != "tenant-alpha" {
		t.Fatalf("expected tenant-alpha in async CurrentCallContext, got %q", gotAsyncVal)
	}
	l.Terminate()
	select {
	case err := <-asyncCtxDone:
		if err == nil {
			t.Fatal("expected async callCtx to cancel on loop shutdown")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async callCtx cancellation on loop shutdown")
	}
}

func TestDispatchWithContextPropagatesToParallelAndForkedTasks(t *testing.T) {
	type ctxKey struct{}
	l := newTestLoop(t, Options{})
	t.Cleanup(l.Terminate)
	if err := l.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	bgDoneCh := make(chan string, 1)
	bgStartedCh := make(chan struct{})
	bgReleaseCh := make(chan struct{})
	cancelChildStarted := make(chan struct{})
	cancelChildDone := make(chan error, 1)

	setupDone := make(chan error, 1)
	if !l.RunOnLoop(func(s *moelua.State) {
		tbl, err := s.TryNewTable(0, 4)
		if err != nil {
			setupDone <- err
			return
		}
		syncFn, err := s.TryNewFunc1("ctxpar.syncVal", func(cs *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			v, _ := l.CurrentCallContext().Value(ctxKey{}).(string)
			return cs.TryString(v)
		})
		if err != nil {
			setupDone <- err
			return
		}
		if err := tbl.SetString("syncVal", syncFn); err != nil {
			setupDone <- err
			return
		}
		if err := l.SetSimpleAsyncMethod(tbl, "asyncVal", "ctxpar.asyncVal", func(cs *moelua.State, args []moelua.Value) (int64, error) {
			label, _ := ArgString(cs, args, 0)
			cctx := l.CurrentCallContext()
			tenant, _ := cctx.Value(ctxKey{}).(string)
			opID, resolve := l.NewAsyncOp()
			go func() {
				time.Sleep(15 * time.Millisecond)
				if err := cctx.Err(); err != nil {
					ResolveErr(resolve, err)
					return
				}
				ResolveValue(resolve, func(st *moelua.State) (moelua.Value, error) {
					return st.TryString(tenant + ":" + label)
				})
			}()
			return opID, nil
		}); err != nil {
			setupDone <- err
			return
		}
		if err := l.SetSimpleAsyncMethod(tbl, "awaitReleaseAndRead", "ctxpar.awaitReleaseAndRead", func(_ *moelua.State, _ []moelua.Value) (int64, error) {
			cctx := l.CurrentCallContext()
			tenant, _ := cctx.Value(ctxKey{}).(string)
			opID, resolve := l.NewAsyncOp()
			go func() {
				close(bgStartedCh)
				select {
				case <-cctx.Done():
					ResolveErr(resolve, cctx.Err())
				case <-bgReleaseCh:
					if err := cctx.Err(); err != nil {
						ResolveErr(resolve, err)
						return
					}
					ResolveValue(resolve, func(st *moelua.State) (moelua.Value, error) {
						return st.TryString(tenant)
					})
				}
			}()
			return opID, nil
		}); err != nil {
			setupDone <- err
			return
		}
		reportBgFn, err := s.TryNewFunc1("ctxpar.reportBg", func(cs *moelua.State, args []moelua.Value) (moelua.Value, error) {
			inFlightTenant, _ := ArgString(cs, args, 0)
			cctx := l.CurrentCallContext()
			afterTenant, _ := cctx.Value(ctxKey{}).(string)
			if err := cctx.Err(); err != nil {
				bgDoneCh <- "ERR:" + err.Error()
			} else {
				bgDoneCh <- inFlightTenant + "|" + afterTenant
			}
			return moelua.Nil(), nil
		})
		if err != nil {
			setupDone <- err
			return
		}
		if err := tbl.SetString("reportBg", reportBgFn); err != nil {
			setupDone <- err
			return
		}
		if err := l.SetSimpleAsyncMethod(tbl, "blockUntilCanceled", "ctxpar.blockUntilCanceled", func(_ *moelua.State, _ []moelua.Value) (int64, error) {
			cctx := l.CurrentCallContext()
			opID, resolve := l.NewAsyncOp()
			go func() {
				close(cancelChildStarted)
				<-cctx.Done()
				cancelChildDone <- cctx.Err()
				ResolveErr(resolve, cctx.Err())
			}()
			return opID, nil
		}); err != nil {
			setupDone <- err
			return
		}
		s.SetGlobal("ctxpar", tbl.Value())
		setupDone <- nil
	}) {
		t.Fatal("loop closed")
	}
	if err := <-setupDone; err != nil {
		t.Fatalf("setup ctxpar: %v", err)
	}

	dispatch := func(ctx context.Context, code string) (any, error) {
		type res struct {
			v   any
			err error
		}
		ch := make(chan res, 1)
		if !l.RunOnLoop(func(s *moelua.State) {
			chunk, err := moelua.Compile("=ctxpar", code)
			if err != nil {
				ch <- res{err: err}
				return
			}
			fn, err := s.Load(chunk)
			if err != nil {
				ch <- res{err: err}
				return
			}
			if err := l.DispatchWithContext(ctx, fn, nil, func(v any, err error) {
				ch <- res{v: v, err: err}
			}); err != nil {
				ch <- res{err: err}
			}
		}) {
			t.Fatal("loop closed")
		}
		select {
		case r := <-ch:
			return r.v, r.err
		case <-time.After(3 * time.Second):
			t.Fatal("dispatch timed out")
			return nil, nil
		}
	}

	// 1. task.parallel + nested task.fork inherit parent request context across yields.
	alphaCtx := context.WithValue(t.Context(), ctxKey{}, "tenant-alpha")
	got, err := dispatch(alphaCtx, `
		local task = require("bazaar.task")
		local out = {}
		local jobs = {
			{ function()
				local first = ctxpar.asyncVal("j1")
				local afterYield = ctxpar.syncVal()
				return first .. "|" .. afterYield
			end },
			{ function()
				local tok = {}
				task.fork(function()
					local nested = ctxpar.asyncVal("nested")
					task.wakeup(tok, nested)
				end)
				return task.wait(tok)
			end },
		}
		for _, resp in task.parallel(jobs) do
			if resp.error then resp:rethrow() end
			out[#out + 1] = resp[1]
		end
		table.sort(out)
		return out
	`)
	if err != nil {
		t.Fatalf("parallel dispatch failed: %v", err)
	}
	slice, ok := got.([]any)
	if !ok || len(slice) != 2 || slice[0] != "tenant-alpha:j1|tenant-alpha" || slice[1] != "tenant-alpha:nested" {
		t.Fatalf("expected parallel/nested child tasks to inherit tenant-alpha, got %#v", got)
	}

	// 2. Pooled coroutine reuse after routed parallel/fork work must NOT leak stale context.
	unrouted, err := dispatch(t.Context(), `
		local task = require("bazaar.task")
		local out = {}
		for _, resp in task.parallel({
			{ function() return ctxpar.syncVal() end },
			{ function() return ctxpar.asyncVal("u") end },
		}) do
			if resp.error then resp:rethrow() end
			out[#out + 1] = resp[1]
		end
		table.sort(out)
		return out
	`)
	if err != nil {
		t.Fatalf("unrouted parallel dispatch failed: %v", err)
	}
	unroutedSlice, ok := unrouted.([]any)
	if !ok || len(unroutedSlice) != 2 || unroutedSlice[0] != "" || unroutedSlice[1] != ":u" {
		t.Fatalf("expected pooled coroutines to drop prior tenant context, got %#v", unrouted)
	}

	// 3. Fire-and-forget task.fork whose context-aware async op ALREADY STARTED before
	// the parent yields back and completes normally must NOT have its in-flight context
	// canceled when the parent returns or the caller cancels reqCtx.
	bgParentCtx, bgParentCancel := context.WithCancel(context.WithValue(t.Context(), ctxKey{}, "tenant-bg"))
	bgAck, err := dispatch(bgParentCtx, `
		local task = require("bazaar.task")
		task.fork(function()
			local ok, res = pcall(ctxpar.awaitReleaseAndRead)
			if not ok then
				ctxpar.reportBg("INFLIGHT_ERR:" .. tostring(res))
				return
			end
			ctxpar.reportBg(res)
		end)
		-- Yield so the child coroutine starts awaitReleaseAndRead() BEFORE parent returns.
		task.yield()
		return "accepted"
	`)
	if err != nil || bgAck != "accepted" {
		t.Fatalf("bg fork parent failed: val=%#v err=%v", bgAck, err)
	}
	select {
	case <-bgStartedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for forked child async op to start")
	}
	bgParentCancel()
	close(bgReleaseCh)
	select {
	case gotBg := <-bgDoneCh:
		if gotBg != "tenant-bg|tenant-bg" {
			t.Fatalf("expected already-in-flight forked op to survive parent completion & preserve tenant-bg, got %q", gotBg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for outliving forked task")
	}

	// 4. Parent cancellation propagates to in-flight task.parallel children.
	cancelCtx, cancelFn := context.WithCancel(context.WithValue(t.Context(), ctxKey{}, "tenant-cancel"))
	parentErrCh := make(chan error, 1)
	go func() {
		_, callErr := dispatch(cancelCtx, `
			local task = require("bazaar.task")
			for _, resp in task.parallel({
				{ function() return ctxpar.blockUntilCanceled() end },
			}) do
				if resp.error then resp:rethrow() end
			end
		`)
		parentErrCh <- callErr
	}()
	select {
	case <-cancelChildStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for parallel child to start")
	}
	cancelFn()
	select {
	case childErr := <-cancelChildDone:
		if !errors.Is(childErr, context.Canceled) {
			t.Fatalf("expected parallel child context.Canceled, got %v", childErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for parallel child cancellation")
	}
	select {
	case pErr := <-parentErrCh:
		if pErr == nil {
			t.Fatal("expected canceled parent dispatch to return error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for canceled parent return")
	}

	// Verify zero leaked entries in l.callCtxs once all children finish.
	deadline := time.Now().Add(2 * time.Second)
	for {
		remainingCh := make(chan int, 1)
		l.RunOnLoop(func(_ *moelua.State) {
			remainingCh <- len(l.callCtxs)
		})
		if rem := <-remainingCh; rem == 0 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("expected l.callCtxs to drain to 0 after all tasks complete, got %d", rem)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type testActorSvc struct {
	stateOpts    []moelua.Option
	opts         Options
	initTestHost bool
	autoStart    bool
	onReady      func(*Loop)
	state        *moelua.State
	loop         *Loop
	closeOnce    sync.Once
}

func (s *testActorSvc) Init(actor *spnrt.Actor, _ string) error {
	stateOpts := s.stateOpts
	if len(stateOpts) == 0 {
		stateOpts = []moelua.Option{moelua.WithLibs(moelua.LibSafe | moelua.LibPackageSafe), moelua.WithJIT()}
	}
	st := moelua.New(stateOpts...)
	s.state = st
	loop, err := New(actor, st, s.opts)
	if err != nil {
		return err
	}
	if err := loop.RegisterTaskModule(); err != nil {
		return err
	}
	if s.initTestHost {
		testTbl, err := st.TryNewTable(0, 4)
		if err != nil {
			return err
		}
		pin := st.Pin(testTbl.Value())
		err = st.TrySetGlobal("testHost", testTbl.Value())
		pin.Release()
		if err != nil {
			return err
		}
	}
	s.loop = loop
	if s.autoStart {
		if err := loop.Start(); err != nil {
			return err
		}
	}
	if s.onReady != nil {
		s.onReady(loop)
	}
	return nil
}

func (s *testActorSvc) Dispatch(_ *spnrt.Actor, msg *spnrt.Message) error {
	if s.loop == nil || s.state == nil {
		return nil
	}
	return s.loop.DispatchActorMessage(s.state, msg)
}

func (s *testActorSvc) Signal(actor *spnrt.Actor, sig int) {
	if sig == 0 {
		actor.InterruptFlag().Store(true)
	}
}

func (s *testActorSvc) Close(_ *spnrt.Actor) {
	s.closeOnce.Do(func() {
		if s.loop != nil {
			s.loop.CloseOnActor(s.state)
		} else if s.state != nil {
			s.state.Close()
		}
		s.state = nil
	})
}

func TestActorLoopLifecycleAndAsyncOps(t *testing.T) {
	var (
		loopPtr   atomic.Pointer[Loop]
		idleCount atomic.Int32
		wakeCount atomic.Int32
		closedLua atomic.Bool
	)
	idleCh := make(chan struct{}, 4)

	c := contrib.New("luatask_test", contrib.WithService("luatask_test", func() spnrt.ServiceHandler {
		return &testActorSvc{
			autoStart: true,
			opts: Options{
				OnIdle: func() {
					idleCount.Add(1)
					select {
					case idleCh <- struct{}{}:
					default:
					}
				},
				OnWake: func() error {
					wakeCount.Add(1)
					return nil
				},
			},
			onReady: func(l *Loop) {
				loopPtr.Store(l)
			},
		}
	}))

	sn, err := spacenet.New(
		spacenet.WithDisableOSFS(),
		spacenet.WithLogOutput(io.Discard),
		spacenet.WithThreads(2),
		spacenet.WithContrib(c),
	)
	if err != nil {
		t.Fatalf("spacenet.New: %v", err)
	}
	defer sn.Close()

	if _, err := sn.Launch("luatask_test", ""); err != nil {
		t.Fatalf("Launch: %v", err)
	}

	l := loopPtr.Load()
	if l == nil {
		t.Fatal("expected Loop initialized synchronously by Init")
	}

	// Wait for initial drain -> idle transition.
	select {
	case <-idleCh:
	case <-time.After(2 * time.Second):
		t.Fatal("actor loop did not enter initial idle state")
	}

	// Register an async op and a <close> probe, dispatch a coroutine, and verify wake + idle + <close>.
	resCh := make(chan any, 1)
	errCh := make(chan error, 1)
	if !l.RunOnLoop(func(s *moelua.State) {
		asyncEcho, err := l.AsyncFunc("async_echo", func(_ *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
			in, err := ArgString(s, args, 0)
			if err != nil {
				return 0, nil, err
			}
			opID, resolve := l.NewAsyncOp()
			go func() {
				time.Sleep(15 * time.Millisecond)
				ResolveValue(resolve, func(st *moelua.State) (moelua.Value, error) {
					return st.TryString("echo:" + in)
				})
			}()
			return opID, nil, nil
		})
		if err != nil {
			errCh <- err
			return
		}
		if err := s.TrySetGlobal("asyncEcho", asyncEcho); err != nil {
			errCh <- err
			return
		}
		markClosed, err := s.TryNewFunc1("markClosed", func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			closedLua.Store(true)
			return moelua.Nil(), nil
		})
		if err != nil {
			errCh <- err
			return
		}
		if err := s.TrySetGlobal("markClosed", markClosed); err != nil {
			errCh <- err
			return
		}
		ch, err := moelua.Compile("=actor_test", `
			local task = require("bazaar.task")
			local ch = task.channel(1)
			task.fork(function()
				local guard <close> = setmetatable({}, { __close = function() markClosed() end })
				ch:recv()
			end)
			return asyncEcho("spacenet")
		`)
		if err != nil {
			errCh <- err
			return
		}
		fn, err := s.Load(ch)
		if err != nil {
			errCh <- err
			return
		}
		if err := l.Dispatch(fn, nil, func(val any, callErr error) {
			if callErr != nil {
				errCh <- callErr
				return
			}
			resCh <- val
		}); err != nil {
			errCh <- err
		}
	}) {
		t.Fatal("RunOnLoop returned false")
	}

	select {
	case err := <-errCh:
		t.Fatalf("actor dispatch failed: %v", err)
	case val := <-resCh:
		if val != "echo:spacenet" {
			t.Fatalf("unexpected async result: %#v", val)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("actor async dispatch timed out")
	}

	if wakeCount.Load() == 0 {
		t.Fatal("expected OnWake to fire after idle")
	}

	l.Terminate()
	if !closedLua.Load() {
		t.Fatal("expected <close> metamethod to run during SpaceNet actor Terminate")
	}
}
