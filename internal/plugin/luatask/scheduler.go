package luatask

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	spnrt "github.com/yuchanns/spacenet/runtime"
)

const (
	defaultCloseTimeout = 2 * time.Second

	loopInit        uint32 = 0
	loopStarted     uint32 = 1
	loopTerminating uint32 = 2
	loopClosed      uint32 = 3
)

//go:embed lua/scheduler.lua
var schedulerLuaSrc string

var (
	// ErrLoopClosed is returned when posting work to a terminated Scheduler.
	ErrLoopClosed = errors.New("luatask: scheduler is closed")
	// ErrMemoryLimit wraps Lua "not enough memory" allocation failures.
	ErrMemoryLimit = errors.New("luatask: memory limit exceeded")
)

var (
	schedulerChunkOnce sync.Once
	schedulerChunk     *moelua.Chunk
	schedulerChunkErr  error
)

func getSchedulerChunk() (*moelua.Chunk, error) {
	schedulerChunkOnce.Do(func() {
		schedulerChunk, schedulerChunkErr = moelua.Compile("@internal/plugin/luatask/lua/scheduler.lua", schedulerLuaSrc)
	})
	return schedulerChunk, schedulerChunkErr
}

// WrapError normalizes moelua runtime errors (such as "not enough memory") into typed sentinels.
func WrapError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrMemoryLimit) {
		return err
	}
	if strings.Contains(err.Error(), "not enough memory") {
		return fmt.Errorf("%w: %v", ErrMemoryLimit, err)
	}
	return err
}

// Stats captures a point-in-time snapshot of the Lua State's resource usage.
type Stats struct {
	MemoryUsage int64
}

// Options configures a single-owner Lua coroutine Scheduler.
type Options struct {
	Context      context.Context
	CloseTimeout time.Duration
	OnError      func(error)
	OnIdle       func()
	OnWake       func() error
	OnClose      func(*moelua.State)
}

// AsyncResolver settles an asynchronous Go operation on the scheduler goroutine.
// build runs exclusively on the scheduler goroutine and returns one or more Lua Values
// (supporting idiomatic Lua multi-returns such as `data, kind` or `nil, "closed", code, reason`).
type AsyncResolver func(build func(*moelua.State) ([]moelua.Value, error))

// ResolveValue settles an AsyncResolver with a single Lua Value.
func ResolveValue(resolve AsyncResolver, build func(*moelua.State) (moelua.Value, error)) {
	resolve(func(s *moelua.State) ([]moelua.Value, error) {
		v, err := build(s)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{v}, nil
	})
}

// ResolveErr settles an AsyncResolver with an error (raised inside Lua).
func ResolveErr(resolve AsyncResolver, err error) {
	resolve(func(*moelua.State) ([]moelua.Value, error) {
		return nil, err
	})
}

// ResolveNil settles an AsyncResolver with no error and nil return value.
func ResolveNil(resolve AsyncResolver) {
	resolve(func(*moelua.State) ([]moelua.Value, error) {
		return nil, nil
	})
}

// AsyncStartFunc starts a non-blocking Go host operation on the scheduler goroutine.
// Return:
//   - (opID > 0, nil, nil): suspend calling Lua coroutine until AsyncResolver settles opID.
//   - (0, immediateVals, nil): return immediateVals to Lua synchronously without yielding.
//   - (_, _, err != nil): raise err immediately inside Lua without yielding.
type AsyncStartFunc func(s *moelua.State, args []moelua.Value) (opID int64, immediate []moelua.Value, err error)

// inheritedCallContext preserves request context values (such as tenant route metadata)
// for forked child tasks that outlive a normally completed parent call, while bounding
// their cancellation lifetime to the loop context.
type inheritedCallContext struct {
	loopCtx context.Context
	valCtx  context.Context
}

func (c inheritedCallContext) Deadline() (time.Time, bool) { return c.loopCtx.Deadline() }
func (c inheritedCallContext) Done() <-chan struct{}       { return c.loopCtx.Done() }
func (c inheritedCallContext) Err() error                  { return c.loopCtx.Err() }
func (c inheritedCallContext) Value(key any) any {
	if c.valCtx != nil {
		if v := c.valCtx.Value(key); v != nil {
			return v
		}
	}
	return c.loopCtx.Value(key)
}

type callContextState struct {
	mu          sync.Mutex
	reqCtx      context.Context
	loopCtx     context.Context
	rootCtx     context.Context
	canceled    bool
	detached    bool
	childCtx    context.Context
	childCancel context.CancelFunc
}

func (st *callContextState) childContext() context.Context {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.childCtx == nil {
		cctx, cancel := context.WithCancel(inheritedCallContext{
			loopCtx: st.loopCtx,
			valCtx:  st.reqCtx,
		})
		if st.canceled {
			cancel()
		}
		st.childCtx = cctx
		st.childCancel = cancel
	}
	return st.childCtx
}

func (st *callContextState) cancelChild() {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.detached {
		return
	}
	st.canceled = true
	if st.childCancel != nil {
		st.childCancel()
	}
}

func (st *callContextState) detach() {
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.canceled {
		st.detached = true
	}
}

func (st *callContextState) release() {
	st.mu.Lock()
	cancel := st.childCancel
	st.childCancel = nil
	st.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Loop owns a single *moelua.State hosted on a SpaceNet Actor on the shared worker
// pool and delegates cooperative coroutine scheduling to the embedded scheduler.lua runtime.
type Loop struct {
	state        *moelua.State
	actor        *spnrt.Actor
	stopActorCtx func() bool
	ctx          context.Context
	cancel       context.CancelFunc
	closeTimeout time.Duration

	onError func(error)
	onIdle  func()
	onWake  func() error
	onClose func(*moelua.State)

	// Pinned handles into the embedded scheduler.lua control table.
	ctrlPin       *moelua.Handle
	dispatchFn    moelua.Value
	resumeOpFn    moelua.Value
	drainFn       moelua.Value
	cancelCallFn  moelua.Value
	makeAsyncFn   moelua.Value
	bindTimersFn  moelua.Value
	closeSchedFn  moelua.Value
	taskNamespace moelua.Value

	// Scheduler-owner-only state (never accessed concurrently).
	nextOpID      int64
	nextCallID    int64
	nextHookID    int64
	activeCallID  int64
	activeIsChild bool
	calls         map[int64]func(val any, err error)
	callCtxs      map[int64]*callContextState
	callCleanups  map[int64]func()
	callOnCancels map[int64]map[int64]func()
	drainPending  bool

	// Lock-free cross-goroutine lifecycle and mailbox counters.
	lifecycle    atomic.Uint32 // loopInit -> loopStarted -> loopTerminating -> loopClosed
	pendingPosts atomic.Int64
	wasIdle      atomic.Bool
	doneCh       chan struct{}
	cleanupOnce  sync.Once

	interruptCause atomic.Value
}

// New initializes a SpaceNet-backed Loop bound to actor and its moelua.State.
// Callbacks posted via Post execute on SpaceNet's bounded worker pool via
// DispatchActorMessage with zero per-plugin background goroutines or mutexes.
func New(actor *spnrt.Actor, state *moelua.State, opts Options) (*Loop, error) {
	if actor == nil {
		return nil, errors.New("luatask: nil spacenet actor")
	}
	if state == nil {
		return nil, errors.New("luatask: nil moelua.State")
	}
	parent := opts.Context
	if parent == nil {
		parent = context.Background()
	}
	loopCtx, cancel := context.WithCancel(parent)
	var stopActorCtx func() bool
	if actor.Context() != nil {
		stopActorCtx = context.AfterFunc(actor.Context(), cancel)
	}

	ch, err := getSchedulerChunk()
	if err != nil {
		if stopActorCtx != nil {
			stopActorCtx()
		}
		cancel()
		return nil, fmt.Errorf("luatask: compile scheduler.lua: %w", err)
	}

	closeTimeout := opts.CloseTimeout
	if closeTimeout <= 0 {
		closeTimeout = defaultCloseTimeout
	}

	l := &Loop{
		state:        state,
		actor:        actor,
		stopActorCtx: stopActorCtx,
		ctx:          loopCtx,
		cancel:       cancel,
		closeTimeout: closeTimeout,
		onError:      opts.OnError,
		onIdle:       opts.OnIdle,
		onWake:       opts.OnWake,
		onClose:      opts.OnClose,
		calls:         make(map[int64]func(any, error)),
		callCtxs:      make(map[int64]*callContextState),
		callCleanups:  make(map[int64]func()),
		callOnCancels: make(map[int64]map[int64]func()),
		doneCh:        make(chan struct{}),
	}

	failInit := func(wrapErr error) (*Loop, error) {
		if stopActorCtx != nil {
			stopActorCtx()
		}
		cancel()
		return nil, wrapErr
	}

	goFinishCall, err := state.TryNewFunc1("luatask.finish_call", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		cidVal := Arg(args, 0)
		if !cidVal.IsInt() {
			return moelua.Nil(), nil
		}
		cid := cidVal.Int()
		cb, ok := l.calls[cid]
		if !ok {
			return moelua.Nil(), nil
		}
		callOK := Arg(args, 1).IsTrue()
		keepCtx := Arg(args, 2).IsTrue()
		st := l.callCtxs[cid]
		delete(l.calls, cid)
		if keepCtx && callOK && st != nil && st.reqCtx != nil && st.reqCtx.Err() == nil {
			// Detach surviving child tasks before stopping stopWatch/canceling rootCtx so
			// already-in-flight child ops keep running with request values intact.
			st.detach()
		}
		if cleanup, cok := l.callCleanups[cid]; cok {
			delete(l.callCleanups, cid)
			cleanup()
		}
		if !callOK {
			l.runCallCancelHooks(cid)
		} else {
			delete(l.callOnCancels, cid)
		}
		if !keepCtx {
			delete(l.callCtxs, cid)
			if st != nil {
				st.release()
			}
		} else if !callOK && st != nil {
			st.cancelChild()
		}

		if !callOK {
			msg := "luatask: task failed"
			if ev := Arg(args, 3); !ev.IsNil() {
				msg = s.FormatValue(ev)
			}
			cb(nil, WrapError(errors.New(msg)))
			return moelua.Nil(), nil
		}
		resVal := Arg(args, 3)
		goRes, convErr := ToGo(s, resVal)
		if convErr != nil {
			cb(nil, WrapError(convErr))
			return moelua.Nil(), nil
		}
		cb(goRes, nil)
		return moelua.Nil(), nil
	})
	if err != nil {
		return failInit(fmt.Errorf("luatask: create finish_call: %w", WrapError(err)))
	}
	finishPin := state.Pin(goFinishCall)
	defer finishPin.Release()

	goReportErr, err := state.TryNewFunc1("luatask.report_error", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		msg := "luatask: unhandled task error"
		if ev := Arg(args, 0); !ev.IsNil() {
			msg = s.FormatValue(ev)
		}
		l.reportError(WrapError(errors.New(msg)))
		return moelua.Nil(), nil
	})
	if err != nil {
		return failInit(fmt.Errorf("luatask: create report_error: %w", WrapError(err)))
	}
	reportPin := state.Pin(goReportErr)
	defer reportPin.Release()

	goSetActiveCall, err := state.TryNewFunc1("luatask.set_active_call", func(_ *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if v := Arg(args, 0); v.IsInt() {
			l.activeCallID = v.Int()
			l.activeIsChild = Arg(args, 1).IsTrue()
		} else {
			l.activeCallID = 0
			l.activeIsChild = false
		}
		return moelua.Nil(), nil
	})
	if err != nil {
		return failInit(fmt.Errorf("luatask: create set_active_call: %w", WrapError(err)))
	}
	activePin := state.Pin(goSetActiveCall)
	defer activePin.Release()

	goReleaseCtx, err := state.TryNewFunc1("luatask.release_ctx", func(_ *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if v := Arg(args, 0); v.IsInt() {
			cid := v.Int()
			if _, active := l.calls[cid]; !active {
				if st, ok := l.callCtxs[cid]; ok {
					delete(l.callCtxs, cid)
					if st != nil {
						st.release()
					}
				}
			}
		}
		return moelua.Nil(), nil
	})
	if err != nil {
		return failInit(fmt.Errorf("luatask: create release_ctx: %w", WrapError(err)))
	}
	releaseCtxPin := state.Pin(goReleaseCtx)
	defer releaseCtxPin.Release()

	loader, err := state.Load(ch)
	if err != nil {
		return failInit(fmt.Errorf("luatask: load scheduler.lua: %w", WrapError(err)))
	}
	loaderPin := state.Pin(loader)
	defer loaderPin.Release()

	ctrlVal, err := state.Call1(loader, goFinishCall, goReportErr, goSetActiveCall, goReleaseCtx)
	if err != nil {
		return failInit(fmt.Errorf("luatask: init scheduler.lua: %w", WrapError(err)))
	}
	if !ctrlVal.IsTable() {
		return failInit(errors.New("luatask: scheduler.lua must return a control table"))
	}

	// Pinning the control table roots every function and table reachable from it.
	l.ctrlPin = state.Pin(ctrlVal)
	ctrlTbl := state.TableOf(ctrlVal)
	l.dispatchFn = ctrlTbl.GetString("dispatch")
	l.resumeOpFn = ctrlTbl.GetString("resume_op")
	l.drainFn = ctrlTbl.GetString("drain")
	l.cancelCallFn = ctrlTbl.GetString("cancel_call")
	l.makeAsyncFn = ctrlTbl.GetString("make_async")
	l.bindTimersFn = ctrlTbl.GetString("bind_timers")
	l.closeSchedFn = ctrlTbl.GetString("close")
	l.taskNamespace = ctrlTbl.GetString("task")

	return l, nil
}

// RegisterTaskModule registers the lazy "bazaar.task" module into package.preload.
func (l *Loop) RegisterTaskModule() error {
	return WrapError(l.state.Preload("bazaar.task", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		return []moelua.Value{l.taskNamespace}, nil
	}))
}

// BindTimers explicitly wires a timers table into the embedded Lua scheduler.
// When omitted, scheduler.lua lazily loads require("bazaar.timers") on first timer use.
func (l *Loop) BindTimers(timersTbl moelua.Value) error {
	_, err := l.state.Call(l.bindTimersFn, timersTbl)
	return WrapError(err)
}

// State returns the owned *moelua.State. Only call from the loop goroutine (or before Start).
func (l *Loop) State() *moelua.State {
	return l.state
}

// Context returns the loop's cancellation context (cancelled on Interrupt or Terminate).
func (l *Loop) Context() context.Context {
	return l.ctx
}

// Start binds l.ctx to the Lua state and enqueues the initial drain onto the SpaceNet actor mailbox.
func (l *Loop) Start() error {
	if !l.lifecycle.CompareAndSwap(loopInit, loopStarted) {
		if l.lifecycle.Load() >= loopTerminating {
			return ErrLoopClosed
		}
		return errors.New("luatask: already started")
	}
	l.state.SetContext(l.ctx)
	// Drain any tasks queued at module evaluation time before the loop goes idle.
	l.scheduleDrain()
	return nil
}

// DispatchActorMessage executes one mailbox callback posted to a SpaceNet-backed
// Loop on the SpaceNet worker goroutine.
func (l *Loop) DispatchActorMessage(s *moelua.State, msg *spnrt.Message) error {
	if msg == nil {
		return nil
	}
	fn, ok := msg.Payload.(func(*moelua.State))
	if !ok || fn == nil {
		return nil
	}
	if l.lifecycle.Load() >= loopTerminating {
		l.pendingPosts.Add(-1)
		return nil
	}
	if l.wasIdle.Swap(false) && l.onWake != nil {
		if err := l.onWake(); err != nil {
			l.reportError(err)
		}
	}
	fn(s)
	if l.pendingPosts.Add(-1) == 0 && l.lifecycle.Load() < loopTerminating {
		l.wasIdle.Store(true)
		if l.onIdle != nil {
			l.onIdle()
		}
	}
	return nil
}

// CloseOnActor runs scheduler teardown and closes the underlying *moelua.State
// before signaling doneCh during SpaceNet actor Close().
func (l *Loop) CloseOnActor(s *moelua.State) {
	l.cleanupWithState(s, true)
}

func (l *Loop) cleanupWithState(s *moelua.State, closeState bool) {
	l.cleanupOnce.Do(func() {
		defer close(l.doneCh)
		if l.stopActorCtx != nil {
			l.stopActorCtx()
		}
		l.lifecycle.Store(loopClosed)

		if s != nil {
			// Give Lua <close> metamethods a bounded grace period so clean resource teardown
			// can run after l.ctx cancellation without letting a runaway __close block Stop().
			closeCtx, closeCancel := context.WithTimeout(context.Background(), l.closeTimeout)
			s.SetContext(closeCtx)
			if !l.closeSchedFn.IsNil() {
				_, _ = s.Call(l.closeSchedFn)
			}
			closeCancel()
			s.SetContext(nil)
		}
		for cid, cb := range l.calls {
			delete(l.calls, cid)
			l.runCallCancelHooks(cid)
			if cleanup, cok := l.callCleanups[cid]; cok {
				delete(l.callCleanups, cid)
				cleanup()
			}
			cb(nil, ErrLoopClosed)
		}
		for cid := range l.callOnCancels {
			l.runCallCancelHooks(cid)
		}
		for _, st := range l.callCtxs {
			if st != nil {
				st.release()
			}
		}
		clear(l.callCtxs)

		if l.onClose != nil && s != nil {
			l.onClose(s)
		}
		if l.ctrlPin != nil {
			l.ctrlPin.Release()
			l.ctrlPin = nil
		}
		if closeState && s != nil {
			s.Close()
		}
	})
}

// Post enqueues fn onto the SpaceNet actor mailbox.
// Returns false if closed/terminating.
func (l *Loop) Post(fn func(*moelua.State)) bool {
	if fn == nil || l.lifecycle.Load() >= loopTerminating {
		return false
	}
	l.pendingPosts.Add(1)
	if l.lifecycle.Load() >= loopTerminating {
		l.pendingPosts.Add(-1)
		return false
	}
	if !l.actor.Node().PushTypedMessage(l.actor.Handle(), spnrt.Message{
		Type:    spnrt.PTypeClient,
		Payload: fn,
	}) {
		l.pendingPosts.Add(-1)
		return false
	}
	return true
}

// RunOnLoop schedules fn on the SpaceNet actor mailbox (alias of Post).
func (l *Loop) RunOnLoop(fn func(*moelua.State)) bool {
	return l.Post(fn)
}

// Interrupt cancels the loop context to halt runaway Lua execution.
func (l *Loop) Interrupt(cause any) {
	if cause != nil {
		l.interruptCause.Store(cause)
	}
	l.cancel()
	l.actor.InterruptFlag().Store(true)
	l.actor.Node().Kill(nil, l.actor.Handle())
}

// Terminate stops the scheduler, closes all active Lua coroutines (invoking <close> metamethods),
// closes the Lua State, and waits for SpaceNet actor teardown to complete.
func (l *Loop) Terminate() {
	for {
		cur := l.lifecycle.Load()
		if cur >= loopTerminating || l.lifecycle.CompareAndSwap(cur, loopTerminating) {
			break
		}
	}
	l.cancel()
	l.actor.InterruptFlag().Store(true)
	l.actor.Node().Kill(nil, l.actor.Handle())
	<-l.doneCh
}

// Stop terminates the loop and waits for SpaceNet actor teardown to complete.
func (l *Loop) Stop() error {
	l.Terminate()
	return nil
}

// AsyncFunc builds a coroutine-yielding Lua function backed by a non-blocking Go starter.
// If startFn returns (opID > 0, nil, nil), the calling coroutine suspends until resolved.
// If startFn returns (0, vals, nil), vals are returned immediately without yielding.
// If startFn returns an error, it is raised immediately in Lua without yielding.
func (l *Loop) AsyncFunc(name string, startFn AsyncStartFunc) (moelua.Value, error) {
	goStart, err := l.state.TryNewFunc(name+"_start", func(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		opID, immediate, startErr := startFn(s, args)
		if startErr != nil {
			msg, _ := s.TryString(startErr.Error())
			return []moelua.Value{moelua.Nil(), msg}, nil
		}
		if opID == 0 {
			out := make([]moelua.Value, 1+len(immediate))
			out[0] = moelua.Int(0)
			copy(out[1:], immediate)
			return out, nil
		}
		return []moelua.Value{moelua.Int(opID)}, nil
	})
	if err != nil {
		return moelua.Nil(), WrapError(err)
	}
	pin := l.state.Pin(goStart)
	defer pin.Release()

	wrapped, err := l.state.Call1(l.makeAsyncFn, goStart)
	if err != nil {
		return moelua.Nil(), WrapError(err)
	}
	return wrapped, nil
}

// SetAsyncMethod creates an async Lua function and immediately installs it on tbl
// (which must already be rooted by the caller) so no unpinned Lua closure is held
// across subsequent Arena allocations.
func (l *Loop) SetAsyncMethod(tbl *moelua.Table, field, name string, startFn AsyncStartFunc) error {
	fn, err := l.AsyncFunc(name, startFn)
	if err != nil {
		return err
	}
	return WrapError(tbl.SetString(field, fn))
}

// SetSimpleAsyncMethod is a convenience wrapper for async methods that always suspend on an opID.
func (l *Loop) SetSimpleAsyncMethod(tbl *moelua.Table, field, name string, startFn func(s *moelua.State, args []moelua.Value) (int64, error)) error {
	return l.SetAsyncMethod(tbl, field, name, func(s *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
		opID, err := startFn(s, args)
		return opID, nil, err
	})
}

// NewAsyncOp allocates a unique opID and returns a thread-safe AsyncResolver that any
// goroutine may invoke once to resume the suspended Lua coroutine on the loop goroutine.
func (l *Loop) NewAsyncOp() (int64, AsyncResolver) {
	l.nextOpID++
	opID := l.nextOpID

	var once sync.Once
	resolve := func(build func(*moelua.State) ([]moelua.Value, error)) {
		once.Do(func() {
			_ = l.Post(func(s *moelua.State) {
				l.resumeOp(s, opID, build)
			})
		})
	}
	return opID, resolve
}

func (l *Loop) scheduleDrain() {
	if l.drainPending {
		return
	}
	l.drainPending = true
	if !l.Post(func(s *moelua.State) {
		l.drainPending = false
		more, err := s.Call1(l.drainFn)
		if err != nil {
			l.reportError(WrapError(err))
			return
		}
		if more.IsTrue() {
			l.scheduleDrain()
		}
	}) {
		l.drainPending = false
	}
}

func (l *Loop) resumeOp(s *moelua.State, opID int64, build func(*moelua.State) ([]moelua.Value, error)) {
	var vals []moelua.Value
	var buildErr error
	if build != nil {
		vals, buildErr = build(s)
	}
	if buildErr != nil {
		msgVal, strErr := s.TryString(buildErr.Error())
		if strErr != nil {
			l.reportError(WrapError(strErr))
			return
		}
		pin := s.Pin(msgVal)
		more, callErr := s.Call1(l.resumeOpFn, moelua.Int(opID), moelua.Bool(false), msgVal)
		pin.Release()
		if callErr != nil {
			l.reportError(WrapError(callErr))
			return
		}
		if more.IsTrue() {
			l.scheduleDrain()
		}
		return
	}

	args := make([]moelua.Value, 2+len(vals))
	args[0] = moelua.Int(opID)
	args[1] = moelua.Bool(true)
	pins := make([]*moelua.Handle, 0, len(vals))
	for i, v := range vals {
		args[2+i] = v
		if !v.IsNil() {
			pins = append(pins, s.Pin(v))
		}
	}
	more, callErr := s.Call1(l.resumeOpFn, args...)
	for _, p := range pins {
		p.Release()
	}
	if callErr != nil {
		l.reportError(WrapError(callErr))
		return
	}
	if more.IsTrue() {
		l.scheduleDrain()
	}
}

// CurrentCallContext returns the cancellation context of the currently executing
// dispatched Go->Lua call (or child-scoped inherited context for forked tasks),
// or the loop's base context when running background tasks.
// Must be called on the scheduler goroutine.
func (l *Loop) CurrentCallContext() context.Context {
	if l.activeCallID > 0 {
		if st, ok := l.callCtxs[l.activeCallID]; ok && st != nil {
			if l.activeIsChild {
				return st.childContext()
			}
			if st.rootCtx != nil {
				return st.rootCtx
			}
		}
	}
	return l.ctx
}

// Dispatch invokes fn(args...) inside a pooled Lua task coroutine managed by scheduler.lua
// and calls onDone once the coroutine finishes or raises an error.
// Must be called on the scheduler goroutine.
func (l *Loop) Dispatch(fn moelua.Value, args []moelua.Value, onDone func(val any, err error)) error {
	return l.DispatchWithContext(context.Background(), fn, args, onDone)
}

// DispatchWithContext invokes fn(args...) inside a pooled Lua task coroutine bound to ctx.
// When ctx is cancelled, the per-call context returned by CurrentCallContext() is cancelled
// immediately and the suspended Lua task coroutine is closed cleanly on the loop.
// Must be called on the scheduler goroutine.
func (l *Loop) DispatchWithContext(ctx context.Context, fn moelua.Value, args []moelua.Value, onDone func(val any, err error)) error {
	if !IsCallable(l.state, fn) {
		return errors.New("luatask: callable function is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l.nextCallID++
	cid := l.nextCallID
	if onDone != nil {
		l.calls[cid] = onDone
	} else {
		l.calls[cid] = func(_ any, err error) {
			if err != nil {
				l.reportError(err)
			}
		}
	}

	callCtx, callCancel := context.WithCancel(ctx)
	st := &callContextState{
		reqCtx:  ctx,
		loopCtx: l.ctx,
		rootCtx: callCtx,
	}
	l.callCtxs[cid] = st
	stopLoopWatch := context.AfterFunc(l.ctx, callCancel)
	stopWatch := context.AfterFunc(ctx, func() {
		callCancel()
		st.cancelChild()
		errText := "context canceled"
		if err := ctx.Err(); err != nil {
			errText = err.Error()
		}
		_ = l.Post(func(s *moelua.State) {
			l.cancelCallOnLoop(s, cid, errText)
		})
	})
	l.callCleanups[cid] = func() {
		stopLoopWatch()
		stopWatch()
		callCancel()
	}

	callArgs := make([]moelua.Value, 2+len(args))
	callArgs[0] = fn
	callArgs[1] = moelua.Int(cid)
	copy(callArgs[2:], args)

	more, err := l.state.Call1(l.dispatchFn, callArgs...)
	if err != nil {
		if _, ok := l.calls[cid]; ok {
			delete(l.calls, cid)
			delete(l.callCtxs, cid)
			st.release()
			if cleanup, cok := l.callCleanups[cid]; cok {
				delete(l.callCleanups, cid)
				cleanup()
			}
			return WrapError(err)
		}
		l.reportError(WrapError(err))
		return nil
	}
	if more.IsTrue() {
		l.scheduleDrain()
	}
	return nil
}

// OnCurrentCallCancel registers a synchronous actor-loop cleanup callback invoked before
// the currently active top-level Go->Lua call's completion callback settles on cancellation
// or failure (B5 / F80: eliminates goroutine races with context.AfterFunc without locks).
// Must be called on the scheduler goroutine. Returns (unregister, registered).
func (l *Loop) OnCurrentCallCancel(fn func()) (func(), bool) {
	cid := l.activeCallID
	if cid <= 0 || fn == nil {
		return nil, false
	}
	if _, active := l.calls[cid]; !active {
		return nil, false
	}
	l.nextHookID++
	hid := l.nextHookID
	hooks := l.callOnCancels[cid]
	if hooks == nil {
		hooks = make(map[int64]func())
		l.callOnCancels[cid] = hooks
	}
	hooks[hid] = fn
	return func() {
		_ = l.Post(func(_ *moelua.State) {
			if m := l.callOnCancels[cid]; m != nil {
				delete(m, hid)
				if len(m) == 0 {
					delete(l.callOnCancels, cid)
				}
			}
		})
	}, true
}

func (l *Loop) runCallCancelHooks(cid int64) {
	hooks := l.callOnCancels[cid]
	if len(hooks) == 0 {
		return
	}
	delete(l.callOnCancels, cid)
	for _, fn := range hooks {
		if fn != nil {
			fn()
		}
	}
}

func (l *Loop) cancelCallOnLoop(s *moelua.State, cid int64, errText string) {
	if _, ok := l.calls[cid]; !ok {
		return
	}
	// Run registered host-side synchronous cancel hooks (e.g. timer waiter release) BEFORE
	// resuming/closing the Lua call or settling the Go caller's callback.
	l.runCallCancelHooks(cid)
	msgVal, err := s.TryString(errText)
	if err != nil {
		l.reportError(WrapError(err))
		l.forceFinishCallOnLoop(cid, errText)
		return
	}
	pin := s.Pin(msgVal)
	more, callErr := s.Call1(l.cancelCallFn, moelua.Int(cid), msgVal)
	pin.Release()
	if callErr != nil {
		l.reportError(WrapError(callErr))
	}
	// Guarantee the Go caller's completion callback settles deterministically even if
	// scheduler.lua already closed or no longer indexed target_co (F80 / B5).
	if _, stillPending := l.calls[cid]; stillPending {
		l.forceFinishCallOnLoop(cid, errText)
	}
	if callErr == nil && more.IsTrue() {
		l.scheduleDrain()
	}
}

func (l *Loop) forceFinishCallOnLoop(cid int64, errText string) {
	cb, ok := l.calls[cid]
	if !ok {
		return
	}
	delete(l.calls, cid)
	l.runCallCancelHooks(cid)
	if st, cok := l.callCtxs[cid]; cok {
		delete(l.callCtxs, cid)
		st.release()
	}
	if cleanup, cok := l.callCleanups[cid]; cok {
		delete(l.callCleanups, cid)
		cleanup()
	}
	if errText == "" {
		errText = "context canceled"
	}
	cb(nil, errors.New(errText))
}

func (l *Loop) reportError(err error) {
	if err != nil && l.onError != nil {
		l.onError(err)
	}
}
