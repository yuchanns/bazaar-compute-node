package host

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

const (
	timerMetaName = "__bazaar_timer"
)

// TimerManager exposes the host's hierarchical TimerWheel to a single Lua plugin instance
// under `host.timers`, tracking all timers owned by the instance and canceling them on Stop.
type TimerManager struct {
	loop     *luatask.Loop
	base     context.Context
	wheel    *timerwheel.Wheel
	ownWheel bool

	mu     sync.Mutex
	timers map[uint64]*timerwheel.Timer
	closed bool
}

type luaTimerHandle struct {
	mgr *TimerManager
	tm  *timerwheel.Timer
}

// NewTimerManager constructs a TimerManager bound to loop and shared wheel.
// If wheel is nil, an instance-local TimerWheel is started and closed on CloseAll.
func NewTimerManager(loop *luatask.Loop, ctx context.Context, wheel *timerwheel.Wheel) *TimerManager {
	if ctx == nil {
		ctx = context.Background()
	}
	own := false
	if wheel == nil {
		wheel = timerwheel.StartNew()
		own = true
	}
	return &TimerManager{
		loop:     loop,
		base:     ctx,
		wheel:    wheel,
		ownWheel: own,
		timers:   make(map[uint64]*timerwheel.Timer),
	}
}

// Wheel returns the TimerWheel backing this TimerManager.
func (m *TimerManager) Wheel() *timerwheel.Wheel {
	return m.wheel
}

// RegisterModule registers the lazy "bazaar.timers" module into package.preload
// with shared HostTimer userdata metatable (supporting Lua 5.5 <close>).
func (m *TimerManager) RegisterModule() error {
	return luatask.WrapError(m.loop.State().Preload("bazaar.timers", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		if err := m.registerMetatable(s); err != nil {
			return nil, err
		}
		tbl, err := s.TryNewTable(0, 5)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := tbl.SetString("tickMs", moelua.Int(m.wheel.TickMs())); err != nil {
			return nil, luatask.WrapError(err)
		}
		if err := tbl.SetString("maxDelayMs", moelua.Int(m.wheel.MaxDelayMs())); err != nil {
			return nil, luatask.WrapError(err)
		}
		nowFn, err := s.TryNewFunc1("bazaar.timers.nowMs", func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			return moelua.Int(m.wheel.NowMs()), nil
		})
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		if err := tbl.SetString("nowMs", nowFn); err != nil {
			return nil, luatask.WrapError(err)
		}
		createFn, err := s.TryNewFunc1("bazaar.timers.create", m.luaCreate)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		if err := tbl.SetString("create", createFn); err != nil {
			return nil, luatask.WrapError(err)
		}
		if err := m.loop.SetSimpleAsyncMethod(tbl, "sleep", "bazaar.timers.sleep", m.luaSleepStart); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

func (m *TimerManager) registerMetatable(s *moelua.State) error {
	mt, created, err := s.TryNewMetatable(timerMetaName)
	if err != nil {
		return luatask.WrapError(err)
	}
	if !created {
		return nil
	}

	methods, err := s.TryNewTable(0, 6)
	if err != nil {
		return luatask.WrapError(err)
	}
	// Root methods table in mt before installing closures.
	if err := mt.SetString("_methods", methods.Value()); err != nil {
		return luatask.WrapError(err)
	}

	checkTimer := func(s *moelua.State, args []moelua.Value, op string) (*luaTimerHandle, error) {
		h, ok := s.CheckUserdata[*luaTimerHandle](luatask.Arg(args, 0), timerMetaName)
		if !ok {
			return nil, fmt.Errorf("host.timers.%s: expected timer handle (use timer:%s(...))", op, op)
		}
		if h == nil || h.tm == nil {
			return nil, fmt.Errorf("host.timers.%s: invalid timer handle", op)
		}
		return h, nil
	}

	if err := m.loop.SetSimpleAsyncMethod(methods, "wait", "host.timers.wait", func(s *moelua.State, args []moelua.Value) (int64, error) {
		h, err := checkTimer(s, args, "wait")
		if err != nil {
			return 0, err
		}
		return h.mgr.startTimerWaitAsync(h.tm, false)
	}); err != nil {
		return err
	}

	setSync := func(name string, fn moelua.GoFunc1) error {
		v, err := s.TryNewFunc1("host.timers."+name, fn)
		if err != nil {
			return luatask.WrapError(err)
		}
		return luatask.WrapError(methods.SetString(name, v))
	}

	if err := setSync("active", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		h, err := checkTimer(s, args, "active")
		if err != nil {
			return moelua.Nil(), err
		}
		return moelua.Bool(h.tm.Active()), nil
	}); err != nil {
		return err
	}
	if err := setSync("deadline", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		h, err := checkTimer(s, args, "deadline")
		if err != nil {
			return moelua.Nil(), err
		}
		return moelua.Int(h.tm.DeadlineMs()), nil
	}); err != nil {
		return err
	}
	if err := setSync("generation", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		h, err := checkTimer(s, args, "generation")
		if err != nil {
			return moelua.Nil(), err
		}
		return moelua.Int(int64(h.tm.Generation())), nil
	}); err != nil {
		return err
	}
	if err := setSync("expiredGeneration", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		h, err := checkTimer(s, args, "expiredGeneration")
		if err != nil {
			return moelua.Nil(), err
		}
		gen, ok := h.tm.ExpiredGeneration()
		if !ok {
			return moelua.Nil(), nil
		}
		return moelua.Int(int64(gen)), nil
	}); err != nil {
		return err
	}
	if err := setSync("reset", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		h, err := checkTimer(s, args, "reset")
		if err != nil {
			return moelua.Nil(), err
		}
		newDelayMs, err := parseLuaDelayMs(luatask.Arg(args, 1), h.mgr.wheel.MaxDelayMs())
		if err != nil {
			return moelua.Nil(), fmt.Errorf("host.timers.reset: %w", err)
		}
		if err := h.tm.ResetMs(newDelayMs); err != nil {
			return moelua.Nil(), fmt.Errorf("host.timers.reset: %w", err)
		}
		return moelua.Nil(), nil
	}); err != nil {
		return err
	}
	if err := setSync("cancel", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		h, err := checkTimer(s, args, "cancel")
		if err != nil {
			return moelua.Nil(), err
		}
		stopped := h.tm.Cancel()
		h.mgr.untrack(h.tm.ID())
		return moelua.Bool(stopped), nil
	}); err != nil {
		return err
	}

	indexFn, err := s.TryNewFunc1("host.timers.__index", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		key, ok := s.ToString(luatask.Arg(args, 1))
		if !ok {
			return moelua.Nil(), nil
		}
		if key == "id" {
			if h, ok := s.CheckUserdata[*luaTimerHandle](luatask.Arg(args, 0), timerMetaName); ok && h != nil && h.tm != nil {
				return moelua.Int(int64(h.tm.ID())), nil
			}
			return moelua.Nil(), nil
		}
		return methods.GetString(key), nil
	})
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("__index", indexFn); err != nil {
		return luatask.WrapError(err)
	}

	closeFn, err := s.TryNewFunc1("host.timers.__close", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if h, ok := s.CheckUserdata[*luaTimerHandle](luatask.Arg(args, 0), timerMetaName); ok && h != nil && h.tm != nil {
			h.tm.Cancel()
			h.mgr.untrack(h.tm.ID())
		}
		return moelua.Nil(), nil
	})
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("__close", closeFn); err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("__gc", closeFn); err != nil {
		return luatask.WrapError(err)
	}
	return nil
}

// CloseAll cancels all active timers owned by this plugin instance (and closes the wheel if instance-owned).
func (m *TimerManager) CloseAll() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	list := make([]*timerwheel.Timer, 0, len(m.timers))
	for _, t := range m.timers {
		list = append(list, t)
	}
	clear(m.timers)
	m.mu.Unlock()

	for _, t := range list {
		t.Cancel()
	}
	if m.ownWheel {
		_ = m.wheel.Close()
	}
}

func (m *TimerManager) luaCreate(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	delayMs, err := parseLuaDelayMs(luatask.Arg(args, 0), m.wheel.MaxDelayMs())
	if err != nil {
		return moelua.Nil(), fmt.Errorf("host.timers.create: %w", err)
	}
	tm, err := m.trackNewTimer(delayMs)
	if err != nil {
		return moelua.Nil(), fmt.Errorf("host.timers.create: %w", err)
	}
	mt := s.GetMetatableByName(timerMetaName)
	ud, err := s.NewUserdataWithMeta(&luaTimerHandle{mgr: m, tm: tm}, mt)
	if err != nil {
		tm.Cancel()
		m.untrack(tm.ID())
		return moelua.Nil(), luatask.WrapError(err)
	}
	return ud, nil
}

// startTimerWaitAsync registers a lock-free, goroutine-free async waiter on tm bound to
// the active actor-loop call context and instance base context (F80 / B5).
func (m *TimerManager) startTimerWaitAsync(tm *timerwheel.Timer, alwaysUntrack bool) (int64, error) {
	callCtx := m.loop.CurrentCallContext()
	if callCtx == nil {
		callCtx = m.base
	}
	if err := callCtx.Err(); err != nil {
		if alwaysUntrack {
			tm.Cancel()
			m.untrack(tm.ID())
		}
		return 0, err
	}
	if err := m.base.Err(); err != nil {
		if alwaysUntrack {
			tm.Cancel()
			m.untrack(tm.ID())
		}
		return 0, err
	}

	opID, resolve := m.loop.NewAsyncOp()
	var settled atomic.Bool
	var stopHook atomic.Pointer[func()]
	var stopCall atomic.Pointer[func() bool]
	var stopBase atomic.Pointer[func() bool]

	cleanupWatches := func() {
		if p := stopHook.Swap(nil); p != nil {
			(*p)()
		}
		if p := stopCall.Swap(nil); p != nil {
			(*p)()
		}
		if p := stopBase.Swap(nil); p != nil {
			(*p)()
		}
	}
	settle := func(waitErr error) {
		if !settled.CompareAndSwap(false, true) {
			return
		}
		cleanupWatches()
		if alwaysUntrack || !errors.Is(waitErr, timerwheel.ErrTimerAlreadyWaited) {
			m.untrack(tm.ID())
		}
		if waitErr != nil {
			luatask.ResolveErr(resolve, waitErr)
			return
		}
		luatask.ResolveNil(resolve)
	}

	release, expiredNow, err := tm.WaitAsync(func(waitErr error) {
		settle(waitErr)
	})
	if err != nil {
		if alwaysUntrack {
			tm.Cancel()
			m.untrack(tm.ID())
		}
		return 0, err
	}
	if expiredNow {
		settle(nil)
		return opID, nil
	}

	cancelWait := func(err error) {
		if !settled.CompareAndSwap(false, true) {
			return
		}
		release(true)
		cleanupWatches()
		m.untrack(tm.ID())
		if err == nil {
			err = context.Canceled
		}
		luatask.ResolveErr(resolve, err)
	}

	if unhook, ok := m.loop.OnCurrentCallCancel(func() {
		cancelWait(callCtx.Err())
	}); ok {
		stopHook.Store(&unhook)
	} else {
		sc := context.AfterFunc(callCtx, func() {
			cancelWait(callCtx.Err())
		})
		stopCall.Store(&sc)
	}
	if m.base != callCtx {
		sb := context.AfterFunc(m.base, func() {
			cancelWait(m.base.Err())
		})
		stopBase.Store(&sb)
	}
	if settled.Load() {
		cleanupWatches()
	}
	return opID, nil
}

func (m *TimerManager) luaSleepStart(_ *moelua.State, args []moelua.Value) (int64, error) {
	delayMs, err := parseLuaDelayMs(luatask.Arg(args, 0), m.wheel.MaxDelayMs())
	if err != nil {
		return 0, fmt.Errorf("host.timers.sleep: %w", err)
	}
	tm, err := m.trackNewTimer(delayMs)
	if err != nil {
		return 0, fmt.Errorf("host.timers.sleep: %w", err)
	}
	return m.startTimerWaitAsync(tm, true)
}

func (m *TimerManager) trackNewTimer(delayMs int64) (*timerwheel.Timer, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, timerwheel.ErrWheelClosed
	}
	if len(m.timers) >= 1024 {
		m.pruneInactiveLocked()
	}
	m.mu.Unlock()

	tm, err := m.wheel.CreateMs(delayMs)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		tm.Cancel()
		return nil, timerwheel.ErrWheelClosed
	}
	m.timers[tm.ID()] = tm
	m.mu.Unlock()
	return tm, nil
}

func (m *TimerManager) untrack(id uint64) {
	m.mu.Lock()
	delete(m.timers, id)
	m.mu.Unlock()
}

func (m *TimerManager) pruneInactiveLocked() {
	for id, t := range m.timers {
		if !t.Active() {
			delete(m.timers, id)
		}
	}
}

func parseLuaDelayMs(v moelua.Value, maxDelayMs int64) (int64, error) {
	if v.IsInt() {
		n := v.Int()
		if n < 0 || n > maxDelayMs {
			return 0, timerwheel.ErrInvalidDelay
		}
		return n, nil
	}
	if v.IsFloat() {
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, errors.New("delayMs must be finite")
		}
		if f < 0 {
			return 0, timerwheel.ErrInvalidDelay
		}
		if math.Trunc(f) != f {
			return 0, errors.New("delayMs must be an integer")
		}
		if f > float64(maxDelayMs) {
			return 0, timerwheel.ErrInvalidDelay
		}
		return int64(f), nil
	}
	return 0, errors.New("delayMs must be a finite integer number")
}
