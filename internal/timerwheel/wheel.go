package timerwheel

import (
	"context"
	"errors"
	"math/bits"
	"runtime"
	"sync"
	"time"
)

const (
	// DefaultTick is the canonical 10ms hierarchical timing wheel tick resolution.
	DefaultTick = 10 * time.Millisecond

	nearBits   = 8
	nearSize   = 1 << nearBits // 256 slots (0..2.55s at 10ms tick)
	levelBits  = 6
	levelSize  = 1 << levelBits // 64 slots per cascading level
	levelCount = 4

	maxDelayTicks = (uint64(1) << (nearBits + levelBits*levelCount)) - 1 // 2^32 - 1 ticks (~497 days at 10ms)
)

var (
	// ErrTimerCanceled is returned by Wait/Err when a timer is canceled before expiry.
	ErrTimerCanceled = errors.New("timerwheel: timer was canceled")
	// ErrWheelClosed is returned when operating on or waiting for a closed TimerWheel.
	ErrWheelClosed = errors.New("timerwheel: timer wheel is closed")
	// ErrWheelNotStarted is returned when scheduling on a wheel that has not been started.
	ErrWheelNotStarted = errors.New("timerwheel: timer wheel is not started")
	// ErrInvalidDelay is returned when a delay is negative or exceeds the wheel horizon.
	ErrInvalidDelay = errors.New("timerwheel: delay is negative or exceeds timer wheel horizon")
	// ErrTimerNotActive is returned when Reset is called on an expired, canceled, or closed timer.
	ErrTimerNotActive = errors.New("timerwheel: only an active timer can be reset")
	// ErrTimerAlreadyWaited is returned when Wait is called concurrently by more than one consumer.
	ErrTimerAlreadyWaited = errors.New("timerwheel: timer already has a waiter")
	// ErrTimerConsumed is returned when Wait is called again after expiry was already consumed.
	ErrTimerConsumed = errors.New("timerwheel: timer expiry was already consumed")
)

// Options configures a hierarchical TimerWheel.
type Options struct {
	// Tick controls the base tick resolution (defaults to DefaultTick = 10ms).
	Tick time.Duration
	// LockOSThread pins the wheel's driver goroutine to a dedicated OS thread via
	// runtime.LockOSThread() for steady low-jitter tick precision. Nil defaults to true.
	LockOSThread *bool
	// nowNs overrides monotonic elapsed nanoseconds (package-internal testing hook).
	nowNs func() int64
}

type wheelEntry struct {
	timer        *Timer
	deadlineTick uint64
	generation   uint64
	level        int // -1 for near ring, 0..levelCount-1 for cascade levels
	slot         int
}

// Timer is a resettable, cancelable timer owned by a Wheel.
type Timer struct {
	wheel        *Wheel
	id           uint64
	deadlineTick uint64
	generation   uint64

	active     bool
	canceled   bool
	closed     bool
	expired    bool
	expiredGen uint64
	hasExpired bool
	consumed   bool
	waiter         chan error
	asyncWaiter    func(error)
	asyncWaiterSeq uint64
	doneCh         chan struct{}
	doneClosed  bool
	callback    func()
}

// ID returns the wheel-unique identifier of this timer.
func (t *Timer) ID() uint64 { return t.id }

// Active reports whether the timer is currently scheduled and has not expired, been canceled, or closed.
func (t *Timer) Active() bool {
	t.wheel.mu.Lock()
	defer t.wheel.mu.Unlock()
	return t.active
}

// DeadlineMs returns the monotonic deadline in milliseconds relative to the wheel's origin.
func (t *Timer) DeadlineMs() int64 {
	t.wheel.mu.Lock()
	defer t.wheel.mu.Unlock()
	return int64(t.deadlineTick) * t.wheel.tickMs
}

// Generation returns the monotonically increasing reset generation starting at 1.
func (t *Timer) Generation() uint64 {
	t.wheel.mu.Lock()
	defer t.wheel.mu.Unlock()
	return t.generation
}

// ExpiredGeneration returns the generation that expired, and whether expiry occurred.
func (t *Timer) ExpiredGeneration() (uint64, bool) {
	t.wheel.mu.Lock()
	defer t.wheel.mu.Unlock()
	return t.expiredGen, t.hasExpired
}

// Done returns a channel that is closed when the timer expires, is canceled, or its wheel closes.
// Resetting an active timer preserves the same Done channel until the new deadline fires.
func (t *Timer) Done() <-chan struct{} {
	return t.doneCh
}

// Err returns nil if the timer expired normally, ErrTimerCanceled if canceled,
// ErrWheelClosed if its wheel closed, or nil while still active.
func (t *Timer) Err() error {
	t.wheel.mu.Lock()
	defer t.wheel.mu.Unlock()
	if t.canceled {
		return ErrTimerCanceled
	}
	if t.closed {
		return ErrWheelClosed
	}
	return nil
}

// Reset reschedules an active timer to fire after delay from now.
func (t *Timer) Reset(delay time.Duration) error {
	if !t.Active() {
		return ErrTimerNotActive
	}
	delayNs, err := t.wheel.validateDelay(delay)
	if err != nil {
		return err
	}
	return t.wheel.rescheduleDelay(t, delayNs)
}

// ResetMs reschedules an active timer to fire after delayMs milliseconds from now.
func (t *Timer) ResetMs(delayMs int64) error {
	if !t.Active() {
		return ErrTimerNotActive
	}
	delayNs, err := t.wheel.validateDelayMs(delayMs)
	if err != nil {
		return err
	}
	return t.wheel.rescheduleDelay(t, delayNs)
}

// Cancel stops the timer before expiry, or transitions an expired timer to canceled while
// preserving its ExpiredGeneration (matching 0.3 timer/wheel/wheel.py:114-122).
// Returns true iff the timer was active and removed from the wheel.
func (t *Timer) Cancel() bool {
	w := t.wheel
	w.mu.Lock()
	if t.canceled || t.closed {
		w.mu.Unlock()
		return false
	}
	wasActive := t.active
	if t.active {
		w.removeLocked(t)
	}
	t.active = false
	t.canceled = true
	t.closeDoneLocked()
	if t.waiter != nil {
		select {
		case t.waiter <- ErrTimerCanceled:
		default:
		}
	}
	asyncCB := t.asyncWaiter
	t.asyncWaiter = nil
	w.mu.Unlock()
	if asyncCB != nil {
		asyncCB(ErrTimerCanceled)
	}
	return wasActive
}

// WaitAsync registers a non-blocking single-waiter callback on t without spawning a goroutine.
// If t has already expired, it marks t consumed and returns (nil, true, nil) so the caller can
// settle immediately. Otherwise it installs onDone and returns a release(cancelActive) function
// that detaches the waiter (and cancels an active timer when cancelActive is true).
func (t *Timer) WaitAsync(onDone func(error)) (release func(cancelActive bool), alreadyExpired bool, err error) {
	w := t.wheel
	w.mu.Lock()
	if t.waiter != nil || t.asyncWaiter != nil {
		w.mu.Unlock()
		return nil, false, ErrTimerAlreadyWaited
	}
	if t.closed {
		w.mu.Unlock()
		return nil, false, ErrWheelClosed
	}
	if t.canceled {
		w.mu.Unlock()
		return nil, false, ErrTimerCanceled
	}
	if t.consumed {
		w.mu.Unlock()
		return nil, false, ErrTimerConsumed
	}
	if t.hasExpired {
		t.consumed = true
		w.mu.Unlock()
		return nil, true, nil
	}
	t.asyncWaiter = onDone
	t.asyncWaiterSeq++
	seq := t.asyncWaiterSeq
	w.mu.Unlock()

	return func(cancelActive bool) {
		w.mu.Lock()
		if t.asyncWaiterSeq != seq {
			w.mu.Unlock()
			return
		}
		t.asyncWaiter = nil
		if cancelActive && t.active {
			w.removeLocked(t)
			t.active = false
			t.canceled = true
			t.closeDoneLocked()
		}
		w.mu.Unlock()
	}, false, nil
}

// Wait blocks until the timer expires, is canceled, its wheel closes, or ctx is canceled.
// Canceling ctx cancels an active timer and removes it from the wheel.
func (t *Timer) Wait(ctx context.Context) error {
	w := t.wheel
	w.mu.Lock()
	if t.waiter != nil || t.asyncWaiter != nil {
		w.mu.Unlock()
		return ErrTimerAlreadyWaited
	}
	if t.closed {
		w.mu.Unlock()
		return ErrWheelClosed
	}
	if t.canceled {
		w.mu.Unlock()
		return ErrTimerCanceled
	}
	if t.consumed {
		w.mu.Unlock()
		return ErrTimerConsumed
	}
	if t.hasExpired {
		t.consumed = true
		w.mu.Unlock()
		return nil
	}
	waiter := make(chan error, 1)
	t.waiter = waiter
	w.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case err := <-waiter:
		w.mu.Lock()
		t.waiter = nil
		if err == nil {
			t.consumed = true
		}
		w.mu.Unlock()
		return err
	case <-ctx.Done():
		w.mu.Lock()
		t.waiter = nil
		wasActive := t.active
		w.mu.Unlock()
		if wasActive {
			t.Cancel()
		}
		return ctx.Err()
	}
}

func (t *Timer) expireLocked(generation uint64, callbacks *[]func()) {
	if !t.active || generation != t.generation {
		return
	}
	t.active = false
	t.expired = true
	t.hasExpired = true
	t.expiredGen = generation
	t.closeDoneLocked()
	if t.waiter != nil {
		select {
		case t.waiter <- nil:
		default:
		}
	}
	if t.asyncWaiter != nil {
		cb := t.asyncWaiter
		t.asyncWaiter = nil
		t.consumed = true
		*callbacks = append(*callbacks, func() { cb(nil) })
	}
	if t.callback != nil {
		*callbacks = append(*callbacks, t.callback)
	}
}

func (t *Timer) closeLocked(callbacks *[]func()) {
	t.active = false
	t.closed = true
	t.closeDoneLocked()
	if t.waiter != nil {
		select {
		case t.waiter <- ErrWheelClosed:
		default:
		}
	}
	if t.asyncWaiter != nil {
		cb := t.asyncWaiter
		t.asyncWaiter = nil
		*callbacks = append(*callbacks, func() { cb(ErrWheelClosed) })
	}
}

func (t *Timer) closeDoneLocked() {
	if !t.doneClosed {
		t.doneClosed = true
		close(t.doneCh)
	}
}

// Wheel is a process-local hierarchical timing wheel (8-bit near ring + 4x6-bit cascade levels)
// driven by a single goroutine (optionally pinned to a dedicated OS thread for low tick jitter).
type Wheel struct {
	tick         time.Duration
	tickNs       int64
	tickMs       int64
	lockOSThread bool
	origin       time.Time
	nowNsFn      func() int64

	mu          sync.Mutex
	currentTick uint64
	near        [nearSize]map[uint64]*wheelEntry
	levels      [levelCount][levelSize]map[uint64]*wheelEntry
	entries     map[uint64]*wheelEntry
	nextTimerID uint64
	started     bool
	closed      bool

	pokeCh chan struct{}
	stopCh chan struct{}
	doneCh chan struct{}
}

// New creates a new unstarted hierarchical TimerWheel with 10ms resolution and LockOSThread enabled.
func New(opts ...Options) *Wheel {
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	tick := o.Tick
	if tick <= 0 {
		tick = DefaultTick
	} else if tick < time.Millisecond {
		tick = time.Millisecond
	}
	lockThread := true
	if o.LockOSThread != nil {
		lockThread = *o.LockOSThread
	}
	origin := time.Now()
	nowFn := o.nowNs
	if nowFn == nil {
		nowFn = func() int64 {
			ns := time.Since(origin).Nanoseconds()
			if ns < 0 {
				return 0
			}
			return ns
		}
	}

	w := &Wheel{
		tick:         tick,
		tickNs:       tick.Nanoseconds(),
		tickMs:       tick.Milliseconds(),
		lockOSThread: lockThread,
		origin:       origin,
		nowNsFn:      nowFn,
		entries:      make(map[uint64]*wheelEntry),
		nextTimerID:  1,
		pokeCh:       make(chan struct{}, 1),
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	if w.tickMs <= 0 {
		w.tickMs = 1
	}
	for i := range w.near {
		w.near[i] = make(map[uint64]*wheelEntry)
	}
	for l := range w.levels {
		for s := range w.levels[l] {
			w.levels[l][s] = make(map[uint64]*wheelEntry)
		}
	}
	w.currentTick = w.nowTickLocked()
	return w
}

// StartNew creates and immediately starts a TimerWheel.
func StartNew(opts ...Options) *Wheel {
	w := New(opts...)
	_ = w.Start()
	return w
}

// Tick returns the wheel's tick duration.
func (w *Wheel) Tick() time.Duration { return w.tick }

// TickMs returns the wheel's tick resolution in milliseconds.
func (w *Wheel) TickMs() int64 { return w.tickMs }

// MaxDelayMs returns the maximum schedulable delay in milliseconds (~497 days at 10ms tick).
func (w *Wheel) MaxDelayMs() int64 {
	return int64(maxDelayTicks) * w.tickMs
}

// MaxDelay returns the maximum schedulable time.Duration clamped to Go's time.Duration range (~290 years; wheel horizon is ~497 days at 10ms).
func (w *Wheel) MaxDelay() time.Duration {
	maxDur := time.Duration(1<<63 - 1)
	if w.tickNs <= 0 {
		return maxDur
	}
	if maxDelayTicks > uint64(maxDur)/uint64(w.tickNs) {
		return maxDur
	}
	return time.Duration(maxDelayTicks) * w.tick
}

// NowMs returns monotonic elapsed milliseconds since wheel creation.
func (w *Wheel) NowMs() int64 {
	return w.nowNsFn() / int64(time.Millisecond)
}

// Start launches the wheel's single driver goroutine. Idempotent if already started.
func (w *Wheel) Start() error {
	var expiredCBs []func()
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrWheelClosed
	}
	if w.started {
		w.mu.Unlock()
		return nil
	}
	w.started = true
	w.advanceToLocked(w.nowTickLocked(), &expiredCBs)
	if len(w.entries) > 0 {
		w.pokeLocked()
	}
	w.mu.Unlock()

	dispatchCallbacks(expiredCBs)
	go w.run()
	return nil
}

// Close shuts down the driver goroutine, releases any locked OS thread, and wakes all waiting timers
// with ErrWheelClosed. Safe to call multiple times.
func (w *Wheel) Close() error {
	w.mu.Lock()
	if w.closed {
		started := w.started
		doneCh := w.doneCh
		w.mu.Unlock()
		if started {
			<-doneCh
		}
		return nil
	}
	w.closed = true
	started := w.started
	doneCh := w.doneCh
	close(w.stopCh)

	entries := make([]*wheelEntry, 0, len(w.entries))
	for _, e := range w.entries {
		entries = append(entries, e)
	}
	clear(w.entries)
	for i := range w.near {
		clear(w.near[i])
	}
	for l := range w.levels {
		for s := range w.levels[l] {
			clear(w.levels[l][s])
		}
	}
	var closeCallbacks []func()
	for _, e := range entries {
		e.timer.closeLocked(&closeCallbacks)
	}
	w.mu.Unlock()
	for _, cb := range closeCallbacks {
		cb()
	}

	if started {
		<-doneCh
	}
	return nil
}

// Create schedules a new resettable timer firing after delay.
func (w *Wheel) Create(delay time.Duration) (*Timer, error) {
	delayNs, err := w.validateDelay(delay)
	if err != nil {
		return nil, err
	}
	return w.createDelay(delayNs, nil)
}

// CreateMs schedules a new resettable timer firing after delayMs milliseconds.
func (w *Wheel) CreateMs(delayMs int64) (*Timer, error) {
	delayNs, err := w.validateDelayMs(delayMs)
	if err != nil {
		return nil, err
	}
	return w.createDelay(delayNs, nil)
}

// AfterFunc schedules fn to execute on its own goroutine after delay unless canceled or reset.
func (w *Wheel) AfterFunc(delay time.Duration, fn func()) (*Timer, error) {
	delayNs, err := w.validateDelay(delay)
	if err != nil {
		return nil, err
	}
	return w.createDelay(delayNs, fn)
}

// Sleep waits for delay on the wheel or returns early if ctx is canceled or the wheel closes.
func (w *Wheel) Sleep(ctx context.Context, delay time.Duration) error {
	t, err := w.Create(delay)
	if err != nil {
		return err
	}
	return t.Wait(ctx)
}

type wheelTimeoutContext struct {
	parent   context.Context
	deadline time.Time
	done     chan struct{}
	once     sync.Once
	mu       sync.Mutex
	err      error
}

func (c *wheelTimeoutContext) Deadline() (time.Time, bool) {
	if pd, ok := c.parent.Deadline(); ok && pd.Before(c.deadline) {
		return pd, true
	}
	return c.deadline, true
}

func (c *wheelTimeoutContext) Done() <-chan struct{} { return c.done }

func (c *wheelTimeoutContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *wheelTimeoutContext) Value(key any) any { return c.parent.Value(key) }

func (c *wheelTimeoutContext) finish(err error) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = err
		c.mu.Unlock()
		close(c.done)
	})
}

// WithTimeout returns a derived context bounded by delay on this wheel, propagating
// context.DeadlineExceeded on timer expiry and ErrWheelClosed if the wheel closes first.
func (w *Wheel) WithTimeout(ctx context.Context, delay time.Duration) (context.Context, context.CancelFunc, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tm, err := w.Create(delay)
	if err != nil {
		return nil, nil, err
	}
	tc := &wheelTimeoutContext{
		parent:   ctx,
		deadline: time.Now().Add(delay),
		done:     make(chan struct{}),
	}
	stopParent := context.AfterFunc(ctx, func() {
		tm.Cancel()
		tc.finish(ctx.Err())
	})
	go func() {
		waitErr := tm.Wait(ctx)
		stopParent()
		switch {
		case waitErr == nil:
			tc.finish(context.DeadlineExceeded)
		case errors.Is(waitErr, ErrWheelClosed):
			tc.finish(ErrWheelClosed)
		case errors.Is(waitErr, ErrTimerCanceled):
			tc.finish(context.Canceled)
		default:
			tc.finish(waitErr)
		}
	}()
	cancel := func() {
		stopParent()
		tm.Cancel()
		tc.finish(context.Canceled)
	}
	return tc, cancel, nil
}

func (w *Wheel) createDelay(delayNs uint64, callback func()) (*Timer, error) {
	w.mu.Lock()
	if err := w.requireRunningLocked(); err != nil {
		w.mu.Unlock()
		return nil, err
	}
	var expiredCBs []func()
	deadlineTick := w.advanceAndComputeDeadlineLocked(delayNs, &expiredCBs)
	t := &Timer{
		wheel:        w,
		id:           w.nextTimerID,
		deadlineTick: deadlineTick,
		generation:   1,
		active:       true,
		doneCh:       make(chan struct{}),
		callback:     callback,
	}
	w.nextTimerID++
	w.insertLocked(t, deadlineTick, t.generation)
	w.pokeLocked()
	w.mu.Unlock()

	dispatchCallbacks(expiredCBs)
	return t, nil
}

func (w *Wheel) rescheduleDelay(t *Timer, delayNs uint64) error {
	w.mu.Lock()
	if err := w.requireRunningLocked(); err != nil {
		w.mu.Unlock()
		return err
	}
	var expiredCBs []func()
	deadlineTick := w.advanceAndComputeDeadlineLocked(delayNs, &expiredCBs)
	if !t.active {
		w.mu.Unlock()
		dispatchCallbacks(expiredCBs)
		return ErrTimerNotActive
	}
	w.removeLocked(t)
	t.generation++
	t.deadlineTick = deadlineTick
	t.hasExpired = false
	t.expired = false
	t.expiredGen = 0
	t.consumed = false
	w.insertLocked(t, t.deadlineTick, t.generation)
	w.pokeLocked()
	w.mu.Unlock()

	dispatchCallbacks(expiredCBs)
	return nil
}

// advanceAndComputeDeadlineLocked advances the wheel to the current monotonic tick and computes
// currentTick + max(1, ceil(delay / tick)), matching 0.3 timer/wheel/wheel.py:323-327.
func (w *Wheel) advanceAndComputeDeadlineLocked(delayNs uint64, callbacks *[]func()) uint64 {
	w.advanceToLocked(w.nowTickLocked(), callbacks)
	if delayNs == 0 {
		return w.currentTick + 1
	}
	tickNs := uint64(w.tickNs)
	deltaTicks := (delayNs + tickNs - 1) / tickNs
	if deltaTicks == 0 {
		deltaTicks = 1
	}
	if deltaTicks > maxDelayTicks {
		deltaTicks = maxDelayTicks
	}
	return w.currentTick + deltaTicks
}

func (w *Wheel) run() {
	if w.lockOSThread {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
	}
	defer close(w.doneCh)

	tickTimer := time.NewTimer(w.tick)
	if !tickTimer.Stop() {
		select {
		case <-tickTimer.C:
		default:
		}
	}
	defer tickTimer.Stop()

	for {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		if len(w.entries) == 0 {
			w.mu.Unlock()
			select {
			case <-w.stopCh:
				return
			case <-w.pokeCh:
			}
			continue
		}

		var callbacks []func()
		w.advanceToLocked(w.nowTickLocked(), &callbacks)
		hasEntries := len(w.entries) > 0
		var waitDur time.Duration
		if hasEntries {
			nextTickNs := int64(w.currentTick+1) * w.tickNs
			remNs := nextTickNs - w.nowNsFn()
			if remNs > 0 {
				waitDur = time.Duration(remNs)
			}
		}
		w.mu.Unlock()

		dispatchCallbacks(callbacks)

		if !hasEntries {
			continue
		}
		if waitDur <= 0 {
			continue
		}

		tickTimer.Reset(waitDur)
		select {
		case <-w.stopCh:
			if !tickTimer.Stop() {
				select {
				case <-tickTimer.C:
				default:
				}
			}
			return
		case <-tickTimer.C:
		}
	}
}

func (w *Wheel) pokeLocked() {
	select {
	case w.pokeCh <- struct{}{}:
	default:
	}
}

func (w *Wheel) nowTickLocked() uint64 {
	ns := w.nowNsFn()
	if ns <= 0 || w.tickNs <= 0 {
		return 0
	}
	return uint64(ns / w.tickNs)
}

func (w *Wheel) advanceToLocked(targetTick uint64, callbacks *[]func()) {
	if targetTick <= w.currentTick {
		return
	}
	elapsed := targetTick - w.currentTick
	if elapsed >= nearSize && elapsed > uint64(len(w.entries)) {
		w.rebuildLocked(targetTick, callbacks)
		return
	}
	for w.currentTick < targetTick {
		w.currentTick++
		if w.currentTick&(nearSize-1) == 0 {
			w.cascadeLocked(0, callbacks)
		}
		w.expireNearLocked(int(w.currentTick&(nearSize-1)), callbacks)
	}
}

func (w *Wheel) rebuildLocked(targetTick uint64, callbacks *[]func()) {
	entries := make([]*wheelEntry, 0, len(w.entries))
	for _, e := range w.entries {
		entries = append(entries, e)
	}
	clear(w.entries)
	for i := range w.near {
		clear(w.near[i])
	}
	for l := range w.levels {
		for s := range w.levels[l] {
			clear(w.levels[l][s])
		}
	}
	w.currentTick = targetTick
	for _, e := range entries {
		if e.deadlineTick <= targetTick {
			e.timer.expireLocked(e.generation, callbacks)
		} else {
			w.insertLocked(e.timer, e.deadlineTick, e.generation)
		}
	}
}

func (w *Wheel) cascadeLocked(levelIndex int, callbacks *[]func()) {
	shift := nearBits + levelIndex*levelBits
	slot := int((w.currentTick >> shift) & (levelSize - 1))
	bucket := w.levels[levelIndex][slot]
	entries := make([]*wheelEntry, 0, len(bucket))
	for _, e := range bucket {
		entries = append(entries, e)
	}
	clear(bucket)
	for _, e := range entries {
		delete(w.entries, e.timer.id)
		if e.deadlineTick <= w.currentTick {
			e.timer.expireLocked(e.generation, callbacks)
		} else {
			w.insertLocked(e.timer, e.deadlineTick, e.generation)
		}
	}
	if slot == 0 && levelIndex+1 < levelCount {
		w.cascadeLocked(levelIndex+1, callbacks)
	}
}

func (w *Wheel) expireNearLocked(slot int, callbacks *[]func()) {
	bucket := w.near[slot]
	entries := make([]*wheelEntry, 0, len(bucket))
	for _, e := range bucket {
		entries = append(entries, e)
	}
	clear(bucket)
	for _, e := range entries {
		delete(w.entries, e.timer.id)
		if e.deadlineTick <= w.currentTick {
			e.timer.expireLocked(e.generation, callbacks)
		} else {
			w.insertLocked(e.timer, e.deadlineTick, e.generation)
		}
	}
}

func (w *Wheel) insertLocked(t *Timer, deadlineTick uint64, generation uint64) {
	var delta uint64
	if deadlineTick > w.currentTick {
		delta = deadlineTick - w.currentTick
	}
	var level, slot int
	var bucket map[uint64]*wheelEntry
	if delta < nearSize {
		level = -1
		slot = int(deadlineTick & (nearSize - 1))
		bucket = w.near[slot]
	} else {
		level = (bits.Len64(delta) - nearBits - 1) / levelBits
		if level >= levelCount {
			level = levelCount - 1
		}
		shift := nearBits + level*levelBits
		slot = int((deadlineTick >> shift) & (levelSize - 1))
		bucket = w.levels[level][slot]
	}
	entry := &wheelEntry{
		timer:        t,
		deadlineTick: deadlineTick,
		generation:   generation,
		level:        level,
		slot:         slot,
	}
	bucket[t.id] = entry
	w.entries[t.id] = entry
}

func (w *Wheel) removeLocked(t *Timer) {
	entry, ok := w.entries[t.id]
	if !ok {
		return
	}
	delete(w.entries, t.id)
	if entry.level == -1 {
		delete(w.near[entry.slot], t.id)
	} else {
		delete(w.levels[entry.level][entry.slot], t.id)
	}
}

func (w *Wheel) validateDelay(delay time.Duration) (uint64, error) {
	if delay < 0 {
		return 0, ErrInvalidDelay
	}
	if delay == 0 {
		return 0, nil
	}
	delayNs := uint64(delay)
	ticks := (delayNs + uint64(w.tickNs) - 1) / uint64(w.tickNs)
	if ticks > maxDelayTicks {
		return 0, ErrInvalidDelay
	}
	return delayNs, nil
}

func (w *Wheel) validateDelayMs(delayMs int64) (uint64, error) {
	if delayMs < 0 {
		return 0, ErrInvalidDelay
	}
	if delayMs == 0 {
		return 0, nil
	}
	uDelayMs := uint64(delayMs)
	if uDelayMs > (^uint64(0))/uint64(time.Millisecond) {
		return 0, ErrInvalidDelay
	}
	delayNs := uDelayMs * uint64(time.Millisecond)
	ticks := (delayNs + uint64(w.tickNs) - 1) / uint64(w.tickNs)
	if ticks > maxDelayTicks {
		return 0, ErrInvalidDelay
	}
	return delayNs, nil
}

func (w *Wheel) requireRunningLocked() error {
	if w.closed {
		return ErrWheelClosed
	}
	return nil
}

func dispatchCallbacks(callbacks []func()) {
	for _, cb := range callbacks {
		if cb != nil {
			go cb()
		}
	}
}
