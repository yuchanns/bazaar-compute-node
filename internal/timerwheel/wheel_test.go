package timerwheel

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestTimerWaiterLifecycle(t *testing.T) {
	w := New()
	if err := w.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// 1. Delay 0 expires on the next driver tick.
	tm, err := w.Create(0)
	if err != nil {
		t.Fatalf("Create(0) failed: %v", err)
	}
	if err := tm.Wait(ctx); err != nil {
		t.Fatalf("Wait(0) failed: %v", err)
	}
	if tm.Active() {
		t.Fatal("expected expired timer to be inactive")
	}
	if gen, ok := tm.ExpiredGeneration(); !ok || gen != 1 {
		t.Fatalf("expected expired generation 1, got (%d, %v)", gen, ok)
	}
	if err := tm.Wait(ctx); !errors.Is(err, ErrTimerConsumed) {
		t.Fatalf("expected ErrTimerConsumed on second Wait, got %v", err)
	}

	// 2. Reset keeps the waiter alive and moves the deadline forward.
	tm2, err := w.Create(30 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	waitErrCh := make(chan error, 1)
	go func() {
		waitErrCh <- tm2.Wait(ctx)
	}()
	time.Sleep(5 * time.Millisecond)
	if err := tm2.Reset(100 * time.Millisecond); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
	if tm2.Generation() != 2 || !tm2.Active() {
		t.Fatalf("expected generation=2 active=true after Reset, got gen=%d active=%v", tm2.Generation(), tm2.Active())
	}
	select {
	case err := <-waitErrCh:
		t.Fatalf("timer fired prematurely before reset deadline: err=%v", err)
	case <-time.After(45 * time.Millisecond):
	}
	select {
	case err := <-waitErrCh:
		if err != nil {
			t.Fatalf("reset timer Wait failed: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for reset timer")
	}
	if gen, ok := tm2.ExpiredGeneration(); !ok || gen != 2 {
		t.Fatalf("expected expired generation 2, got (%d, %v)", gen, ok)
	}

	// 3. Single waiter enforced; Cancel wakes the waiter with ErrTimerCanceled.
	tm3, err := w.Create(200 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- tm3.Wait(ctx)
	}()
	// Wait until first waiter enters Wait.
	deadline := time.Now().Add(time.Second)
	for {
		w.mu.Lock()
		waiting := tm3.waiting
		w.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first waiter did not register")
		}
		time.Sleep(time.Millisecond)
	}
	if err := tm3.Wait(ctx); !errors.Is(err, ErrTimerAlreadyWaited) {
		t.Fatalf("expected ErrTimerAlreadyWaited, got %v", err)
	}
	if !tm3.Cancel() {
		t.Fatal("expected Cancel() to return true for active timer")
	}
	if err := <-firstDone; !errors.Is(err, ErrTimerCanceled) {
		t.Fatalf("expected ErrTimerCanceled, got %v", err)
	}

	// 4. Canceling Wait's context cancels the timer and removes its entry from the wheel.
	tm4, err := w.Create(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	wctx, wcancel := context.WithCancel(ctx)
	cancelDone := make(chan error, 1)
	go func() {
		cancelDone <- tm4.Wait(wctx)
	}()
	time.Sleep(10 * time.Millisecond)
	wcancel()
	if err := <-cancelDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if tm4.Active() {
		t.Fatal("expected context-canceled timer to become inactive")
	}
	w.mu.Lock()
	remEntries := len(w.entries)
	w.mu.Unlock()
	if remEntries != 0 {
		t.Fatalf("expected 0 entries remaining in wheel, got %d", remEntries)
	}

	// 5. Stale generation cannot expire a timer that was reset.
	tm5, err := w.Create(200 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	staleGen := tm5.Generation()
	if err := tm5.Reset(200 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	var cbs []func()
	tm5.expireLocked(staleGen, &cbs)
	w.mu.Unlock()
	if !tm5.Active() {
		t.Fatal("stale generation should not expire reset timer")
	}
	if _, ok := tm5.ExpiredGeneration(); ok {
		t.Fatal("stale generation should not set expiredGen")
	}
	tm5.Cancel()
}

func TestClosingWheelWakesWaitersAndRejectsNewTimers(t *testing.T) {
	w := StartNew()
	canceledTimer, err := w.Create(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	closedTimer, err := w.Create(time.Second)
	if err != nil {
		t.Fatal(err)
	}

	canceledCh := make(chan error, 1)
	closedCh := make(chan error, 1)
	go func() { canceledCh <- canceledTimer.Wait(context.Background()) }()
	go func() { closedCh <- closedTimer.Wait(context.Background()) }()
	time.Sleep(10 * time.Millisecond)

	canceledTimer.Cancel()
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Idempotent second Close.
	if err := w.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	if err := <-canceledCh; !errors.Is(err, ErrTimerCanceled) {
		t.Fatalf("expected ErrTimerCanceled, got %v", err)
	}
	if err := <-closedCh; !errors.Is(err, ErrWheelClosed) {
		t.Fatalf("expected ErrWheelClosed, got %v", err)
	}
	if _, err := w.Create(10 * time.Millisecond); !errors.Is(err, ErrWheelClosed) {
		t.Fatalf("expected ErrWheelClosed after Close, got %v", err)
	}
}

func TestWheelLevelPlacementCascadeAndRebuild(t *testing.T) {
	var fakeNs atomic.Int64
	w := New(Options{
		Tick:         DefaultTick,
		LockOSThread: new(false),
		nowNs:        func() int64 { return fakeNs.Load() },
	})
	// Mark started without spinning the real wall-clock driver for deterministic tick stepping.
	w.mu.Lock()
	w.started = true
	w.currentTick = 0
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.started = false
		w.mu.Unlock()
		_ = w.Close()
	}()

	// 1. Each delay lands on its expected hierarchical level.
	cases := []struct {
		expectedLevel int
		delayTicks    uint64
	}{
		{-1, 255},
		{0, 256},
		{1, 1 << 14},
		{2, 1 << 20},
		{3, 1 << 26},
		{3, maxDelayTicks},
	}
	for _, tc := range cases {
		tm, err := w.CreateMs(int64(tc.delayTicks) * w.TickMs())
		if err != nil {
			t.Fatalf("CreateMs(ticks=%d) failed: %v", tc.delayTicks, err)
		}
		w.mu.Lock()
		gotLevel := w.entries[tm.id].level
		w.mu.Unlock()
		if gotLevel != tc.expectedLevel {
			t.Fatalf("ticks=%d: got level %d, want %d", tc.delayTicks, gotLevel, tc.expectedLevel)
		}
		tm.Cancel()
	}

	// 2. Cross-level reset removes entry cleanly from higher level bucket and places in near ring.
	tmReset, err := w.CreateMs((1 << 26) * w.TickMs())
	if err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	if w.entries[tmReset.id].level != 3 {
		w.mu.Unlock()
		t.Fatalf("expected level 3, got %d", w.entries[tmReset.id].level)
	}
	w.mu.Unlock()
	if err := tmReset.Reset(10 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	if w.entries[tmReset.id].level != -1 {
		w.mu.Unlock()
		t.Fatalf("expected level -1 after reset, got %d", w.entries[tmReset.id].level)
	}
	for l := range w.levels {
		for s := range w.levels[l] {
			if _, exists := w.levels[l][s][tmReset.id]; exists {
				w.mu.Unlock()
				t.Fatalf("stale entry remained in level %d slot %d", l, s)
			}
		}
	}
	w.mu.Unlock()
	tmReset.Cancel()

	// 3. Cascading from level 0 into near ring expires on exact deadline tick.
	tmCasc, err := w.CreateMs(256 * w.TickMs())
	if err != nil {
		t.Fatal(err)
	}
	deadlineTick := tmCasc.deadlineTick
	w.mu.Lock()
	var cbs []func()
	w.advanceToLocked(deadlineTick-1, &cbs)
	w.mu.Unlock()
	if !tmCasc.Active() {
		t.Fatal("timer expired 1 tick early")
	}
	w.mu.Lock()
	w.advanceToLocked(deadlineTick, &cbs)
	w.mu.Unlock()
	if tmCasc.Active() {
		t.Fatal("timer failed to expire on exact deadline tick after cascade")
	}
	if err := tmCasc.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after cascade expiry failed: %v", err)
	}

	// 4. Large catch-up jump expires due timers and rebuilds retained ones accurately.
	fakeNs.Store(int64(w.currentTick) * w.tickNs)
	exp, err := w.Create(10 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ret, err := w.Create(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	retDeadline := ret.deadlineTick
	w.mu.Lock()
	w.advanceToLocked(w.currentTick+300, &cbs)
	w.mu.Unlock()
	if exp.Active() {
		t.Fatal("expected due timer to expire during rebuild")
	}
	if !ret.Active() {
		t.Fatal("expected future timer to remain active after rebuild")
	}
	w.mu.Lock()
	if w.entries[ret.id].deadlineTick != retDeadline {
		w.mu.Unlock()
		t.Fatalf("rebuilt deadline mismatch: got %d, want %d", w.entries[ret.id].deadlineTick, retDeadline)
	}
	w.mu.Unlock()
	ret.Cancel()
}

func TestWheelRejectsInvalidDelaysAndSupportsAfterFunc(t *testing.T) {
	w := New()
	if _, err := w.Create(10 * time.Millisecond); !errors.Is(err, ErrWheelNotStarted) {
		t.Fatalf("expected ErrWheelNotStarted before Start, got %v", err)
	}
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if _, err := w.Create(-1); !errors.Is(err, ErrInvalidDelay) {
		t.Fatalf("expected ErrInvalidDelay for negative duration, got %v", err)
	}
	if _, err := w.CreateMs(-1); !errors.Is(err, ErrInvalidDelay) {
		t.Fatalf("expected ErrInvalidDelay for negative ms, got %v", err)
	}
	if _, err := w.CreateMs((1 << 32) * w.TickMs()); !errors.Is(err, ErrInvalidDelay) {
		t.Fatalf("expected ErrInvalidDelay above horizon, got %v", err)
	}

	fired := make(chan struct{}, 1)
	tm, err := w.AfterFunc(25*time.Millisecond, func() {
		fired <- struct{}{}
	})
	if err != nil {
		t.Fatalf("AfterFunc failed: %v", err)
	}
	select {
	case <-fired:
	case <-time.After(time.Second):
		t.Fatal("AfterFunc did not fire")
	}
	if tm.Cancel() {
		t.Fatal("Cancel after AfterFunc fired should return false")
	}
	if err := tm.Err(); err != nil {
		t.Fatalf("Cancel after normal expiry must preserve nil Err(), got %v", err)
	}
}

func TestTimerDeadlineRoundsAbsoluteTargetUpBetweenTicks(t *testing.T) {
	var fakeNs atomic.Int64
	w := New(Options{
		Tick:         DefaultTick, // 10ms
		LockOSThread: new(false),
		nowNs:        func() int64 { return fakeNs.Load() },
	})
	w.mu.Lock()
	w.started = true
	w.currentTick = 0
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.started = false
		w.mu.Unlock()
		_ = w.Close()
	}()

	// Creating a 10ms timer at wheel time 9ms must schedule for tick 2 (20ms), never tick 1 (10ms = only 1ms later).
	fakeNs.Store(int64(9 * time.Millisecond))
	tm, err := w.Create(10 * time.Millisecond)
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if got := tm.DeadlineMs(); got != 20 {
		t.Fatalf("expected deadline 20ms for 10ms timer created at 9ms, got %dms", got)
	}

	// Advancing to tick 1 (10ms) must NOT expire the timer early.
	w.mu.Lock()
	var cbs []func()
	w.advanceToLocked(1, &cbs)
	w.mu.Unlock()
	if !tm.Active() {
		t.Fatal("timer expired prematurely at 10ms (only 1ms after creation at 9ms)")
	}

	// Resetting at wheel time 19ms for 10ms must move deadline to tick 3 (30ms), never tick 2 (20ms).
	fakeNs.Store(int64(19 * time.Millisecond))
	if err := tm.Reset(10 * time.Millisecond); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}
	if got := tm.DeadlineMs(); got != 30 {
		t.Fatalf("expected deadline 30ms after Reset(10ms) at 19ms, got %dms", got)
	}

	// Exact tick boundary (20ms) + 10ms -> tick 3 (30ms) with no extra tick inflation.
	fakeNs.Store(int64(20 * time.Millisecond))
	tmExact, err := w.Create(10 * time.Millisecond)
	if err != nil {
		t.Fatalf("Create at exact tick failed: %v", err)
	}
	if got := tmExact.DeadlineMs(); got != 30 {
		t.Fatalf("expected exact deadline 30ms at 20ms+10ms, got %dms", got)
	}

	tm.Cancel()
	tmExact.Cancel()
}
