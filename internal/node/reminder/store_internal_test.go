package reminder

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestStoreReclaimsConvLocks(t *testing.T) {
	s := NewStore(nil, nil)
	for i := range 200 {
		unlock := s.lockConv(fmt.Sprintf("conv-%d", i))
		unlock()
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 25 {
				unlock := s.lockConv("conv-shared")
				unlock()
			}
		})
	}
	wg.Wait()
	if got := s.activeLockCount(); got != 0 {
		t.Fatalf("expected all conversation locks reclaimed after release, got %d retained", got)
	}
}

func TestClampWaitDelayDoesNotOverflowFarFuture(t *testing.T) {
	nowMs := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC).UnixMilli()
	farFutureMs := time.Date(2400, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	if got := clampWaitDelay(farFutureMs - nowMs); got != wallClockRecheck {
		t.Fatalf("expected far-future delay clamped to %v without overflow, got %v", wallClockRecheck, got)
	}
	if got := clampWaitDelay(500); got != 500*time.Millisecond {
		t.Fatalf("expected 500ms, got %v", got)
	}
	if got := clampWaitDelay(-10); got != 0 {
		t.Fatalf("expected 0 for negative remainingMs, got %v", got)
	}
}
