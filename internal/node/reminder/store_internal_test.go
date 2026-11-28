package reminder

import (
	"fmt"
	"sync"
	"testing"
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
