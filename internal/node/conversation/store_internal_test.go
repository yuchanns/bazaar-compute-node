package conversation

import (
	"fmt"
	"sync"
	"testing"
)

func TestStoreReclaimsKeyLocks(t *testing.T) {
	s := NewStore(nil)
	for i := range 200 {
		unlock := s.lockKey(fmt.Sprintf("conv:%d", i))
		unlock()
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 25 {
				unlock := s.lockKeys([]string{"conv:b", "conv:a"})
				unlock()
			}
		})
	}
	wg.Wait()
	if got := s.activeLockCount(); got != 0 {
		t.Fatalf("expected all key locks reclaimed after release, got %d retained", got)
	}
}
