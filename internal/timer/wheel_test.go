package timer

import (
	"slices"
	"testing"
)

func TestWheelFiresEachDeadlineOnTime(t *testing.T) {
	delays := []int64{0, 10, 15, 2550, 2560, 2570, 655_350, 655_360, 167_772_160, 10_737_418_240, MaxDelayMs}
	w := newWheel[int](0)
	for i, d := range delays {
		if expired, err := w.add(i, d, 0); err != nil || len(expired) != 0 {
			t.Fatalf("add(%d) = %v, %v", d, expired, err)
		}
	}
	due := map[int]uint64{}
	for i, d := range delays {
		due[i] = uint64(max(1, (d+tickMs-1)/tickMs))
	}
	fired := map[int]uint64{}
	for _, d := range delays {
		at := uint64(max(1, (d+tickMs-1)/tickMs))
		for _, tick := range []uint64{at - 1, at} {
			for _, key := range w.advance(tick) {
				fired[key] = tick
			}
		}
	}
	for i, d := range delays {
		if fired[i] != due[i] {
			t.Fatalf("delay %dms fired at tick %d, want %d", d, fired[i], due[i])
		}
	}
	if w.len() != 0 {
		t.Fatalf("%d timers left", w.len())
	}
}

func TestWheelStepsThroughCascades(t *testing.T) {
	w := newWheel[int](0)
	deadlines := map[int]uint64{}
	for i, d := range []int64{25_600, 2_621_430, 1_000_000} {
		if _, err := w.add(i, d, 0); err != nil {
			t.Fatal(err)
		}
		deadlines[i] = uint64(d / tickMs)
	}
	for tick := uint64(1); tick <= 262_143; tick++ {
		for _, key := range w.advance(tick) {
			if deadlines[key] != tick {
				t.Fatalf("key %d fired at tick %d, want %d", key, tick, deadlines[key])
			}
			delete(deadlines, key)
		}
	}
	if len(deadlines) != 0 {
		t.Fatalf("not fired: %v", deadlines)
	}
}

func TestWheelReplaceAndRemove(t *testing.T) {
	w := newWheel[string](0)
	_, _ = w.add("a", 100, 0)
	_, _ = w.add("b", 100, 0)
	_, _ = w.add("a", 500, 0)
	w.remove("b")
	if got := w.advance(10); len(got) != 0 {
		t.Fatalf("fired %v at the replaced or removed deadline", got)
	}
	if got := w.advance(50); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("got %v", got)
	}
}

func TestWheelRejectsDelayOutOfRange(t *testing.T) {
	w := newWheel[int](0)
	for _, d := range []int64{-1, MaxDelayMs + 1} {
		if _, err := w.add(1, d, 0); err != ErrDelay {
			t.Fatalf("add(%d) err = %v", d, err)
		}
	}
}
