// Package timer is the node's single time source: a hierarchical timing wheel owned
// by the .timer service.
package timer

import (
	"errors"
	"math/bits"
	"slices"
)

const (
	tickMs     = 10
	nearBits   = 8
	nearSize   = 1 << nearBits
	levelBits  = 6
	levelSize  = 1 << levelBits
	levelCount = 4

	maxDelayTicks = (1 << (nearBits + levelBits*levelCount)) - 1
	// MaxDelayMs is the longest delay a timer accepts.
	MaxDelayMs = maxDelayTicks * tickMs
)

// ErrDelay rejects a delay outside 0..MaxDelayMs.
var ErrDelay = errors.New("timer: delay is negative or exceeds the wheel horizon")

type entry[K comparable] struct {
	key      K
	deadline uint64
	level    int
	slot     int
}

// wheel keeps pending deadlines keyed by K. It is not safe for concurrent use; the
// .timer service is its only user.
type wheel[K comparable] struct {
	current uint64
	near    [nearSize]map[K]*entry[K]
	levels  [levelCount][levelSize]map[K]*entry[K]
	entries map[K]*entry[K]
}

func newWheel[K comparable](now uint64) *wheel[K] {
	w := &wheel[K]{current: now, entries: map[K]*entry[K]{}}
	for i := range w.near {
		w.near[i] = map[K]*entry[K]{}
	}
	for l := range w.levels {
		for s := range w.levels[l] {
			w.levels[l][s] = map[K]*entry[K]{}
		}
	}
	return w
}

func (w *wheel[K]) len() int { return len(w.entries) }

// add moves the wheel to now, then schedules key delayMs later, replacing any deadline
// it already has. It returns the keys that expired while the wheel moved.
func (w *wheel[K]) add(key K, delayMs int64, now uint64) ([]K, error) {
	if delayMs < 0 || delayMs > MaxDelayMs {
		return nil, ErrDelay
	}
	expired := slices.DeleteFunc(w.advance(now), func(k K) bool { return k == key })
	w.remove(key)
	w.insert(key, w.current+max(1, uint64((delayMs+tickMs-1)/tickMs)))
	return expired, nil
}

func (w *wheel[K]) remove(key K) {
	e, ok := w.entries[key]
	if !ok {
		return
	}
	delete(w.entries, key)
	if e.level < 0 {
		delete(w.near[e.slot], key)
	} else {
		delete(w.levels[e.level][e.slot], key)
	}
}

func (w *wheel[K]) insert(key K, deadline uint64) {
	e := &entry[K]{key: key, deadline: deadline, level: -1}
	if delta := deadline - w.current; deadline <= w.current || delta < nearSize {
		e.slot = int(deadline & (nearSize - 1))
		w.near[e.slot][key] = e
	} else {
		e.level = min((bits.Len64(delta)-nearBits-1)/levelBits, levelCount-1)
		e.slot = int((deadline >> (nearBits + e.level*levelBits)) & (levelSize - 1))
		w.levels[e.level][e.slot][key] = e
	}
	w.entries[key] = e
}

// advance moves the wheel to now and returns the keys whose deadline has passed.
func (w *wheel[K]) advance(now uint64) []K {
	if now <= w.current {
		return nil
	}
	var expired []K
	if elapsed := now - w.current; elapsed >= nearSize && elapsed > uint64(len(w.entries)) {
		return w.rebuild(now)
	}
	for w.current < now {
		w.current++
		if w.current&(nearSize-1) == 0 {
			w.cascade(0)
		}
		expired = w.expireNear(int(w.current&(nearSize-1)), expired)
	}
	return expired
}

func (w *wheel[K]) rebuild(now uint64) []K {
	entries := w.entries
	*w = *newWheel[K](now)
	var expired []K
	for key, e := range entries {
		if e.deadline <= now {
			expired = append(expired, key)
		} else {
			w.insert(key, e.deadline)
		}
	}
	return expired
}

func (w *wheel[K]) cascade(level int) {
	slot := (w.current >> (nearBits + level*levelBits)) & (levelSize - 1)
	bucket := w.levels[level][slot]
	w.levels[level][slot] = map[K]*entry[K]{}
	for key, e := range bucket {
		delete(w.entries, key)
		w.insert(key, e.deadline)
	}
	if slot == 0 && level+1 < levelCount {
		w.cascade(level + 1)
	}
}

func (w *wheel[K]) expireNear(slot int, expired []K) []K {
	bucket := w.near[slot]
	w.near[slot] = map[K]*entry[K]{}
	for key, e := range bucket {
		delete(w.entries, key)
		if e.deadline <= w.current {
			expired = append(expired, key)
		} else {
			w.insert(key, e.deadline)
		}
	}
	return expired
}
