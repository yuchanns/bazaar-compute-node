package orchestrator

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
	"github.com/yuchanns/bazaar-compute-node/internal/upgrade"
)

const defaultVersionCheckTimeout = 15 * time.Second

type versionCheckState struct {
	available     string
	lastCheckedAt time.Time
}

// VersionWatcher polls GOPROXY (or an injected check function) on the shared TimerWheel
// so agents can announce newer bcn releases once per session without hitting GitHub rate limits.
type VersionWatcher struct {
	wheel          *timerwheel.Wheel
	currentVersion string
	interval       time.Duration
	checkFn        func(ctx context.Context) (*upgrade.Result, error)

	state atomic.Pointer[versionCheckState]

	runMu  sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// NewVersionWatcher creates a VersionWatcher bound to wheel and currentVersion.
func NewVersionWatcher(
	wheel *timerwheel.Wheel,
	currentVersion string,
	interval time.Duration,
	checkFn func(ctx context.Context) (*upgrade.Result, error),
) *VersionWatcher {
	if checkFn == nil {
		checkFn = func(ctx context.Context) (*upgrade.Result, error) {
			return upgrade.Check(ctx, upgrade.Options{
				CurrentVersion: currentVersion,
			})
		}
	}
	return &VersionWatcher{
		wheel:          wheel,
		currentVersion: currentVersion,
		interval:       interval,
		checkFn:        checkFn,
	}
}

// AvailableVersion returns the newer release seen by the last check, or "" if none is newer.
func (w *VersionWatcher) AvailableVersion() string {
	if w == nil {
		return ""
	}
	if st := w.state.Load(); st != nil {
		return st.available
	}
	return ""
}

// LastCheckedAt returns the timestamp of the last completed version check (zero if never run).
func (w *VersionWatcher) LastCheckedAt() time.Time {
	if w == nil {
		return time.Time{}
	}
	if st := w.state.Load(); st != nil {
		return st.lastCheckedAt
	}
	return time.Time{}
}

// Start launches the periodic version-check loop on the shared TimerWheel when interval > 0.
func (w *VersionWatcher) Start(ctx context.Context) {
	if w == nil || w.interval <= 0 || w.wheel == nil {
		return
	}
	w.runMu.Lock()
	if w.cancel != nil {
		w.runMu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	w.cancel = cancel
	w.done = done
	w.runMu.Unlock()

	go w.run(runCtx, done)
}

// Stop terminates the background version-check loop and waits for exit.
func (w *VersionWatcher) Stop() {
	if w == nil {
		return
	}
	w.runMu.Lock()
	cancel := w.cancel
	done := w.done
	w.cancel = nil
	w.done = nil
	w.runMu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// CheckNow executes a single bounded version check and updates cached state.
// A withdrawn release clears AvailableVersion rather than latching stale values.
func (w *VersionWatcher) CheckNow(ctx context.Context) (string, error) {
	if w == nil {
		return "", nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	checkCtx, cancel := context.WithTimeout(ctx, defaultVersionCheckTimeout)
	defer cancel()

	res, err := w.checkFn(checkCtx)
	if err != nil {
		return w.AvailableVersion(), err
	}
	avail := ""
	if res != nil {
		latest := strings.TrimPrefix(strings.TrimSpace(res.LatestVersion), "v")
		if latest != "" && !res.UpToDate && upgrade.CompareVersions(latest, w.currentVersion) > 0 {
			avail = latest
		}
	}
	w.state.Store(&versionCheckState{
		available:     avail,
		lastCheckedAt: time.Now().UTC(),
	})
	return avail, nil
}

func (w *VersionWatcher) run(ctx context.Context, done chan struct{}) {
	defer close(done)
	for {
		_, _ = w.CheckNow(ctx)
		if ctx.Err() != nil {
			return
		}
		if err := w.wheel.Sleep(ctx, w.interval); err != nil {
			return
		}
	}
}
