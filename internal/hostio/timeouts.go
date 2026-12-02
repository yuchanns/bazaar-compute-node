package hostio

import (
	"context"
	"errors"
	"io"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/spacenet/runtime"
)

type connectTimeoutKey struct{}

var errReadTimeout = errors.New("io: read timed out")

func withConnectTimeout(ctx context.Context, dur time.Duration) context.Context {
	if dur <= 0 {
		return ctx
	}
	return context.WithValue(ctx, connectTimeoutKey{}, dur)
}

func connectTimeoutFromContext(ctx context.Context) (time.Duration, bool) {
	dur, ok := ctx.Value(connectTimeoutKey{}).(time.Duration)
	return dur, ok && dur > 0
}

func optTimeout(opts table, key string) (int64, time.Duration, error) {
	ms := field[int64](opts, key)
	dur, err := timeoutDuration(ms)
	if err != nil {
		return 0, 0, err
	}
	return ms, dur, nil
}

// readTimeoutGuard applies a per-read idle timeout to HTTP response headers via
// httptrace (armed when the request has been written and disarmed on the first
// response byte so redirects each get a fresh read budget) without imposing a
// whole-operation deadline.
type readTimeoutGuard struct {
	timer    *runtime.TimerManager
	dur      time.Duration
	ms       int64
	cancel   context.CancelCauseFunc
	mu       sync.Mutex
	handle   *runtime.TimerHandle
	closed   bool
	timedOut atomic.Bool
}

func newReadTimeoutGuard(tm *runtime.TimerManager, ms int64, dur time.Duration, cancel context.CancelCauseFunc) *readTimeoutGuard {
	return &readTimeoutGuard{
		timer:  tm,
		dur:    dur,
		ms:     ms,
		cancel: cancel,
	}
}

func (g *readTimeoutGuard) armHeader() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	if g.handle != nil {
		g.handle.Cancel()
		g.handle = nil
	}
	var current *runtime.TimerHandle
	handle, err := g.timer.After(g.dur, func() {
		g.mu.Lock()
		if g.closed || g.handle != current {
			g.mu.Unlock()
			return
		}
		g.handle = nil
		g.timedOut.Store(true)
		g.mu.Unlock()
		g.cancel(errReadTimeout)
	})
	if err != nil {
		return
	}
	current = handle
	g.handle = handle
}

func (g *readTimeoutGuard) disarmHeader() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.handle != nil {
		g.handle.Cancel()
		g.handle = nil
	}
}

func (g *readTimeoutGuard) finishHeaders() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	if g.handle != nil {
		g.handle.Cancel()
		g.handle = nil
	}
}

func (g *readTimeoutGuard) clientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				g.armHeader()
			}
		},
	}
}

func (g *readTimeoutGuard) timeoutErr() error {
	if g.timedOut.Load() {
		return codef(CodeTimeout, "io: read timed out after %dms", g.ms)
	}
	return nil
}

// idleReadCloser enforces a per-Read idle timeout on an HTTP response body by
// canceling the request context if any Read blocks longer than dur.
type idleReadCloser struct {
	base   io.ReadCloser
	timer  *runtime.TimerManager
	dur    time.Duration
	ms     int64
	cancel context.CancelCauseFunc
}

func (r *idleReadCloser) Read(p []byte) (int, error) {
	var done atomic.Bool
	handle, err := r.timer.After(r.dur, func() {
		if done.CompareAndSwap(false, true) {
			r.cancel(errReadTimeout)
		}
	})
	if err != nil {
		return 0, err
	}
	n, readErr := r.base.Read(p)
	if !done.CompareAndSwap(false, true) {
		return n, codef(CodeTimeout, "io: read timed out after %dms", r.ms)
	}
	handle.Cancel()
	return n, readErr
}

func (r *idleReadCloser) Close() error {
	return r.base.Close()
}
