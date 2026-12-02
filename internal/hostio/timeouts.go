package hostio

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/spacenet/runtime"
)

type connectScopeKey struct{}

var (
	errConnectTimeout = errors.New("io: connect timed out")
	errReadTimeout    = errors.New("io: read timed out")
)

func optTimeout(opts table, key string) (int64, time.Duration, error) {
	ms := field[int64](opts, key)
	dur, err := timeoutDuration(ms)
	if err != nil {
		return 0, 0, err
	}
	return ms, dur, nil
}

// phaseConn wraps a dialed net.Conn so an HTTP/1.x request's header read guard
// can reset its idle read timer whenever wire bytes arrive without mutating the
// shared http.Transport.
type phaseConn struct {
	net.Conn
	headerGuard atomic.Pointer[readTimeoutGuard]
}

func (c *phaseConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		if g := c.headerGuard.Load(); g != nil {
			g.onWireProgress()
		}
	}
	return n, err
}

func unwrapPhaseConn(c net.Conn) *phaseConn {
	for c != nil {
		if pc, ok := c.(*phaseConn); ok {
			return pc
		}
		nc, ok := c.(interface{ NetConn() net.Conn })
		if !ok {
			return nil
		}
		c = nc.NetConn()
	}
	return nil
}

func isHTTP2Conn(c net.Conn) bool {
	if tc, ok := c.(*tls.Conn); ok {
		return tc.ConnectionState().NegotiatedProtocol == "h2"
	}
	return false
}

// connectScope tracks a single request's connection-establishment budget
// (DNS + TCP dial + TLS handshake) across redirects while releasing the timer
// as soon as the connection is established (GotConn) so HTTP response headers
// and WebSocket 101 upgrades are not capped by connect_timeout_ms.
type connectScope struct {
	timer *runtime.TimerManager
	ms    int64
	dur   time.Duration

	timedOut atomic.Bool

	mu         sync.Mutex
	generation uint64
	settledGen uint64
	closed     bool
	attempts   []*connectAttempt
}

type connectAttempt struct {
	scope  *connectScope
	gen    uint64
	cancel context.CancelCauseFunc

	mu       sync.Mutex
	handle   *runtime.TimerHandle
	conn     net.Conn
	disarmed bool
}

func newConnectScope(tm *runtime.TimerManager, ms int64, dur time.Duration) *connectScope {
	return &connectScope{
		timer: tm,
		ms:    ms,
		dur:   dur,
	}
}

func withConnectScope(ctx context.Context, scope *connectScope) context.Context {
	if scope == nil {
		return ctx
	}
	return context.WithValue(ctx, connectScopeKey{}, scope)
}

func connectScopeFromContext(ctx context.Context) *connectScope {
	scope, _ := ctx.Value(connectScopeKey{}).(*connectScope)
	return scope
}

// beginHop starts a fresh redirect/connection hop so each hop gets its own
// connection-establishment budget.
func (s *connectScope) beginHop() {
	s.mu.Lock()
	s.generation++
	prev := s.attempts
	s.attempts = nil
	s.mu.Unlock()
	for _, a := range prev {
		a.disarm()
	}
}

// startAttempt arms one continuous timer covering DNS, TCP dial, and TLS
// handshake for a new DialContext attempt.
func (s *connectScope) startAttempt(parent context.Context) (*connectAttempt, context.Context, error) {
	dialCtx, cancel := context.WithCancelCause(parent)
	s.mu.Lock()
	if s.closed || s.settledGen == s.generation && s.generation > 0 {
		s.mu.Unlock()
		return &connectAttempt{scope: s, cancel: cancel, disarmed: true}, dialCtx, nil
	}
	a := &connectAttempt{
		scope:  s,
		gen:    s.generation,
		cancel: cancel,
	}
	s.attempts = append(s.attempts, a)
	s.mu.Unlock()

	handle, err := s.timer.After(s.dur, func() {
		a.mu.Lock()
		if a.disarmed {
			a.mu.Unlock()
			return
		}
		a.disarmed = true
		conn := a.conn
		a.mu.Unlock()

		s.timedOut.Store(true)
		a.cancel(errConnectTimeout)
		if conn != nil {
			_ = conn.Close()
		}
	})
	if err != nil {
		a.disarm()
		return nil, nil, err
	}
	a.mu.Lock()
	if a.disarmed {
		a.mu.Unlock()
		handle.Cancel()
	} else {
		a.handle = handle
		a.mu.Unlock()
	}
	return a, dialCtx, nil
}

// attachConn hands the freshly dialed TCP conn to the attempt so if the TLS
// handshake stalls past connect_timeout_ms the timer closes it immediately.
func (a *connectAttempt) attachConn(conn net.Conn) bool {
	a.mu.Lock()
	if a.disarmed {
		a.mu.Unlock()
		return false
	}
	a.conn = conn
	a.mu.Unlock()
	return true
}

func (a *connectAttempt) disarm() {
	a.mu.Lock()
	if a.disarmed {
		a.mu.Unlock()
		return
	}
	a.disarmed = true
	handle := a.handle
	a.handle = nil
	a.conn = nil
	a.mu.Unlock()
	if handle != nil {
		handle.Cancel()
	}
	if a.cancel != nil {
		a.cancel(nil)
	}
}

// markConnected disarms all active connect timers for the current hop once
// net/http has acquired (and TLS-handshaked) its connection.
func (s *connectScope) markConnected() {
	s.mu.Lock()
	s.settledGen = s.generation
	prev := s.attempts
	s.attempts = nil
	s.mu.Unlock()
	for _, a := range prev {
		a.disarm()
	}
}

func (s *connectScope) finish() {
	s.mu.Lock()
	s.closed = true
	prev := s.attempts
	s.attempts = nil
	s.mu.Unlock()
	for _, a := range prev {
		a.disarm()
	}
}

func (s *connectScope) timeoutErr(outerCtx context.Context) error {
	if outerCtx.Err() == nil && s.timedOut.Load() {
		return codef(CodeTimeout, "io: connect timed out after %dms", s.ms)
	}
	return nil
}

// readTimeoutGuard applies a per-Read idle timeout to HTTP response headers via
// httptrace + phaseConn (armed at WroteRequest, reset whenever header bytes
// arrive on the wire, and disarmed on redirects or once Do returns) without
// imposing a whole-operation deadline.
type readTimeoutGuard struct {
	timer    *runtime.TimerManager
	dur      time.Duration
	ms       int64
	cancel   context.CancelCauseFunc
	mu       sync.Mutex
	conn     *phaseConn
	handle   *runtime.TimerHandle
	armed    bool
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

func (g *readTimeoutGuard) setConn(pc *phaseConn) {
	g.mu.Lock()
	prev := g.conn
	if g.closed {
		g.conn = nil
		g.mu.Unlock()
		if prev != nil {
			prev.headerGuard.CompareAndSwap(g, nil)
		}
		return
	}
	g.conn = pc
	g.mu.Unlock()
	if prev != nil && prev != pc {
		prev.headerGuard.CompareAndSwap(g, nil)
	}
	if pc != nil {
		pc.headerGuard.Store(g)
	}
}

func (g *readTimeoutGuard) armLocked() {
	if g.handle != nil {
		g.handle.Cancel()
		g.handle = nil
	}
	var current *runtime.TimerHandle
	handle, err := g.timer.After(g.dur, func() {
		g.mu.Lock()
		if g.closed || !g.armed || g.handle != current {
			g.mu.Unlock()
			return
		}
		g.handle = nil
		g.armed = false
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

func (g *readTimeoutGuard) startHeaderRead() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	pc := g.conn
	g.armed = true
	g.armLocked()
	g.mu.Unlock()
	if pc != nil {
		pc.headerGuard.Store(g)
	}
}

func (g *readTimeoutGuard) onWireProgress() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || !g.armed {
		return
	}
	g.armLocked()
}

func (g *readTimeoutGuard) disarmHeader() {
	g.mu.Lock()
	pc := g.conn
	g.conn = nil
	g.armed = false
	if g.handle != nil {
		g.handle.Cancel()
		g.handle = nil
	}
	g.mu.Unlock()
	if pc != nil {
		pc.headerGuard.CompareAndSwap(g, nil)
	}
}

func (g *readTimeoutGuard) finishHeaders() {
	g.mu.Lock()
	pc := g.conn
	g.conn = nil
	g.armed = false
	g.closed = true
	if g.handle != nil {
		g.handle.Cancel()
		g.handle = nil
	}
	g.mu.Unlock()
	if pc != nil {
		pc.headerGuard.CompareAndSwap(g, nil)
	}
}

func (g *readTimeoutGuard) timeoutErr() error {
	if g.timedOut.Load() {
		return codef(CodeTimeout, "io: read timed out after %dms", g.ms)
	}
	return nil
}

// attachPhaseTrace wires connectScope and/or readTimeoutGuard onto ctx via one
// httptrace.ClientTrace so connect_timeout_ms covers DNS+TCP+TLS and
// read_timeout_ms resets on every incoming header chunk across redirects.
func attachPhaseTrace(ctx context.Context, connect *connectScope, read *readTimeoutGuard) context.Context {
	if connect == nil && read == nil {
		return ctx
	}
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			if read != nil {
				read.disarmHeader()
			}
			if connect != nil {
				connect.beginHop()
			}
		},
		GotConn: func(info httptrace.GotConnInfo) {
			if connect != nil {
				connect.markConnected()
			}
			if read != nil {
				if isHTTP2Conn(info.Conn) {
					read.setConn(nil)
				} else {
					read.setConn(unwrapPhaseConn(info.Conn))
				}
			}
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if read != nil && info.Err == nil {
				read.startHeaderRead()
			}
		},
	}
	return httptrace.WithClientTrace(ctx, trace)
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
