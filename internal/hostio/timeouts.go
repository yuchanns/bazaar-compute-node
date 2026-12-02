package hostio

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/spacenet/runtime"
)

type phaseGuardKey struct{}

var (
	monoBase          = time.Now()
	errConnectTimeout = errors.New("io: connect timed out")
	errReadTimeout    = errors.New("io: read timed out")
)

// monoNowNS returns monotonic nanoseconds since process start (immune to wall-clock jumps).
func monoNowNS() int64 {
	return int64(time.Since(monoBase))
}

func optTimeout(opts table, key string) (int64, time.Duration, error) {
	ms := field[int64](opts, key)
	dur, err := timeoutDuration(ms)
	if err != nil {
		return 0, 0, err
	}
	return ms, dur, nil
}

// phaseConn wraps a dialed net.Conn and records monotonic wire-read progress
// lock-free so HTTP/1.1 header and compressed-body idle read checks observe raw
// socket progress before HTTP/gzip decoding without per-packet timers or locks.
type phaseConn struct {
	net.Conn
	lastReadNS atomic.Int64
}

func (c *phaseConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.lastReadNS.Store(monoNowNS())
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

type phaseTimeouts struct {
	connectMs  int64
	connectDur time.Duration
	readMs     int64
	readDur    time.Duration
}

func (p phaseTimeouts) enabled() bool {
	return p.connectDur > 0 || p.readDur > 0
}

// phaseGuard enforces per-phase timeouts on one HTTP or WebSocket request using
// a single mutex to coordinate timer callbacks, httptrace transitions, and
// cleanup of timed-out in-flight dials/TLS sockets:
//   - connectDur bounds GetConn..GotConn (DNS + TCP + TLS) without capping HTTP
//     response headers or WebSocket 101 upgrades.
//   - readDur bounds response headers and body with lazy idle checks against
//     phaseConn.lastReadNS (wire bytes before gzip/header decoding) and
//     lastReadNS (decoded body progress), rescheduling only when the timer fires.
type phaseGuard struct {
	timer  *runtime.TimerManager
	cfg    phaseTimeouts
	cancel context.CancelCauseFunc

	lastReadNS  atomic.Int64
	bodyActive  atomic.Bool
	inBodyRead  atomic.Bool
	timerPaused atomic.Bool

	mu          sync.Mutex
	conn        *phaseConn
	handle      *runtime.TimerHandle
	hop         uint64
	connecting  bool
	dialCancels []context.CancelFunc
	dialConns   []net.Conn
	reading     bool
	closed      bool
	timeoutKind string // "" | "connect" | "read"
}

func (s *service) withPhaseGuard(ctx context.Context, cfg phaseTimeouts) (context.Context, *phaseGuard, context.CancelCauseFunc) {
	if !cfg.enabled() {
		return ctx, nil, func(error) {}
	}
	reqCtx, cancel := context.WithCancelCause(ctx)
	g := &phaseGuard{
		timer:  s.node.Timer(),
		cfg:    cfg,
		cancel: cancel,
	}
	reqCtx = context.WithValue(reqCtx, phaseGuardKey{}, g)
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			g.onGetConn()
		},
		GotConn: func(info httptrace.GotConnInfo) {
			g.onGotConn(info.Conn)
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				g.onWroteRequest()
			}
		},
	}
	return httptrace.WithClientTrace(reqCtx, trace), g, cancel
}

func phaseGuardFromContext(ctx context.Context) *phaseGuard {
	g, _ := ctx.Value(phaseGuardKey{}).(*phaseGuard)
	return g
}

func (g *phaseGuard) cancelTimerLocked() {
	if g.handle != nil {
		g.handle.Cancel()
		g.handle = nil
	}
}

func (g *phaseGuard) takeDialsLocked() ([]context.CancelFunc, []net.Conn) {
	cancels := g.dialCancels
	conns := g.dialConns
	g.dialCancels = nil
	g.dialConns = nil
	return cancels, conns
}

func abortDials(cancels []context.CancelFunc, conns []net.Conn) {
	for _, cancel := range cancels {
		cancel()
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (g *phaseGuard) beginDial(parent context.Context) (context.Context, context.CancelFunc, uint64, bool) {
	dialCtx, cancel := context.WithCancel(parent)
	g.mu.Lock()
	if g.closed || g.timeoutKind != "" {
		g.mu.Unlock()
		cancel()
		return nil, nil, 0, false
	}
	hop := g.hop
	if g.connecting {
		g.dialCancels = append(g.dialCancels, cancel)
	}
	g.mu.Unlock()
	return dialCtx, cancel, hop, true
}

func (g *phaseGuard) attachDialConn(hop uint64, conn net.Conn) bool {
	g.mu.Lock()
	if g.closed || g.timeoutKind != "" {
		g.mu.Unlock()
		return false
	}
	if g.connecting && hop == g.hop {
		g.dialConns = append(g.dialConns, conn)
	}
	g.mu.Unlock()
	return true
}

func (g *phaseGuard) armConnectLocked(dur time.Duration) {
	g.cancelTimerLocked()
	var current *runtime.TimerHandle
	handle, err := g.timer.After(dur, func() {
		g.mu.Lock()
		if g.closed || g.handle != current {
			g.mu.Unlock()
			return
		}
		g.handle = nil
		g.connecting = false
		g.timeoutKind = "connect"
		cancels, conns := g.takeDialsLocked()
		g.mu.Unlock()
		abortDials(cancels, conns)
		g.cancel(errConnectTimeout)
	})
	if err != nil {
		return
	}
	current = handle
	g.handle = handle
}

func (g *phaseGuard) armReadLocked(dur time.Duration) {
	g.cancelTimerLocked()
	var current *runtime.TimerHandle
	handle, err := g.timer.After(dur, func() {
		g.mu.Lock()
		if g.closed || !g.reading || g.handle != current {
			g.mu.Unlock()
			return
		}
		if g.bodyActive.Load() && !g.inBodyRead.Load() {
			g.timerPaused.Store(true)
			if !g.inBodyRead.Load() {
				g.handle = nil
				g.mu.Unlock()
				return
			}
			g.timerPaused.Store(false)
		}
		last := g.lastReadNS.Load()
		if g.conn != nil {
			if wire := g.conn.lastReadNS.Load(); wire > last {
				last = wire
			}
		}
		elapsed := time.Duration(monoNowNS() - last)
		if elapsed < 0 {
			elapsed = 0
		}
		if elapsed < g.cfg.readDur {
			rem := g.cfg.readDur - elapsed
			if rem < time.Millisecond {
				rem = time.Millisecond
			}
			g.armReadLocked(rem)
			g.mu.Unlock()
			return
		}
		g.handle = nil
		g.reading = false
		g.timeoutKind = "read"
		g.mu.Unlock()
		g.cancel(errReadTimeout)
	})
	if err != nil {
		return
	}
	current = handle
	g.handle = handle
}

func (g *phaseGuard) onGetConn() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.hop++
	g.conn = nil
	g.reading = false
	g.connecting = true
	cancels, conns := g.takeDialsLocked()
	if g.cfg.connectDur > 0 {
		g.armConnectLocked(g.cfg.connectDur)
	} else {
		g.cancelTimerLocked()
	}
	g.mu.Unlock()
	abortDials(cancels, conns)
}

func (g *phaseGuard) onGotConn(conn net.Conn) {
	var pc *phaseConn
	if g.cfg.readDur > 0 {
		pc = unwrapPhaseConn(conn)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.cancelTimerLocked()
	g.connecting = false
	g.dialCancels = nil
	g.dialConns = nil
	g.conn = pc
}

func (g *phaseGuard) onWroteRequest() {
	if g.cfg.readDur <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || g.bodyActive.Load() {
		return
	}
	g.lastReadNS.Store(monoNowNS())
	g.reading = true
	g.armReadLocked(g.cfg.readDur)
}

func (g *phaseGuard) beginBody() {
	if g.cfg.readDur <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.lastReadNS.Store(monoNowNS())
	g.bodyActive.Store(true)
	if !g.reading {
		g.reading = true
		g.armReadLocked(g.cfg.readDur)
	}
}

func (g *phaseGuard) enterBodyRead() {
	g.lastReadNS.Store(monoNowNS())
	g.inBodyRead.Store(true)
	if g.timerPaused.Load() {
		g.mu.Lock()
		if g.timerPaused.CompareAndSwap(true, false) && !g.closed && g.reading {
			g.armReadLocked(g.cfg.readDur)
		}
		g.mu.Unlock()
	}
}

func (g *phaseGuard) leaveBodyRead() {
	g.lastReadNS.Store(monoNowNS())
	g.inBodyRead.Store(false)
}

func (g *phaseGuard) finish() {
	g.mu.Lock()
	g.conn = nil
	g.reading = false
	g.connecting = false
	g.closed = true
	g.timerPaused.Store(false)
	g.cancelTimerLocked()
	cancels, conns := g.takeDialsLocked()
	g.mu.Unlock()
	abortDials(cancels, conns)
}

func (g *phaseGuard) timeoutErr(outerCtx context.Context) error {
	if outerCtx.Err() != nil {
		return nil
	}
	g.mu.Lock()
	kind := g.timeoutKind
	g.mu.Unlock()
	switch kind {
	case "connect":
		return codef(CodeTimeout, "io: connect timed out after %dms", g.cfg.connectMs)
	case "read":
		return codef(CodeTimeout, "io: read timed out after %dms", g.cfg.readMs)
	default:
		return nil
	}
}

// progressReadCloser reports decoded body read progress back to phaseGuard,
// suspends idle counting while the caller is not inside Read (e.g. local disk
// writes or decryption backpressure), and maps idle-read cancellations to
// CodeTimeout without allocating per-Read timers.
type progressReadCloser struct {
	base     io.ReadCloser
	guard    *phaseGuard
	outerCtx context.Context
}

func (r *progressReadCloser) Read(p []byte) (int, error) {
	r.guard.enterBodyRead()
	n, err := r.base.Read(p)
	r.guard.leaveBodyRead()
	if err != nil {
		if timeoutErr := r.guard.timeoutErr(r.outerCtx); timeoutErr != nil {
			return n, timeoutErr
		}
	}
	return n, err
}

func (r *progressReadCloser) Close() error {
	return r.base.Close()
}
