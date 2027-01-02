package hostio

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// ownerClient is one plugin instance's reusable HTTP client and transport; its idle
// connections are closed when the owner exits (and again if an in-flight call finishes
// afterwards). Requests with read_timeout_ms use http1 (HTTP/1.1 only) so each
// idle-bounded response has exclusive wire-progress tracking without cross-stream
// HTTP/2 interference, while ordinary requests keep full HTTP/2 multiplexing.
type ownerClient struct {
	http           *http.Client
	transport      *http.Transport
	http1          *http.Client
	http1Transport *http.Transport
	closed         atomic.Bool
}

func (oc *ownerClient) close() {
	oc.closed.Store(true)
	oc.transport.CloseIdleConnections()
	if oc.http1Transport != nil {
		oc.http1Transport.CloseIdleConnections()
	}
}

func (oc *ownerClient) release() {
	if oc.closed.Load() {
		oc.transport.CloseIdleConnections()
		if oc.http1Transport != nil {
			oc.http1Transport.CloseIdleConnections()
		}
	}
}

// client returns c's owner-scoped HTTP client, creating it on first use. Every
// connection, redirects included, is checked against c's grant at the resolved address.
func (s *service) client(c caller) *ownerClient {
	if oc, ok := s.clients[c.source]; ok {
		return oc
	}
	dialer := &net.Dialer{}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	// Detect silent HTTP/2 failures without tying connection lifetime to a request.
	transport.HTTP2 = &http.HTTP2Config{
		SendPingTimeout: 30 * time.Second,
		PingTimeout:     15 * time.Second,
	}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		dialCtx := ctx
		guard := phaseGuardFromContext(ctx)
		var dialHop uint64
		if guard != nil {
			var cancelDial context.CancelFunc
			var ok bool
			dialCtx, cancelDial, dialHop, ok = guard.beginDial(ctx)
			if !ok {
				return nil, errConnectTimeout
			}
			defer cancelDial()
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		addrs, err := net.DefaultResolver.LookupNetIP(dialCtx, "ip", host)
		if err != nil {
			return nil, err
		}
		var refused error
		for _, addr := range addrs {
			endpoint := plugin.Endpoint{Host: host, Addr: netip.AddrPortFrom(addr.Unmap(), parsePort(port))}
			if c.grant != nil {
				if err := c.grant.Dial(endpoint); err != nil {
					refused = coded(CodeGrantDenied, err)
					continue
				}
			}
			conn, err := dialer.DialContext(dialCtx, network, endpoint.Addr.String())
			if err == nil {
				if guard != nil && !guard.attachDialConn(dialHop, conn) {
					_ = conn.Close()
					return nil, errConnectTimeout
				}
				return &phaseConn{Conn: conn}, nil
			}
			refused = err
		}
		if refused == nil {
			refused = codef(CodeTransport, "io: %s resolved to nothing", host)
		}
		return nil, refused
	}
	http1Transport := transport.Clone()
	http1Transport.ForceAttemptHTTP2 = false
	http1Transport.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	var http1Only http.Protocols
	http1Only.SetHTTP1(true)
	http1Transport.Protocols = &http1Only
	if http1Transport.TLSClientConfig != nil {
		tlsCfg := http1Transport.TLSClientConfig.Clone()
		tlsCfg.NextProtos = []string{"http/1.1"}
		http1Transport.TLSClientConfig = tlsCfg
	} else {
		http1Transport.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
	}
	oc := &ownerClient{
		http:           &http.Client{Transport: transport},
		transport:      transport,
		http1:          &http.Client{Transport: http1Transport},
		http1Transport: http1Transport,
	}
	s.clients[c.source] = oc
	s.open(c, oc.close)
	return oc
}

func parsePort(port string) uint16 {
	var n uint16
	fmt.Sscan(port, &n)
	return n
}

func header(opts table) http.Header {
	h := http.Header{}
	for _, kv := range pairs(opts, "headers") {
		h.Set(kv[0], kv[1])
	}
	return h
}

func responseTable(resp *http.Response, body []byte) map[string]any {
	headers := map[string]any{}
	for k, v := range resp.Header {
		headers[strings.ToLower(k)] = strings.Join(v, ", ")
	}
	return map[string]any{"status": int64(resp.StatusCode), "headers": headers, "body": body}
}

// request({method, url, headers, body, timeout_ms, connect_timeout_ms,
// read_timeout_ms}) answers {status, headers, body}.
func (s *service) request(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	method := field[string](opts, "method")
	if method == "" {
		method = http.MethodGet
	}
	url, body := field[string](opts, "url"), field[string](opts, "body")
	cfg, err := parsePhaseTimeouts(opts, true)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	hc := s.client(c)
	s.async(c, session, field[int64](opts, "timeout_ms"), func(ctx context.Context) ([]any, error) {
		defer hc.release()
		reqCtx, guard, cancelPhase := s.withPhaseGuard(ctx, cfg)
		defer cancelPhase(nil)
		if guard != nil {
			defer guard.finish()
		}
		req, err := http.NewRequestWithContext(reqCtx, method, url, strings.NewReader(body))
		if err != nil {
			return nil, coded(CodeInvalidArgument, err)
		}
		req.Header = header(opts)
		resp, err := requestClientFor(hc, opts, cfg.readDur > 0).Do(req)
		if err != nil {
			if guard != nil {
				if timeoutErr := guard.timeoutErr(ctx); timeoutErr != nil {
					return nil, timeoutErr
				}
			}
			return nil, transportError(err)
		}
		defer resp.Body.Close()
		var respBody io.Reader = resp.Body
		if guard != nil && cfg.readDur > 0 {
			guard.beginBody()
			respBody = &progressReadCloser{
				base:     resp.Body,
				guard:    guard,
				outerCtx: ctx,
			}
		}
		data, err := io.ReadAll(respBody)
		if guard != nil {
			guard.finish()
		}
		if err != nil {
			if guard != nil {
				if timeoutErr := guard.timeoutErr(ctx); timeoutErr != nil {
					return nil, timeoutErr
				}
			}
			return nil, transportError(err)
		}
		return []any{responseTable(resp, data)}, nil
	})
}

func parsePhaseTimeouts(opts table, allowRead bool) (phaseTimeouts, error) {
	var cfg phaseTimeouts
	var err error
	if cfg.connectMs, cfg.connectDur, err = optTimeout(opts, "connect_timeout_ms"); err != nil {
		return cfg, err
	}
	if allowRead {
		if cfg.readMs, cfg.readDur, err = optTimeout(opts, "read_timeout_ms"); err != nil {
			return cfg, err
		}
	}
	return cfg, nil
}

// socket is an open WebSocket; messages arrive as message events, the last with no
// data.
type socket struct {
	conn    *websocket.Conn
	rawConn net.Conn
	life    context.Context
	cancel  context.CancelFunc
}

func (w *socket) interrupt() {
	w.cancel()
	if w.rawConn != nil {
		_ = w.rawConn.SetDeadline(time.Unix(1, 0))
	}
}

func (w *socket) close() {
	w.interrupt()
	_ = w.conn.CloseNow()
}

// connect(url[, {headers, subprotocols, max_message_bytes, timeout_ms, connect_timeout_ms, heartbeat_ms, pong_timeout_ms}])
// opens a WebSocket and answers its id. timeout_ms bounds the entire handshake;
// connect_timeout_ms bounds DNS, TCP, and TLS establishment without capping the
// HTTP 101 upgrade response; heartbeat_ms enables idle protocol PING/PONG.
func (s *service) connect(c caller, session int32, args []any) {
	url := arg[string](args, 0)
	opts := arg[table](args, 1)
	timeout, timeoutDur, err := optTimeout(opts, "timeout_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	cfg, err := parsePhaseTimeouts(opts, false)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	_, heartbeatDur, err := optTimeout(opts, "heartbeat_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	_, pongDur, err := optTimeout(opts, "pong_timeout_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	subprotocols, err := optStringList(opts, "subprotocols")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	maxMsgBytes := int64(-1)
	if rawMax, present := opts["max_message_bytes"]; present && rawMax != nil {
		v, ok := rawMax.(int64)
		if !ok || (v <= 0 && v != -1) {
			s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: max_message_bytes must be a positive integer or -1"))
			return
		}
		maxMsgBytes = v
	}
	hc := s.client(c)
	dialCtx, cancelDial := context.WithCancel(context.Background())
	pendingID := s.open(c, cancelDial)
	go func() {
		defer s.push(forget{c.source, pendingID})
		defer cancelDial()
		defer hc.release()
		ctx := dialCtx
		if timeoutDur > 0 {
			bounded, stop, err := s.node.Timer().WithTimeout(ctx, timeoutDur)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			defer stop()
			ctx = bounded
		}
		reqCtx, guard, cancelPhase := s.withPhaseGuard(ctx, cfg)
		defer cancelPhase(nil)
		if guard != nil {
			defer guard.finish()
		}
		var lastActivity *atomic.Int64
		var wireConn atomic.Pointer[phaseConn]
		var rawConn atomic.Pointer[net.Conn]
		reqCtx = httptrace.WithClientTrace(reqCtx, &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				if pc := unwrapPhaseConn(info.Conn); pc != nil {
					wireConn.Store(pc)
					var nc net.Conn = pc
					rawConn.Store(&nc)
				} else if info.Conn != nil {
					nc := info.Conn
					rawConn.Store(&nc)
				}
			},
		})
		dialOpts := &websocket.DialOptions{
			HTTPClient:   wsClient(hc),
			HTTPHeader:   header(opts),
			Subprotocols: subprotocols,
		}
		if heartbeatDur > 0 {
			lastActivity = &atomic.Int64{}
			recordActivity := func() {
				lastActivity.Store(monoNowNS())
			}
			dialOpts.OnPingReceived = func(context.Context, []byte) bool {
				recordActivity()
				return true
			}
			dialOpts.OnPongReceived = func(context.Context, []byte) {
				recordActivity()
			}
		}
		conn, resp, err := websocket.Dial(reqCtx, url, dialOpts)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if guard != nil {
			guard.finish()
		}
		if err != nil {
			if cause := context.Cause(ctx); cause != nil && errors.Is(cause, context.DeadlineExceeded) {
				err = codef(CodeTimeout, "io: timed out after %dms", timeout)
			} else if guard != nil {
				if timeoutErr := guard.timeoutErr(ctx); timeoutErr != nil {
					err = timeoutErr
				} else if resp != nil && resp.StatusCode > 0 && resp.StatusCode != http.StatusSwitchingProtocols {
					err = codefOpts(CodeHTTPStatus, map[string]any{"status": int64(resp.StatusCode)}, "io: websocket handshake returned %s", resp.Status)
				} else {
					err = transportError(err)
				}
			} else if resp != nil && resp.StatusCode > 0 && resp.StatusCode != http.StatusSwitchingProtocols {
				err = codefOpts(CodeHTTPStatus, map[string]any{"status": int64(resp.StatusCode)}, "io: websocket handshake returned %s", resp.Status)
			} else {
				err = transportError(err)
			}
			s.reply(c.source, session, nil, err)
			return
		}
		conn.SetReadLimit(maxMsgBytes)
		if lastActivity != nil {
			lastActivity.Store(monoNowNS())
		}
		var underlying net.Conn
		if p := rawConn.Load(); p != nil {
			underlying = *p
		}
		life, cancel := context.WithCancel(context.Background())
		s.push(opened{
			c:            c,
			session:      session,
			socket:       &socket{conn: conn, rawConn: underlying, life: life, cancel: cancel},
			life:         life,
			heartbeatDur: heartbeatDur,
			pongDur:      pongDur,
			lastActivity: lastActivity,
			wire:         wireConn.Load(),
		})
	}()
}

// opened registers a connected socket before it reads, so its id is known first.
type opened struct {
	c            caller
	session      int32
	socket       *socket
	life         context.Context
	heartbeatDur time.Duration
	pongDur      time.Duration
	lastActivity *atomic.Int64
	wire         *phaseConn
}

func (s *service) opened(o opened) {
	if _, ok := s.owners[o.c.source]; !ok {
		o.socket.close()
		return
	}
	id := s.open(o.c, o.socket.close)
	s.sockets[id] = o.socket
	s.reply(o.c.source, o.session, []any{id}, nil)
	if o.heartbeatDur > 0 {
		go s.wsHeartbeat(o.socket, o.life, o.heartbeatDur, o.pongDur, o.lastActivity, o.wire)
	}
	go func() {
		defer o.socket.close()
		for {
			kind, data, err := o.socket.conn.Read(o.life)
			if err != nil {
				reason := err.Error()
				if status := websocket.CloseStatus(err); status != -1 {
					reason = fmt.Sprintf("%d", status)
				}
				if errors.Is(err, context.Canceled) {
					reason = "closed"
				}
				s.push(forget{o.c.source, id})
				s.push(gone{id})
				// a message with no data is the close, with its reason
				s.event(o.c.source, id, "message", nil, reason)
				return
			}
			if o.lastActivity != nil {
				o.lastActivity.Store(monoNowNS())
			}
			if err := s.event(o.c.source, id, "message", data, kind == websocket.MessageBinary); err != nil {
				s.push(forget{o.c.source, id})
				s.push(gone{id})
				_ = s.event(o.c.source, id, "message", nil, err.Error())
				return
			}
		}
	}()
}

func latestWSActivityNS(lastActivity *atomic.Int64, wire *phaseConn) int64 {
	last := lastActivity.Load()
	if wire != nil {
		if w := wire.lastReadNS.Load(); w > last {
			last = w
		}
	}
	return last
}

// wsHeartbeat implements aiohttp-compatible idle protocol PING/PONG: after
// interval without incoming wire or frame traffic, send a WebSocket PING and
// close the socket if neither PONG nor inbound traffic arrives within
// pongTimeout (default interval/2).
func (s *service) wsHeartbeat(w *socket, life context.Context, interval, pongTimeout time.Duration, lastActivity *atomic.Int64, wire *phaseConn) {
	if pongTimeout <= 0 {
		pongTimeout = max(time.Millisecond, interval/2)
	}
	wait := interval
	for {
		if life.Err() != nil {
			return
		}
		fired := make(chan struct{}, 1)
		handle, err := s.node.Timer().After(wait, func() {
			select {
			case fired <- struct{}{}:
			default:
			}
		})
		if err != nil {
			return
		}
		select {
		case <-life.Done():
			handle.Cancel()
			return
		case <-fired:
		}
		prev := latestWSActivityNS(lastActivity, wire)
		elapsed := max(time.Duration(0), time.Duration(monoNowNS()-prev))
		if elapsed < interval {
			wait = max(time.Millisecond, interval-elapsed)
			continue
		}
		pingCtx, stop, err := s.node.Timer().WithTimeout(life, pongTimeout)
		if err != nil {
			return
		}
		pingErr := w.conn.Ping(pingCtx)
		stop()
		if pingErr != nil {
			if errors.Is(pingErr, context.DeadlineExceeded) && life.Err() == nil {
				if last := latestWSActivityNS(lastActivity, wire); last > prev {
					sinceLast := max(time.Duration(0), time.Duration(monoNowNS()-last))
					wait = max(time.Millisecond, interval-sinceLast)
					continue
				}
			}
			if life.Err() == nil {
				w.close()
			}
			return
		}
		lastActivity.Store(monoNowNS())
		wait = interval
	}
}

// wsSend(id, data, binary[, timeout_ms]) sends one message.
func (s *service) wsSend(c caller, session int32, args []any) {
	id := arg[int64](args, 0)
	w, ok := s.sockets[id]
	if _, mine := s.owners[c.source][id]; !ok || !mine {
		s.reply(c.source, session, nil, codef(CodeNotFound, "io: no websocket %d", id))
		return
	}
	kind := websocket.MessageText
	if arg[bool](args, 2) {
		kind = websocket.MessageBinary
	}
	data := arg[string](args, 1)
	timeoutMs := arg[int64](args, 3)
	dur, err := timeoutDuration(timeoutMs)
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	go func() {
		ctx := w.life
		if dur > 0 {
			bounded, stop, err := s.node.Timer().WithTimeout(ctx, dur)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			defer stop()
			ctx = bounded
		}
		err := w.conn.Write(ctx, kind, []byte(data))
		if err != nil {
			if dur > 0 && errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
				err = codef(CodeTimeout, "io: timed out after %dms", timeoutMs)
			} else if websocket.CloseStatus(err) != -1 {
				err = coded(CodeClosed, err)
			}
		}
		s.reply(c.source, session, nil, err)
	}()
}

// validWireCloseCode reports whether code may be sent on the wire in an
// RFC 6455 Close frame (matching coder/websocket's validWireCloseCode).
func validWireCloseCode(code websocket.StatusCode) bool {
	return (code >= 1000 && code <= 1003) ||
		(code >= 1007 && code <= 1014) ||
		(code >= 3000 && code <= 4999)
}

// wsClose(id[, code[, reason]]) sends an RFC 6455 Close frame before tearing
// down the underlying connection.
func (s *service) wsClose(c caller, session int32, args []any) {
	id := arg[int64](args, 0)
	code := int64(websocket.StatusNormalClosure)
	if len(args) > 1 && args[1] != nil {
		v, ok := args[1].(int64)
		if !ok || !validWireCloseCode(websocket.StatusCode(v)) {
			s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: websocket close code %v is not a valid RFC 6455 wire code", args[1]))
			return
		}
		code = v
	}
	reason := ""
	if len(args) > 2 && args[2] != nil {
		v, ok := args[2].(string)
		if !ok {
			s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: websocket close reason must be a string"))
			return
		}
		if len(v) > 123 || !utf8.ValidString(v) {
			s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: websocket close reason must be valid UTF-8 and at most 123 bytes"))
			return
		}
		reason = v
	}
	w, ok := s.sockets[id]
	if _, mine := s.owners[c.source][id]; !ok || !mine {
		s.reply(c.source, session, nil, nil)
		return
	}
	delete(s.owners[c.source], id)
	delete(s.sockets, id)
	closeID := s.open(c, w.interrupt)
	s.runCleanup(func() {
		defer s.push(forget{c.source, closeID})
		// Bound the RFC 6455 close handshake so a stalled peer cannot hold close
		// for coder/websocket's 5s internal wait. Keep the node timerwheel callback
		// non-blocking and expire the underlying net.Conn deadline directly so
		// Close() unblocks promptly at ~2s without stalling other timers.
		handle, err := s.node.Timer().After(2*time.Second, func() {
			go w.interrupt()
		})
		if err != nil {
			w.close()
			s.reply(c.source, session, nil, nil)
			return
		}
		_ = w.conn.Close(websocket.StatusCode(code), reason)
		handle.Cancel()
		w.close()
		s.reply(c.source, session, nil, nil)
	})
}

// optStringList validates an optional Lua sequence of strings.
func optStringList(opts table, key string) ([]string, error) {
	if opts == nil {
		return nil, nil
	}
	raw, present := opts[key]
	if !present || raw == nil {
		return nil, nil
	}
	seq, ok := raw.(table)
	if !ok {
		return nil, codef(CodeInvalidArgument, "io: %s must be a list of strings", key)
	}
	out := make([]string, 0, len(seq))
	for i := int64(1); i <= int64(len(seq)); i++ {
		v, ok := seq[i]
		if !ok {
			return nil, codef(CodeInvalidArgument, "io: %s must be a contiguous list of strings", key)
		}
		str, ok := v.(string)
		if !ok {
			return nil, codef(CodeInvalidArgument, "io: %s[%d] must be a string", key, i)
		}
		out = append(out, str)
	}
	return out, nil
}

// closeHandle(id) closes one of c's handles: a socket, or a process it ends.
func (s *service) closeHandle(c caller, session int32, args []any) {
	id := arg[int64](args, 0)
	if close, ok := s.owners[c.source][id]; ok {
		delete(s.owners[c.source], id)
		close()
	}
	s.reply(c.source, session, nil, nil)
}

// A request-local client keeps redirect policy from changing concurrent requests.
func requestClient(owner *ownerClient, opts table) *http.Client {
	return requestClientFor(owner, opts, false)
}

func requestClientFor(owner *ownerClient, opts table, http1Only bool) *http.Client {
	base := owner.http
	if http1Only {
		base = owner.http1
	}
	if follow, present := opts["follow_redirects"].(bool); present && !follow {
		client := *base
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		return &client
	}
	return base
}

// wsCanonicalHeaders maps Go's canonicalized MIME keys back to RFC 6455's
// Sec-WebSocket-* spelling; strict servers (such as WeCom's openws) reject
// Sec-Websocket-* with HTTP 404.
var wsCanonicalHeaders = [][2]string{
	{"Sec-Websocket-Key", "Sec-WebSocket-Key"},
	{"Sec-Websocket-Version", "Sec-WebSocket-Version"},
	{"Sec-Websocket-Protocol", "Sec-WebSocket-Protocol"},
	{"Sec-Websocket-Extensions", "Sec-WebSocket-Extensions"},
}

type wsHeaderCaseTransport struct {
	base http.RoundTripper
}

func (t wsHeaderCaseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for _, pair := range wsCanonicalHeaders {
		if vals, ok := clone.Header[pair[0]]; ok {
			delete(clone.Header, pair[0])
			clone.Header[pair[1]] = vals
		}
	}
	return t.base.RoundTrip(clone)
}

func wsClient(owner *ownerClient) *http.Client {
	client := *owner.http
	client.Transport = wsHeaderCaseTransport{base: owner.transport}
	return &client
}
