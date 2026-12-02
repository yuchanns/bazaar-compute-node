package hostio

import (
	"context"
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

	"github.com/coder/websocket"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// ownerClient is one plugin instance's reusable HTTP client and transport; its idle
// connections are closed when the owner exits (and again if an in-flight call finishes
// afterwards).
type ownerClient struct {
	http      *http.Client
	transport *http.Transport
	closed    atomic.Bool
}

func (oc *ownerClient) close() {
	oc.closed.Store(true)
	oc.transport.CloseIdleConnections()
}

func (oc *ownerClient) release() {
	if oc.closed.Load() {
		oc.transport.CloseIdleConnections()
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
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		dialCtx := ctx
		var connectDur time.Duration
		if dur, ok := connectTimeoutFromContext(ctx); ok {
			connectDur = dur
			bounded, stop, err := s.node.Timer().WithTimeout(ctx, dur)
			if err != nil {
				return nil, err
			}
			defer stop()
			dialCtx = bounded
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		addrs, err := net.DefaultResolver.LookupNetIP(dialCtx, "ip", host)
		if err != nil {
			if connectDur > 0 && ctx.Err() == nil && errors.Is(context.Cause(dialCtx), context.DeadlineExceeded) {
				return nil, codef(CodeTimeout, "io: connect timed out after %dms", connectDur.Milliseconds())
			}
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
				return conn, nil
			}
			if connectDur > 0 && ctx.Err() == nil && errors.Is(context.Cause(dialCtx), context.DeadlineExceeded) {
				return nil, codef(CodeTimeout, "io: connect timed out after %dms", connectDur.Milliseconds())
			}
			refused = err
		}
		if refused == nil {
			refused = codef(CodeTransport, "io: %s resolved to nothing", host)
		}
		return nil, refused
	}
	oc := &ownerClient{http: &http.Client{Transport: transport}, transport: transport}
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
	return map[string]any{"status": int64(resp.StatusCode), "headers": headers, "body": string(body)}
}

// request({method, url, headers, body, timeout_ms, connect_timeout_ms, read_timeout_ms})
// answers {status, headers, body}.
func (s *service) request(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	method := field[string](opts, "method")
	if method == "" {
		method = http.MethodGet
	}
	url, body := field[string](opts, "url"), field[string](opts, "body")
	_, connectDur, err := optTimeout(opts, "connect_timeout_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	readMs, readDur, err := optTimeout(opts, "read_timeout_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	hc := s.client(c)
	s.async(c, session, field[int64](opts, "timeout_ms"), func(ctx context.Context) ([]any, error) {
		defer hc.release()
		reqCtx := withConnectTimeout(ctx, connectDur)
		var cancelRead context.CancelCauseFunc
		var guard *readTimeoutGuard
		if readDur > 0 {
			reqCtx, cancelRead = context.WithCancelCause(reqCtx)
			defer cancelRead(nil)
			guard = newReadTimeoutGuard(s.node.Timer(), readMs, readDur, cancelRead)
			reqCtx = httptrace.WithClientTrace(reqCtx, guard.clientTrace())
		}
		req, err := http.NewRequestWithContext(reqCtx, method, url, strings.NewReader(body))
		if err != nil {
			return nil, coded(CodeInvalidArgument, err)
		}
		req.Header = header(opts)
		resp, err := requestClient(hc, opts).Do(req)
		if guard != nil {
			guard.finishHeaders()
		}
		if err != nil {
			if guard != nil {
				if timeoutErr := guard.timeoutErr(); timeoutErr != nil {
					return nil, timeoutErr
				}
			}
			return nil, transportError(err)
		}
		defer resp.Body.Close()
		var respBody io.Reader = resp.Body
		if readDur > 0 {
			respBody = &idleReadCloser{
				base:   resp.Body,
				timer:  s.node.Timer(),
				dur:    readDur,
				ms:     readMs,
				cancel: cancelRead,
			}
		}
		data, err := io.ReadAll(respBody)
		if err != nil {
			return nil, transportError(err)
		}
		return []any{responseTable(resp, data)}, nil
	})
}

// socket is an open WebSocket; messages arrive as message events, the last with no
// data.
type socket struct {
	conn   *websocket.Conn
	life   context.Context
	cancel context.CancelFunc
}

func (w *socket) close() {
	w.cancel()
	w.conn.CloseNow()
}

// connect({url, headers, timeout_ms, connect_timeout_ms}) opens a WebSocket and
// answers its id. timeout_ms bounds the entire handshake; connect_timeout_ms bounds
// only DNS and TCP connection establishment.
func (s *service) connect(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	url, timeout := field[string](opts, "url"), field[int64](opts, "timeout_ms")
	_, connectDur, err := optTimeout(opts, "connect_timeout_ms")
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	hc := s.client(c)
	dialCtx, cancelDial := context.WithCancel(context.Background())
	pendingID := s.open(c, cancelDial)
	go func() {
		defer s.push(forget{c.source, pendingID})
		defer cancelDial()
		defer hc.release()
		ctx := dialCtx
		if timeout > 0 {
			dur, err := timeoutDuration(timeout)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			bounded, stop, err := s.node.Timer().WithTimeout(ctx, dur)
			if err != nil {
				s.reply(c.source, session, nil, err)
				return
			}
			defer stop()
			ctx = bounded
		}
		ctx = withConnectTimeout(ctx, connectDur)
		conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPClient: wsClient(hc), HTTPHeader: header(opts)})
		if err != nil {
			if cause := context.Cause(ctx); cause != nil && errors.Is(cause, context.DeadlineExceeded) {
				err = codef(CodeTimeout, "io: timed out after %dms", timeout)
			} else {
				err = transportError(err)
			}
			s.reply(c.source, session, nil, err)
			return
		}
		conn.SetReadLimit(-1)
		life, cancel := context.WithCancel(context.Background())
		s.push(opened{c: c, session: session, socket: &socket{conn: conn, life: life, cancel: cancel}, life: life})
	}()
}

// opened registers a connected socket before it reads, so its id is known first.
type opened struct {
	c       caller
	session int32
	socket  *socket
	life    context.Context
}

func (s *service) opened(o opened) {
	if _, ok := s.owners[o.c.source]; !ok {
		o.socket.close()
		return
	}
	id := s.open(o.c, o.socket.close)
	s.sockets[id] = o.socket
	s.reply(o.c.source, o.session, []any{id}, nil)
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
			s.event(o.c.source, id, "message", string(data), kind == websocket.MessageBinary)
		}
	}()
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
	if follow, present := opts["follow_redirects"].(bool); present && !follow {
		client := *owner.http
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		return &client
	}
	return owner.http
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
