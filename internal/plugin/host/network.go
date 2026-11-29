package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

const (
	defaultMaxHTTPResponseBytes int64 = 8 << 20
	hardMaxHTTPResponseBytes    int64 = 16 << 20
	defaultHTTPTimeout                = 60 * time.Second
	maxHTTPTimeout                    = 10 * time.Minute
	defaultWSDialTimeout              = 30 * time.Second
	wsFrameBufferCap                  = 256
	wsMetaName                        = "__bazaar_ws"
)

// RegisterHTTPModule registers the policy-guarded "bazaar.http" module into package.preload.
func RegisterHTTPModule(loop *luatask.Loop, ctx context.Context, guard *NetworkGuard) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return luatask.WrapError(loop.State().Preload("bazaar.http", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 1)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := loop.SetSimpleAsyncMethod(tbl, "request", "bazaar.http.request", func(s *moelua.State, args []moelua.Value) (int64, error) {
			if guard == nil || !guard.Enabled() {
				return 0, errors.New("bazaar.http: network access is not permitted")
			}
			var spec struct {
				URL              string
				Method           string
				Headers          map[string]string
				Body             string
				TimeoutMs        int64
				MaxResponseBytes int64
				AllowRedirects   *bool
			}
			var optsTbl *moelua.Table
			first := luatask.Arg(args, 0)
			if first.IsString() {
				spec.URL, _ = s.ToString(first)
				if opts := luatask.Arg(args, 1); opts.IsTable() {
					optsTbl = s.TableOf(opts)
				}
			} else if first.IsTable() {
				optsTbl = s.TableOf(first)
			} else {
				return 0, errors.New("bazaar.http.request: url string or request table is required")
			}
			if optsTbl != nil {
				if uv := optsTbl.GetString("url"); uv.IsString() {
					spec.URL, _ = s.ToString(uv)
				} else if !uv.IsNil() {
					return 0, errors.New("bazaar.http.request: url must be a string")
				}
				if mv := optsTbl.GetString("method"); mv.IsString() {
					spec.Method, _ = s.ToString(mv)
				} else if !mv.IsNil() {
					return 0, errors.New("bazaar.http.request: method must be a string")
				}
				// Read body directly from the Lua string without JSON round-tripping so
				// binary payloads (e.g. gzip/AES output) are never UTF-8 mangled.
				if bv := optsTbl.GetString("body"); bv.IsString() {
					spec.Body, _ = s.ToString(bv)
				} else if !bv.IsNil() {
					return 0, errors.New("bazaar.http.request: body must be a string")
				}
				if hv := optsTbl.GetString("headers"); hv.IsTable() {
					spec.Headers = make(map[string]string)
					if err := s.TableOf(hv).ForEach(func(k, v moelua.Value) error {
						if !k.IsString() || v.IsNil() {
							return nil
						}
						ks, _ := s.ToString(k)
						if v.IsString() {
							vs, _ := s.ToString(v)
							spec.Headers[ks] = vs
						} else {
							spec.Headers[ks] = s.FormatValue(v)
						}
						return nil
					}); err != nil {
						return 0, fmt.Errorf("bazaar.http.request: headers: %w", err)
					}
				} else if !hv.IsNil() {
					return 0, errors.New("bazaar.http.request: headers must be a table")
				}
				if tv := optsTbl.GetString("timeoutMs"); tv.IsInt() {
					spec.TimeoutMs = tv.Int()
				} else if tv.IsFloat() {
					f := tv.Float()
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return 0, errors.New("bazaar.http.request: timeoutMs must be finite")
					}
					spec.TimeoutMs = int64(f)
				} else if !tv.IsNil() {
					return 0, errors.New("bazaar.http.request: timeoutMs must be a number")
				}
				if mbv := optsTbl.GetString("maxResponseBytes"); mbv.IsInt() {
					spec.MaxResponseBytes = mbv.Int()
				} else if mbv.IsFloat() {
					f := mbv.Float()
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return 0, errors.New("bazaar.http.request: maxResponseBytes must be finite")
					}
					spec.MaxResponseBytes = int64(f)
				} else if !mbv.IsNil() {
					return 0, errors.New("bazaar.http.request: maxResponseBytes must be a number")
				}
				if arv := optsTbl.GetString("allowRedirects"); !arv.IsNil() {
					if !arv.IsBool() {
						return 0, errors.New("bazaar.http.request: allowRedirects must be a boolean")
					}
					b := arv.IsTrue()
					spec.AllowRedirects = &b
				}
			}
			if strings.TrimSpace(spec.URL) == "" {
				return 0, errors.New("bazaar.http.request: url is required")
			}
			if spec.Method == "" {
				spec.Method = http.MethodGet
			}
			timeout := defaultHTTPTimeout
			if spec.TimeoutMs > 0 {
				timeout = min(time.Duration(spec.TimeoutMs)*time.Millisecond, maxHTTPTimeout)
			}
			maxBytes := defaultMaxHTTPResponseBytes
			if spec.MaxResponseBytes > 0 {
				maxBytes = min(spec.MaxResponseBytes, hardMaxHTTPResponseBytes)
			}

			callCtx := loop.CurrentCallContext()
			// Validate URL and host allowlist up front before spawning a goroutine.
			probeReq, err := http.NewRequestWithContext(callCtx, spec.Method, spec.URL, nil)
			if err != nil {
				return 0, fmt.Errorf("bazaar.http.request: %w", err)
			}
			if err := guard.AllowRequest(probeReq); err != nil {
				return 0, err
			}

			opID, resolve := loop.NewAsyncOp()
			go func() {
				TouchOperationActivity(callCtx)
				reqCtx, cancel := context.WithTimeout(callCtx, timeout)
				defer cancel()

				var bodyReader io.Reader
				if spec.Body != "" {
					bodyReader = strings.NewReader(spec.Body)
				}
				httpReq, err := http.NewRequestWithContext(reqCtx, spec.Method, spec.URL, bodyReader)
				if err != nil {
					luatask.ResolveErr(resolve, fmt.Errorf("bazaar.http.request: %w", err))
					return
				}
				for k, v := range spec.Headers {
					httpReq.Header.Set(k, v)
				}
				if err := guard.AllowRequest(httpReq); err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}

				client := guard.NewHTTPClient(timeout)
				if spec.AllowRedirects != nil && !*spec.AllowRedirects {
					client.CheckRedirect = func(*http.Request, []*http.Request) error {
						return http.ErrUseLastResponse
					}
				}
				resp, err := client.Do(httpReq)
				if err != nil {
					luatask.ResolveErr(resolve, fmt.Errorf("bazaar.http.request: %w", err))
					return
				}
				defer resp.Body.Close()

				body, err := readLimited(resp.Body, maxBytes)
				if err != nil {
					luatask.ResolveErr(resolve, fmt.Errorf("bazaar.http.request: read body: %w", err))
					return
				}
				hdrs := make(map[string]string, len(resp.Header))
				for k, vals := range resp.Header {
					if len(vals) > 0 {
						hdrs[strings.ToLower(k)] = strings.Join(vals, ", ")
					}
				}
				TouchOperationActivity(callCtx)
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return luatask.FromGo(s, map[string]any{
						"status":  resp.StatusCode,
						"ok":      resp.StatusCode >= 200 && resp.StatusCode < 300,
						"headers": hdrs,
						"body":    string(body),
					})
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

// WebSocketManager manages pull-based OpenResty-style cosocket WebSocket connections for one plugin instance.
type WebSocketManager struct {
	loop  *luatask.Loop
	guard *NetworkGuard
	base  context.Context
	wheel atomic.Pointer[timerwheel.Wheel]

	mu     sync.Mutex
	conns  map[*wsConn]struct{}
	closed bool
}

// SetTimerWheel attaches a shared hierarchical TimerWheel for WebSocket ping heartbeats and recv timeouts.
func (m *WebSocketManager) SetTimerWheel(w *timerwheel.Wheel) {
	m.wheel.Store(w)
}

type wsFrame struct {
	data     string
	isBinary bool
}

type wsConn struct {
	mgr          *WebSocketManager
	conn         *websocket.Conn
	ctx          context.Context
	cancel       context.CancelFunc
	pingInterval time.Duration
	frames       chan wsFrame

	recvMu     sync.Mutex
	recvActive bool
	recvCtx    context.Context
	recvDone   chan struct{}

	mu          sync.Mutex
	closed      bool
	closeKind   string // "closed" or "error"
	closeCode   int
	closeReason string
}

// NewWebSocketManager constructs a WebSocketManager bound to loop and guard.
func NewWebSocketManager(loop *luatask.Loop, ctx context.Context, guard *NetworkGuard) *WebSocketManager {
	if ctx == nil {
		ctx = context.Background()
	}
	return &WebSocketManager{
		loop:  loop,
		guard: guard,
		base:  ctx,
		conns: make(map[*wsConn]struct{}),
	}
}

// RegisterModule registers the lazy "bazaar.ws" cosocket module into package.preload.
func (m *WebSocketManager) RegisterModule() error {
	return luatask.WrapError(m.loop.State().Preload("bazaar.ws", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		if err := m.registerMetatable(s); err != nil {
			return nil, err
		}
		tbl, err := s.TryNewTable(0, 1)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()
		if err := m.loop.SetSimpleAsyncMethod(tbl, "connect", "bazaar.ws.connect", m.luaConnectStart); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

func (m *WebSocketManager) registerMetatable(s *moelua.State) error {
	mt, created, err := s.TryNewMetatable(wsMetaName)
	if err != nil {
		return luatask.WrapError(err)
	}
	if !created {
		return nil
	}

	methods, err := s.TryNewTable(0, 4)
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("__index", methods.Value()); err != nil {
		return luatask.WrapError(err)
	}

	checkWS := func(s *moelua.State, args []moelua.Value, op string) (*wsConn, error) {
		c, ok := s.CheckUserdata[*wsConn](luatask.Arg(args, 0), wsMetaName)
		if !ok {
			return nil, fmt.Errorf("host.ws.%s: expected websocket handle (use ws:%s(...))", op, op)
		}
		if c == nil {
			return nil, fmt.Errorf("host.ws.%s: invalid websocket handle", op)
		}
		return c, nil
	}

	if err := m.loop.SetAsyncMethod(methods, "recv", "host.ws.recv", func(s *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
		c, err := checkWS(s, args, "recv")
		if err != nil {
			return 0, nil, err
		}
		var timeout time.Duration
		if tv := luatask.Arg(args, 1); !tv.IsNil() {
			ms, err := luatask.ArgNumber(args, 1)
			if err != nil || ms < 0 {
				return 0, nil, errors.New("host.ws.recv: timeoutMs must be a non-negative number")
			}
			timeout = time.Duration(ms) * time.Millisecond
		}

		callCtx := c.mgr.loop.CurrentCallContext()
		if callCtx != nil && callCtx.Err() != nil {
			return 0, nil, callCtx.Err()
		}

		// Acquire exclusive read ownership. If a prior call was canceled, wait briefly
		// for its receive goroutine to unwind so the reusable socket never falsely reports
		// "socket is already reading" or drops the next frame.
		c.recvMu.Lock()
		for c.recvActive {
			if c.recvCtx != nil && c.recvCtx.Err() != nil {
				done := c.recvDone
				c.recvMu.Unlock()
				<-done
				c.recvMu.Lock()
				continue
			}
			c.recvMu.Unlock()
			return 0, nil, errors.New("host.ws.recv: socket is already reading")
		}
		// Fast path: return an already-buffered frame or closed status without yielding.
		select {
		case frame, ok := <-c.frames:
			c.recvMu.Unlock()
			if !ok {
				vals, buildErr := c.buildClosedValues(s)
				return 0, vals, buildErr
			}
			vals, buildErr := buildWSFrameValues(s, frame)
			return 0, vals, buildErr
		default:
		}

		doneCh := make(chan struct{})
		c.recvActive = true
		c.recvCtx = callCtx
		c.recvDone = doneCh
		c.recvMu.Unlock()

		var callDone <-chan struct{}
		if callCtx != nil {
			callDone = callCtx.Done()
		}

		opID, resolve := c.mgr.loop.NewAsyncOp()
		go func() {
			released := false
			releaseGuard := func() {
				if !released {
					released = true
					c.recvMu.Lock()
					c.recvActive = false
					c.recvCtx = nil
					close(doneCh)
					c.recvMu.Unlock()
				}
			}
			defer releaseGuard()

			if callCtx != nil && callCtx.Err() != nil {
				releaseGuard()
				luatask.ResolveErr(resolve, callCtx.Err())
				return
			}

			if timeout > 0 {
				wheel := c.mgr.wheel.Load()
				if wheel != nil {
					if tm, err := wheel.Create(timeout); err == nil {
						defer tm.Cancel()
						select {
						case frame, ok := <-c.frames:
							releaseGuard()
							if !ok {
								resolve(c.buildClosedValues)
								return
							}
							resolve(func(s *moelua.State) ([]moelua.Value, error) {
								return buildWSFrameValues(s, frame)
							})
							return
						case <-tm.Done():
							releaseGuard()
							resolve(buildWSTimeoutValues)
							return
						case <-callDone:
							releaseGuard()
							luatask.ResolveErr(resolve, callCtx.Err())
							return
						}
					}
				}
				t := time.NewTimer(timeout)
				defer t.Stop()
				select {
				case frame, ok := <-c.frames:
					releaseGuard()
					if !ok {
						resolve(c.buildClosedValues)
						return
					}
					resolve(func(s *moelua.State) ([]moelua.Value, error) {
						return buildWSFrameValues(s, frame)
					})
				case <-t.C:
					releaseGuard()
					resolve(buildWSTimeoutValues)
				case <-callDone:
					releaseGuard()
					luatask.ResolveErr(resolve, callCtx.Err())
				}
				return
			}

			select {
			case frame, ok := <-c.frames:
				releaseGuard()
				if !ok {
					resolve(c.buildClosedValues)
					return
				}
				resolve(func(s *moelua.State) ([]moelua.Value, error) {
					return buildWSFrameValues(s, frame)
				})
			case <-callDone:
				releaseGuard()
				luatask.ResolveErr(resolve, callCtx.Err())
			}
		}()
		return opID, nil, nil
	}); err != nil {
		return err
	}

	if err := m.loop.SetSimpleAsyncMethod(methods, "send", "host.ws.send", func(s *moelua.State, args []moelua.Value) (int64, error) {
		c, err := checkWS(s, args, "send")
		if err != nil {
			return 0, err
		}
		data, err := luatask.ArgString(s, args, 1)
		if err != nil {
			return 0, errors.New("host.ws.send: string payload is required")
		}
		msgType := websocket.MessageText
		if opt := luatask.Arg(args, 2); opt.IsBool() && opt.IsTrue() {
			msgType = websocket.MessageBinary
		} else if opt.IsTable() {
			if bv := s.TableOf(opt).GetString("binary"); bv.IsBool() && bv.IsTrue() {
				msgType = websocket.MessageBinary
			}
		}
		payload := []byte(data)
		callCtx := c.mgr.loop.CurrentCallContext()
		opID, resolve := c.mgr.loop.NewAsyncOp()
		go func() {
			TouchOperationActivity(callCtx)
			wctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
			defer cancel()
			stopCall := context.AfterFunc(callCtx, cancel)
			defer stopCall()
			if err := c.conn.Write(wctx, msgType, payload); err != nil {
				luatask.ResolveErr(resolve, err)
				return
			}
			TouchOperationActivity(callCtx)
			luatask.ResolveNil(resolve)
		}()
		return opID, nil
	}); err != nil {
		return err
	}

	if err := m.loop.SetSimpleAsyncMethod(methods, "close", "host.ws.close", func(s *moelua.State, args []moelua.Value) (int64, error) {
		c, err := checkWS(s, args, "close")
		if err != nil {
			return 0, err
		}
		code := websocket.StatusNormalClosure
		reason := ""
		if num, err := luatask.ArgNumber(args, 1); err == nil {
			code = websocket.StatusCode(int(num))
		}
		if rStr, err := luatask.ArgString(s, args, 2); err == nil {
			reason = rStr
		}
		opID, resolve := c.mgr.loop.NewAsyncOp()
		go func() {
			c.closeLocal(code, reason)
			luatask.ResolveNil(resolve)
		}()
		return opID, nil
	}); err != nil {
		return err
	}

	closedFn, err := s.TryNewFunc1("host.ws.closed", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		c, err := checkWS(s, args, "closed")
		if err != nil {
			return moelua.Nil(), err
		}
		c.mu.Lock()
		isClosed := c.closed
		c.mu.Unlock()
		return moelua.Bool(isClosed), nil
	})
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := methods.SetString("closed", closedFn); err != nil {
		return luatask.WrapError(err)
	}

	syncCloseFn, err := s.TryNewFunc1("host.ws.__close", func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if c, ok := s.CheckUserdata[*wsConn](luatask.Arg(args, 0), wsMetaName); ok && c != nil {
			c.closeImmediate(websocket.StatusNormalClosure, "")
		}
		return moelua.Nil(), nil
	})
	if err != nil {
		return luatask.WrapError(err)
	}
	if err := mt.SetString("__close", syncCloseFn); err != nil {
		return luatask.WrapError(err)
	}
	return luatask.WrapError(mt.SetString("__gc", syncCloseFn))
}

func buildWSFrameValues(s *moelua.State, frame wsFrame) ([]moelua.Value, error) {
	dataVal, err := s.TryString(frame.data)
	if err != nil {
		return nil, err
	}
	pin := s.Pin(dataVal)
	defer pin.Release()
	kindStr := "text"
	if frame.isBinary {
		kindStr = "binary"
	}
	kindVal, err := s.TryString(kindStr)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{dataVal, kindVal}, nil
}

func buildWSTimeoutValues(s *moelua.State) ([]moelua.Value, error) {
	v, err := s.TryString("timeout")
	if err != nil {
		return nil, err
	}
	return []moelua.Value{moelua.Nil(), v}, nil
}

func (c *wsConn) buildClosedValues(s *moelua.State) ([]moelua.Value, error) {
	c.mu.Lock()
	kind := c.closeKind
	code := c.closeCode
	reason := c.closeReason
	c.mu.Unlock()
	if kind == "" {
		kind = "closed"
	}
	kindVal, err := s.TryString(kind)
	if err != nil {
		return nil, err
	}
	kPin := s.Pin(kindVal)
	defer kPin.Release()
	reasonVal, err := s.TryString(reason)
	if err != nil {
		return nil, err
	}
	if kind == "error" {
		return []moelua.Value{moelua.Nil(), kindVal, reasonVal}, nil
	}
	return []moelua.Value{moelua.Nil(), kindVal, moelua.Int(int64(code)), reasonVal}, nil
}

// CloseAll closes all active WebSocket connections.
func (m *WebSocketManager) CloseAll() {
	m.mu.Lock()
	m.closed = true
	list := make([]*wsConn, 0, len(m.conns))
	for c := range m.conns {
		list = append(list, c)
	}
	m.conns = make(map[*wsConn]struct{})
	m.mu.Unlock()

	for _, c := range list {
		c.closeLocal(websocket.StatusGoingAway, "instance stopping")
	}
}

// wsHeaderCaseTransport preserves exact RFC 6455 Sec-WebSocket-* header casing on the wire.
// Go's textproto.CanonicalMIMEHeaderKey folds "Sec-WebSocket-Key" to "Sec-Websocket-Key", which
// strict RFC 6455 servers (such as WeCom's Wwebsvr) reject with HTTP 404.
type wsHeaderCaseTransport struct {
	base http.RoundTripper
}

func (t wsHeaderCaseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for _, pair := range [][2]string{
		{"Sec-Websocket-Key", "Sec-WebSocket-Key"},
		{"Sec-Websocket-Version", "Sec-WebSocket-Version"},
		{"Sec-Websocket-Protocol", "Sec-WebSocket-Protocol"},
		{"Sec-Websocket-Extensions", "Sec-WebSocket-Extensions"},
	} {
		if vals, ok := clone.Header[pair[0]]; ok {
			delete(clone.Header, pair[0])
			clone.Header[pair[1]] = vals
		}
	}
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

func (m *WebSocketManager) luaConnectStart(s *moelua.State, args []moelua.Value) (int64, error) {
	if m.guard == nil || !m.guard.Enabled() {
		return 0, errors.New("host.ws: network access is not permitted")
	}
	rawURL, err := luatask.ArgString(s, args, 0)
	if err != nil || rawURL == "" {
		return 0, errors.New("host.ws.connect: url string is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return 0, fmt.Errorf("host.ws.connect: invalid url: %w", err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "ws" && scheme != "wss" {
		return 0, fmt.Errorf("host.ws.connect: unsupported scheme %q (expected ws or wss)", parsed.Scheme)
	}
	if err := m.guard.CheckHost(parsed.Hostname()); err != nil {
		return 0, err
	}

	headers := http.Header{}
	var subprotocols []string
	dialTimeout := defaultWSDialTimeout
	c := &wsConn{
		mgr:    m,
		frames: make(chan wsFrame, wsFrameBufferCap),
	}

	if optsVal := luatask.Arg(args, 1); optsVal.IsTable() {
		optsTbl := s.TableOf(optsVal)
		if hv := optsTbl.GetString("headers"); hv.IsTable() {
			if raw, err := luatask.ToGo(s, hv); err == nil {
				if mp, ok := raw.(map[string]any); ok {
					for k, v := range mp {
						if str, ok := v.(string); ok {
							headers.Set(k, str)
						}
					}
				}
			}
		}
		if pv := optsTbl.GetString("protocols"); pv.IsTable() {
			if raw, err := luatask.ToGo(s, pv); err == nil {
				if arr, ok := raw.([]any); ok {
					for _, item := range arr {
						if str, ok := item.(string); ok {
							subprotocols = append(subprotocols, str)
						}
					}
				}
			}
		}
		if pv := optsTbl.GetString("pingIntervalMs"); !pv.IsNil() {
			if pv.IsInt() && pv.Int() > 0 {
				c.pingInterval = max(time.Duration(pv.Int())*time.Millisecond, time.Second)
			} else if pv.IsFloat() && pv.Float() > 0 {
				c.pingInterval = max(time.Duration(pv.Float())*time.Millisecond, time.Second)
			}
		}
		if tv := optsTbl.GetString("timeoutMs"); !tv.IsNil() {
			if tv.IsInt() && tv.Int() > 0 {
				dialTimeout = min(time.Duration(tv.Int())*time.Millisecond, maxHTTPTimeout)
			} else if tv.IsFloat() && tv.Float() > 0 && !math.IsNaN(tv.Float()) && !math.IsInf(tv.Float(), 0) {
				dialTimeout = min(time.Duration(tv.Float())*time.Millisecond, maxHTTPTimeout)
			}
		}
	}

	callCtx := m.loop.CurrentCallContext()
	opID, resolve := m.loop.NewAsyncOp()
	go func() {
		c.ctx, c.cancel = context.WithCancel(m.base)
		dialCtx, dialCancel := context.WithTimeout(callCtx, dialTimeout)
		stopBase := context.AfterFunc(c.ctx, dialCancel)
		httpClient := m.guard.NewHTTPClient(0)
		httpClient.Transport = wsHeaderCaseTransport{base: httpClient.Transport}
		dialOpts := &websocket.DialOptions{
			HTTPClient:   httpClient,
			HTTPHeader:   headers,
			Subprotocols: subprotocols,
		}
		conn, _, err := websocket.Dial(dialCtx, rawURL, dialOpts)
		stopBase()
		dialCancel()
		if err != nil {
			c.cancel()
			luatask.ResolveErr(resolve, fmt.Errorf("host.ws.connect: %w", err))
			return
		}
		if callErr := callCtx.Err(); callErr != nil {
			_ = conn.Close(websocket.StatusGoingAway, "call canceled")
			c.cancel()
			luatask.ResolveErr(resolve, fmt.Errorf("host.ws.connect: %w", callErr))
			return
		}
		conn.SetReadLimit(4 << 20) // 4 MiB max WS frame
		c.conn = conn

		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			_ = conn.Close(websocket.StatusGoingAway, "instance closed")
			c.cancel()
			luatask.ResolveErr(resolve, errors.New("host.ws.connect: instance closed"))
			return
		}
		m.conns[c] = struct{}{}
		m.mu.Unlock()

		if c.pingInterval > 0 {
			go c.pingLoop()
		}
		go c.readLoop()

		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			mt := s.GetMetatableByName(wsMetaName)
			ud, allocErr := s.NewUserdataWithMeta(c, mt)
			if allocErr != nil {
				c.closeImmediate(websocket.StatusGoingAway, "alloc failed")
				return moelua.Nil(), allocErr
			}
			return ud, nil
		})
	}()
	return opID, nil
}

func (c *wsConn) pingLoop() {
	wheel := c.mgr.wheel.Load()

	for {
		if wheel != nil {
			if err := wheel.Sleep(c.ctx, c.pingInterval); err != nil {
				return
			}
		} else {
			t := time.NewTimer(c.pingInterval)
			select {
			case <-c.ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
		pctx, cancel := context.WithTimeout(c.ctx, min(c.pingInterval, 15*time.Second))
		err := c.conn.Ping(pctx)
		cancel()
		if err != nil {
			c.closeLocalError(websocket.StatusGoingAway, "heartbeat ping failed")
			return
		}
	}
}

func (c *wsConn) readLoop() {
	defer func() {
		c.mgr.mu.Lock()
		delete(c.mgr.conns, c)
		c.mgr.mu.Unlock()
		close(c.frames)
	}()

	for {
		msgType, data, err := c.conn.Read(c.ctx)
		if err != nil {
			code := int(websocket.CloseStatus(err))
			reason := err.Error()
			isNormal := code == int(websocket.StatusNormalClosure) || code == int(websocket.StatusGoingAway) || errors.Is(c.ctx.Err(), context.Canceled)
			c.mu.Lock()
			if c.closeKind == "" {
				if isNormal {
					c.closeKind = "closed"
					if code > 0 {
						c.closeCode = code
					} else {
						c.closeCode = int(websocket.StatusNormalClosure)
					}
				} else {
					c.closeKind = "error"
					c.closeCode = code
				}
				c.closeReason = reason
			}
			c.closed = true
			c.mu.Unlock()
			return
		}

		frame := wsFrame{
			data:     string(data),
			isBinary: msgType == websocket.MessageBinary,
		}
		select {
		case c.frames <- frame:
		case <-c.ctx.Done():
			c.mu.Lock()
			if c.closeKind == "" {
				c.closeKind = "closed"
				c.closeCode = int(websocket.StatusNormalClosure)
			}
			c.closed = true
			c.mu.Unlock()
			return
		}
	}
}

func (c *wsConn) closeImmediate(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	already := c.closed
	c.closed = true
	if c.closeKind == "" {
		c.closeKind = "closed"
		c.closeCode = int(code)
		c.closeReason = reason
	}
	c.mu.Unlock()
	if already {
		return
	}
	if c.cancel != nil {
		c.cancel()
	}
	if c.conn != nil {
		_ = c.conn.CloseNow()
	}
}

func (c *wsConn) closeLocalError(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	already := c.closed
	c.closed = true
	if c.closeKind == "" {
		c.closeKind = "error"
		c.closeCode = int(code)
		c.closeReason = reason
	}
	c.mu.Unlock()
	if already {
		return
	}
	if c.cancel != nil {
		c.cancel()
	}
	if c.conn != nil {
		_ = c.conn.CloseNow()
	}
}

func (c *wsConn) closeLocal(code websocket.StatusCode, reason string) {
	c.mu.Lock()
	already := c.closed
	c.closed = true
	if c.closeKind == "" {
		c.closeKind = "closed"
		c.closeCode = int(code)
		c.closeReason = reason
	}
	c.mu.Unlock()
	if already {
		return
	}
	if c.conn != nil {
		_ = c.conn.Close(code, reason)
	}
	if c.cancel != nil {
		c.cancel()
	}
}

// WebhookRequest carries a raw HTTP webhook payload delivered by the host into a channel plugin.
type WebhookRequest struct {
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Query   string            `json:"query,omitempty"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
}

// MarshalLua converts WebhookRequest directly into a Lua table without reflection.
func (r WebhookRequest) MarshalLua(s *moelua.State) (moelua.Value, error) {
	tbl, err := s.TryNewTable(0, 5)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	for _, pair := range [3][2]string{
		{"method", r.Method},
		{"path", r.Path},
		{"body", r.Body},
	} {
		sv, err := s.TryString(pair[1])
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString(pair[0], sv); err != nil {
			return moelua.Nil(), err
		}
	}
	if r.Query != "" {
		qv, err := s.TryString(r.Query)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString("query", qv); err != nil {
			return moelua.Nil(), err
		}
	}
	hv, err := luatask.FromGo(s, r.Headers)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("headers", hv); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

// WebhookResponse is the HTTP response returned by a channel plugin's handleWebhook export.
type WebhookResponse struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
}

// WebhookHandler handles an inbound webhook request for a plugin instance.
type WebhookHandler func(ctx context.Context, req WebhookRequest) (WebhookResponse, error)

// WebhookDispatcher routes host-managed HTTP webhook traffic to registered channel instances.
type WebhookDispatcher struct {
	mu       sync.RWMutex
	handlers map[string]WebhookHandler
	maxBody  int64
}

// NewWebhookDispatcher creates a WebhookDispatcher with a 4 MiB default body limit.
func NewWebhookDispatcher() *WebhookDispatcher {
	return &WebhookDispatcher{
		handlers: make(map[string]WebhookHandler),
		maxBody:  4 << 20,
	}
}

// Register binds a webhook route key (e.g. instance ID) to handler.
func (d *WebhookDispatcher) Register(routeKey string, handler WebhookHandler) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.handlers[routeKey] = handler
}

// Unregister removes routeKey.
func (d *WebhookDispatcher) Unregister(routeKey string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.handlers, routeKey)
}

// ServeHTTP dispatches POST/GET requests under /webhooks/<routeKey>[/subpath] to the registered plugin.
func (d *WebhookDispatcher) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/webhooks/")
	routeKey, subPath, _ := strings.Cut(trimmed, "/")
	if routeKey == "" {
		http.NotFound(w, r)
		return
	}
	d.mu.RLock()
	h, ok := d.handlers[routeKey]
	d.mu.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}

	body, err := readLimited(r.Body, d.maxBody)
	if err != nil {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	hdrs := make(map[string]string, len(r.Header))
	for k, vals := range r.Header {
		if len(vals) > 0 {
			hdrs[strings.ToLower(k)] = strings.Join(vals, ", ")
		}
	}
	res, err := h(r.Context(), WebhookRequest{
		Method:  r.Method,
		Path:    "/" + subPath,
		Query:   r.URL.RawQuery,
		Headers: hdrs,
		Body:    string(body),
	})
	if err != nil {
		http.Error(w, "webhook handler failed", http.StatusInternalServerError)
		return
	}
	for k, v := range res.Headers {
		w.Header().Set(k, v)
	}
	status := res.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(res.Body))
}
