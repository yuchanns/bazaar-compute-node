package ipc

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// ServiceName is the native service that serves the socket.
const ServiceName = "bcn_ipc"

// ServerOption configures optional transports on the .ipc server.
type ServerOption func(*server)

// WithHTTP serves HTTP/1.1 requests arriving on the same socket alongside NDJSON frames.
func WithHTTP(build func(Invoke) http.Handler) ServerOption {
	return func(s *server) { s.httpBuild = build }
}

// WithInternalRemote registers a built-in Go remote handler that can invoke other services.
func WithInternalRemote(service string, build func(Invoke) Handler) ServerOption {
	return func(s *server) {
		if s.internalRemotes == nil {
			s.internalRemotes = map[string]func(Invoke) Handler{}
		}
		s.internalRemotes[service] = build
	}
}

// WithDirectCall receives an in-process caller backed by the .ipc router without
// traversing the socket transport.
func WithDirectCall(bind func(func(context.Context, Request) (any, error))) ServerOption {
	return func(s *server) { s.bindCall = bind }
}

// Contrib serves endpoint: a call to one of remotes is answered by it in Go, any
// other is sent to the Lua service route names.
func Contrib(endpoint string, route Route, remotes map[string]Handler, opts ...ServerOption) *contrib.Contrib {
	return contrib.New("ipc", contrib.WithService(ServiceName, func() runtime.ServiceHandler {
		s := &server{endpoint: endpoint, route: route, remotes: maps.Clone(remotes)}
		if s.remotes == nil {
			s.remotes = map[string]Handler{}
		}
		for _, opt := range opts {
			opt(s)
		}
		if s.httpBuild != nil {
			s.httpHandler = s.httpBuild(s.invoke)
		}
		for name, build := range s.internalRemotes {
			if _, exists := s.remotes[name]; !exists {
				s.remotes[name] = build(s.invoke)
			}
		}
		if s.bindCall != nil {
			s.bindCall(s.callDirect)
		}
		return s
	}))
}

type luaCall struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type server struct {
	endpoint        string
	route           Route
	remotes         map[string]Handler
	httpBuild       func(Invoke) http.Handler
	httpHandler     http.Handler
	httpListener    *connListener
	httpServer      *http.Server
	internalRemotes map[string]func(Invoke) Handler
	bindCall        func(func(context.Context, Request) (any, error))
	listener        net.Listener
	node            *runtime.Node
	handle          uint32

	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	closed   bool
	conns    map[net.Conn]struct{}
	nextCall uint64
	luaCalls map[uint32]map[uint64]*luaCall
}

// Init registers .ipc and, when endpoint is non-empty, listens on the socket/pipe,
// refusing to bind an endpoint another running node already owns.
func (s *server) Init(actor *runtime.Actor, _ string) error {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.node, s.handle = actor.Node(), actor.Handle()
	s.ctx, s.cancel = ctx, cancel
	s.conns = map[net.Conn]struct{}{}
	s.luaCalls = map[uint32]map[uint64]*luaCall{}
	s.mu.Unlock()
	s.node.Command(actor, "REG", ".ipc")
	if s.endpoint == "" {
		return nil
	}
	l, err := listen(s.endpoint)
	if err != nil {
		cancel()
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		return fmt.Errorf("ipc: %w", err)
	}
	s.listener = l
	if s.httpHandler != nil {
		s.httpListener = newConnListener(l.Addr())
		s.httpServer = &http.Server{
			Handler:     s.httpHandler,
			BaseContext: func(net.Listener) context.Context { return s.ctx },
		}
		go func() { _ = s.httpServer.Serve(s.httpListener) }()
	}
	go s.accept()
	return nil
}

func (s *server) accept() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()
		go s.serve(conn)
	}
}

func (s *server) serve(conn net.Conn) {
	br := bufio.NewReaderSize(conn, 64<<10)
	if s.httpListener != nil {
		if first, err := br.Peek(1); err == nil && first[0] != '{' {
			s.mu.Lock()
			delete(s.conns, conn)
			s.mu.Unlock()
			if !s.httpListener.handoff(&peekedConn{Conn: conn, br: br}) {
				conn.Close()
			}
			return
		}
	}
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		conn.Close()
	}()
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	replies := make(chan reply)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for r := range replies {
			if writeReply(conn, r) != nil {
				cancel()
				conn.Close()
			}
		}
	}()
	calls := map[string]context.CancelFunc{}
	finished := make(chan string)
	scanner := bufio.NewScanner(br)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	lines := make(chan []byte)
	go func() {
		defer close(lines)
		for scanner.Scan() {
			lines <- append([]byte(nil), scanner.Bytes()...)
		}
	}()
	pending := 0
	for lines != nil || pending > 0 {
		select {
		case line, ok := <-lines:
			if !ok {
				lines = nil
				cancel()
				continue
			}
			var f frame
			if err := json.Unmarshal(line, &f, lualib.Int64Numbers); err != nil {
				continue
			}
			if f.Kind == "cancel" {
				if stop, ok := calls[f.ID]; ok {
					stop()
				}
				continue
			}
			if f.Kind != "call" || f.Request == nil {
				continue
			}
			if ctx.Err() != nil {
				continue
			}
			if _, dup := calls[f.ID]; dup {
				replies <- reply{
					ID: f.ID,
					Response: Response{
						Kind:    "error",
						Type:    "ValueError",
						Message: "duplicate in-flight request id: " + f.ID,
					},
				}
				continue
			}
			callCtx, stop := context.WithCancel(ctx)
			calls[f.ID] = stop
			pending++
			go func(id string, r Request) {
				replies <- reply{ID: id, Response: s.handleRequest(callCtx, r)}
				finished <- id
			}(f.ID, *f.Request)
		case id := <-finished:
			if stop, ok := calls[id]; ok {
				stop()
				delete(calls, id)
			}
			pending--
		}
	}
	close(replies)
	<-done
}

func (s *server) invoke(ctx context.Context, service, method string, args ...any) (any, error) {
	resp := s.handleRequest(ctx, Request{Service: service, Method: method, Args: args})
	if resp.Kind == "error" {
		return nil, &RemoteError{Type: resp.Type, Message: resp.Message}
	}
	return resp.Value, nil
}

func (s *server) callDirect(ctx context.Context, r Request) (any, error) {
	s.mu.Lock()
	closed := s.closed
	node := s.node
	baseCtx := s.ctx
	s.mu.Unlock()
	if closed || node == nil || baseCtx == nil {
		return nil, ErrUnavailable
	}
	if r.Args == nil {
		r.Args = []any{}
	}
	callCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(baseCtx, cancel)
	defer func() {
		stop()
		cancel()
	}()
	resp := s.handleRequest(callCtx, r)
	if resp.Kind == "error" {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if baseCtx.Err() != nil {
			return nil, ErrUnavailable
		}
		return nil, &RemoteError{Type: resp.Type, Message: resp.Message}
	}
	return resp.Value, nil
}

// connListener feeds already-accepted HTTP connections into a standard net/http.Server.
type connListener struct {
	addr  net.Addr
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func newConnListener(addr net.Addr) *connListener {
	return &connListener{addr: addr, conns: make(chan net.Conn), done: make(chan struct{})}
}

func (l *connListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *connListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *connListener) Addr() net.Addr { return l.addr }

func (l *connListener) handoff(c net.Conn) bool {
	select {
	case l.conns <- c:
		return true
	case <-l.done:
		return false
	}
}

type peekedConn struct {
	net.Conn
	br *bufio.Reader
}

func (c *peekedConn) Read(p []byte) (int, error) { return c.br.Read(p) }

func (s *server) handleRequest(ctx context.Context, r Request) Response {
	if remote, ok := s.remotes[r.Service]; ok {
		value, err := remote(ctx, r)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) ||
				(errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), context.DeadlineExceeded)) {
				return Response{Kind: "error", Type: "TimeoutError", Message: err.Error()}
			}
			if errors.Is(err, context.Canceled) {
				return Response{Kind: "error", Type: "CancelledError", Message: err.Error()}
			}
			var re *RemoteError
			if errors.As(err, &re) {
				kind := re.Type
				if kind == "" {
					kind = "ValueError"
				}
				return Response{Kind: "error", Type: kind, Message: re.Message}
			}
			return Response{Kind: "error", Type: "ValueError", Message: err.Error()}
		}
		return Response{Kind: "result", Value: value}
	}
	target, args := s.route(r)
	if target == "" {
		return Response{Kind: "error", Type: "LookupError", Message: "unknown remote service: " + r.Service}
	}
	out, err := s.node.CallLua(ctx, target, args...)
	if err != nil {
		kind := "ValueError"
		switch {
		case errors.Is(err, context.DeadlineExceeded),
			errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), context.DeadlineExceeded):
			kind = "TimeoutError"
		case errors.Is(err, context.Canceled):
			kind = "CancelledError"
		}
		return Response{Kind: "error", Type: kind, Message: err.Error()}
	}
	if len(out) > 1 && out[0] == "error" {
		message, _ := out[1].(string)
		kind := "ValueError"
		if len(out) > 2 {
			if t, ok := out[2].(string); ok && t != "" {
				kind = t
			}
		}
		return Response{Kind: "error", Type: kind, Message: message}
	}
	if len(out) > 1 && out[0] == "ok_json" {
		raw, ok := out[1].(string)
		if !ok {
			return Response{Kind: "error", Type: "ValueError", Message: "ipc: invalid json response"}
		}
		value, err := lualib.UnmarshalJSONAny([]byte(raw))
		if err != nil {
			return Response{Kind: "error", Type: "ValueError", Message: "ipc: invalid json response: " + err.Error()}
		}
		return Response{Kind: "result", Value: value}
	}
	var value any
	if len(out) > 1 {
		value = lualib.UnpackToGo(out[1])
	}
	return Response{Kind: "result", Value: value}
}

func marshalWireResponse(resp Response) ([]byte, error) {
	if resp.Kind == "error" {
		kind := resp.Type
		if kind == "" {
			kind = "ValueError"
		}
		return json.Marshal(struct {
			Kind    string `json:"kind"`
			Type    string `json:"type"`
			Message string `json:"message"`
		}{Kind: "error", Type: kind, Message: resp.Message})
	}
	return json.Marshal(struct {
		Kind  string `json:"kind"`
		Value any    `json:"value"`
	}{Kind: "result", Value: resp.Value})
}

func (s *server) replyLua(dest uint32, session int32, values ...any) {
	if session == 0 {
		return
	}
	data, err := runtime.PackGoValues(values...)
	if err != nil {
		data, _ = runtime.PackGoValues("error", err.Error())
	}
	s.node.Send(nil, s.handle, dest, runtime.PTypeResponse, session, data)
}

func argAt[T any](args []any, i int) T {
	var zero T
	if i >= len(args) {
		return zero
	}
	v, _ := args[i].(T)
	return v
}

// Dispatch handles Lua commands on .ipc:
//   - call(service, method, argsJSON, kwargsJSON, timeoutMs): invokes the IPC router
//     with the same remotes + route path as socket clients, replying ("ok", wireJSON)
//     where wireJSON matches the sidecar Result or Failure JSON object.
//   - cancel(): cancels every in-flight call started by msg.Source and replies ("ok")
//     once they complete (bounded by node close / 5s).
func (s *server) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) == 0 {
		s.replyLua(msg.Source, msg.Session, "error", "ipc: malformed request")
		return nil
	}
	switch args[0] {
	case "call":
		s.dispatchCall(msg.Source, msg.Session, args[1:])
	case "cancel":
		s.dispatchCancel(msg.Source, msg.Session)
	default:
		s.replyLua(msg.Source, msg.Session, "error", fmt.Sprintf("ipc: unknown command %v", args[0]))
	}
	return nil
}

func (s *server) dispatchCall(source uint32, session int32, args []any) {
	service := argAt[string](args, 0)
	method := argAt[string](args, 1)
	if service == "" || method == "" {
		s.replyLua(source, session, "error", "ipc: call requires service and method")
		return
	}
	var reqArgs []any
	if rawArgs := argAt[string](args, 2); rawArgs != "" {
		if err := json.Unmarshal([]byte(rawArgs), &reqArgs, lualib.Int64Numbers); err != nil {
			s.replyLua(source, session, "error", "ipc: invalid args json: "+err.Error())
			return
		}
	}
	var reqKwargs map[string]any
	if rawKwargs := argAt[string](args, 3); rawKwargs != "" {
		if err := json.Unmarshal([]byte(rawKwargs), &reqKwargs, lualib.Int64Numbers); err != nil {
			s.replyLua(source, session, "error", "ipc: invalid kwargs json: "+err.Error())
			return
		}
	}
	timeoutMs := argAt[int64](args, 4)
	req := Request{Service: service, Method: method, Args: reqArgs, Kwargs: reqKwargs}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		raw, _ := marshalWireResponse(Response{Kind: "error", Type: "CancelledError", Message: "ipc: server closed"})
		s.replyLua(source, session, "ok", string(raw))
		return
	}
	s.nextCall++
	id := s.nextCall
	callCtx, cancelCall := context.WithCancel(s.ctx)
	lc := &luaCall{cancel: cancelCall, done: make(chan struct{})}
	if s.luaCalls[source] == nil {
		s.luaCalls[source] = map[uint64]*luaCall{}
	}
	s.luaCalls[source][id] = lc
	s.mu.Unlock()

	go func() {
		defer func() {
			s.mu.Lock()
			if owned := s.luaCalls[source]; owned != nil {
				delete(owned, id)
				if len(owned) == 0 {
					delete(s.luaCalls, source)
				}
			}
			s.mu.Unlock()
			cancelCall()
			close(lc.done)
		}()
		runCtx := callCtx
		if timeoutMs > 0 {
			if timeoutMs > runtime.MaxTimerDelay.Milliseconds() {
				raw, _ := marshalWireResponse(Response{Kind: "error", Type: "ValueError", Message: runtime.ErrInvalidTimerDelay.Error()})
				s.replyLua(source, session, "ok", string(raw))
				return
			}
			bounded, stop, err := s.node.Timer().WithTimeout(callCtx, time.Duration(timeoutMs)*time.Millisecond)
			if err != nil {
				raw, _ := marshalWireResponse(Response{Kind: "error", Type: "ValueError", Message: err.Error()})
				s.replyLua(source, session, "ok", string(raw))
				return
			}
			defer stop()
			runCtx = bounded
		}
		resp := s.handleRequest(runCtx, req)
		raw, err := marshalWireResponse(resp)
		if err != nil {
			raw, _ = marshalWireResponse(Response{
				Kind:    "error",
				Type:    "ValueError",
				Message: "ipc: failed to encode response: " + err.Error(),
			})
		}
		s.replyLua(source, session, "ok", string(raw))
	}()
}

func (s *server) dispatchCancel(source uint32, session int32) {
	s.mu.Lock()
	owned := s.luaCalls[source]
	delete(s.luaCalls, source)
	s.mu.Unlock()
	if len(owned) == 0 {
		s.replyLua(source, session, "ok")
		return
	}
	dones := make([]chan struct{}, 0, len(owned))
	for _, lc := range owned {
		lc.cancel()
		dones = append(dones, lc.done)
	}
	if session == 0 {
		return
	}
	go func() {
		waitCtx := s.ctx
		if bounded, stop, err := s.node.Timer().WithTimeout(s.ctx, 5*time.Second); err == nil {
			waitCtx = bounded
			defer stop()
		}
		for _, done := range dones {
			select {
			case <-done:
			case <-waitCtx.Done():
				s.replyLua(source, session, "ok")
				return
			}
		}
		s.replyLua(source, session, "ok")
	}()
}

func (s *server) Signal(*runtime.Actor, int) {}

func (s *server) Close(*runtime.Actor) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	conns := make([]net.Conn, 0, len(s.conns))
	for conn := range s.conns {
		conns = append(conns, conn)
	}
	clear(s.conns)
	for _, owned := range s.luaCalls {
		for _, lc := range owned {
			lc.cancel()
		}
	}
	clear(s.luaCalls)
	s.mu.Unlock()

	if s.cancel != nil {
		s.cancel()
	}
	if s.httpListener != nil {
		_ = s.httpListener.Close()
	}
	if s.httpServer != nil {
		_ = s.httpServer.Close()
	}
	if s.listener != nil {
		s.listener.Close()
	}
	for _, conn := range conns {
		conn.Close()
	}
}
