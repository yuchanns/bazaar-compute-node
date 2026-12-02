package ipc

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// ServiceName is the native service that serves the socket.
const ServiceName = "bcn_ipc"

// Contrib serves endpoint: a call to one of remotes is answered by it in Go, any
// other is sent to the Lua service route names.
func Contrib(endpoint string, route Route, remotes map[string]Handler) *contrib.Contrib {
	return contrib.New("ipc", contrib.WithService(ServiceName, func() runtime.ServiceHandler {
		return &server{endpoint: endpoint, route: route, remotes: remotes}
	}))
}

type server struct {
	endpoint string
	route    Route
	remotes  map[string]Handler
	listener net.Listener
	node     *runtime.Node

	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
}

// Init listens on the endpoint, refusing one another node still serves, as 0.3's
// sidecars do.
func (s *server) Init(actor *runtime.Actor, _ string) error {
	s.node = actor.Node()
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.conns = map[net.Conn]struct{}{}
	l, err := listen(s.endpoint)
	if err != nil {
		return fmt.Errorf("ipc: %w", err)
	}
	s.listener = l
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
	scanner := bufio.NewScanner(conn)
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
			if err := unmarshalJSON(line, &f); err != nil {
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
			for i, v := range f.Request.Args {
				f.Request.Args[i] = normalizeJSONNumbers(v)
			}
			for k, v := range f.Request.Kwargs {
				f.Request.Kwargs[k] = normalizeJSONNumbers(v)
			}
			callCtx, stop := context.WithCancel(ctx)
			calls[f.ID] = stop
			pending++
			go func(id string, r Request) {
				replies <- reply{ID: id, Response: s.handle(callCtx, r)}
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

func (s *server) handle(ctx context.Context, r Request) Response {
	if remote, ok := s.remotes[r.Service]; ok {
		value, err := remote(ctx, r)
		if err != nil {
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
		if errors.Is(err, context.Canceled) {
			kind = "CancelledError"
		}
		return Response{Kind: "error", Type: kind, Message: err.Error()}
	}
	if len(out) > 1 && out[0] == "error" {
		message, _ := out[1].(string)
		return Response{Kind: "error", Type: "ValueError", Message: message}
	}
	if len(out) > 1 && out[0] == "ok_json" {
		raw, ok := out[1].(string)
		if !ok {
			return Response{Kind: "error", Type: "ValueError", Message: "ipc: invalid json response"}
		}
		var value any
		if err := unmarshalJSON([]byte(raw), &value); err != nil {
			return Response{Kind: "error", Type: "ValueError", Message: "ipc: invalid json response: " + err.Error()}
		}
		return Response{Kind: "result", Value: normalizeJSONNumbers(value)}
	}
	var value any
	if len(out) > 1 {
		value = plain(out[1])
	}
	return Response{Kind: "result", Value: value}
}

// plain turns an unpacked Lua value into JSON-shaped Go values; an empty table is an
// empty list.
func plain(v any) any {
	t, ok := v.(map[any]any)
	if !ok {
		return v
	}
	if len(t) == 0 {
		return []any{}
	}
	{
		items := make([]any, len(t))
		for i := range items {
			item, ok := t[int64(i+1)]
			if !ok {
				items = nil
				break
			}
			items[i] = plain(item)
		}
		if items != nil {
			return items
		}
	}
	obj := make(map[string]any, len(t))
	for k, item := range t {
		obj[fmt.Sprint(k)] = plain(item)
	}
	return obj
}

func (s *server) Dispatch(*runtime.Actor, *runtime.Message) error { return nil }
func (s *server) Signal(*runtime.Actor, int)                      {}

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
	s.mu.Unlock()

	if s.cancel != nil {
		s.cancel()
	}
	if s.listener != nil {
		s.listener.Close()
	}
	for _, conn := range conns {
		conn.Close()
	}
}
