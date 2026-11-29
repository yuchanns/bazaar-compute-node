package ipc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// Request is a single line-delimited JSON-RPC frame over local IPC (supporting both call and cancel frames).
type Request struct {
	Kind   string          `json:"kind,omitempty"`
	ID     string          `json:"id,omitempty"`
	Token  string          `json:"token,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
}

// Response is a single line-delimited JSON-RPC response over local IPC.
type Response struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  *RPCError       `json:"error,omitempty"`
}

// RPCError carries structured error fields (including bcc stable codes and draft metadata).
type RPCError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	DraftSaved bool   `json:"draftSaved,omitempty"`
	NextAction string `json:"nextAction,omitempty"`
	Extra      any    `json:"extra,omitempty"`
}

func (e *RPCError) Error() string { return e.Message }

// SessionClaims identifies the authenticated session behind a BCN_SESSION_TOKEN.
type SessionClaims struct {
	AgentID        string
	ActorID        string
	SessionID      string
	ConversationID string
	WorkspaceDir   string
	Mode           string
	IsAdmin        bool
	RouteMeta      map[string]string
}

// Handler executes an authenticated IPC method.
type Handler func(ctx context.Context, claims SessionClaims, params json.RawMessage) (any, error)

const (
	// DefaultCallTimeout bounds standard local IPC requests.
	DefaultCallTimeout = 30 * time.Second
	// NoTimeout disables server-side per-call deadlines (0.3 bcc/admin timeout=None parity).
	NoTimeout = time.Duration(-1)

	connectAttempts = 3
	firstRetryDelay = 250 * time.Millisecond
	lastRetryDelay  = 4 * time.Second
)

// Server serves local JSON-RPC over a Unix domain socket (Unix) or loopback endpoint (Windows).
type Server struct {
	homeDir  string
	endpoint string
	listener net.Listener

	mu             sync.RWMutex
	handlers       map[string]Handler
	methodTimeouts map[string]time.Duration
	tokens         map[string]SessionClaims
	httpHandler    http.Handler

	wg     sync.WaitGroup
	cancel context.CancelFunc
}

// NewServer binds the local IPC listener under homeDir/runtime/ and cleans stale sockets safely (N-MG-33).
func NewServer(homeDir string) (*Server, error) {
	ln, endpoint, err := listenLocal(homeDir)
	if err != nil {
		return nil, err
	}
	return &Server{
		homeDir:        homeDir,
		endpoint:       endpoint,
		listener:       ln,
		handlers:       make(map[string]Handler),
		methodTimeouts: make(map[string]time.Duration),
		tokens:         make(map[string]SessionClaims),
	}, nil
}

// Endpoint returns the IPC address passed to BCN_IPC_ENDPOINT.
func (s *Server) Endpoint() string { return s.endpoint }

// Register binds a JSON-RPC method name to handler with DefaultCallTimeout.
func (s *Server) Register(method string, handler Handler) {
	s.RegisterWithTimeout(method, DefaultCallTimeout, handler)
}

// RegisterNoTimeout binds a JSON-RPC method name to handler with no server-side deadline
// (matching 0.3 bcc timeout=None so large attachment uploads/retries are never cut off mid-flight).
func (s *Server) RegisterNoTimeout(method string, handler Handler) {
	s.RegisterWithTimeout(method, NoTimeout, handler)
}

// RegisterWithTimeout binds a JSON-RPC method name to handler with an explicit per-request deadline
// (or NoTimeout to disable the per-request deadline).
func (s *Server) RegisterWithTimeout(method string, timeout time.Duration, handler Handler) {
	if timeout == 0 {
		timeout = DefaultCallTimeout
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[method] = handler
	s.methodTimeouts[method] = timeout
}

// IssueToken registers a random capability token bound to claims.
func (s *Server) IssueToken(claims SessionClaims) string {
	var b [24]byte
	_, _ = rand.Read(b[:])
	tok := hex.EncodeToString(b[:])
	claims.RouteMeta = storage.CloneMeta(claims.RouteMeta)
	s.mu.Lock()
	s.tokens[tok] = claims
	s.mu.Unlock()
	return tok
}

// RevokeToken invalidates tok immediately.
func (s *Server) RevokeToken(tok string) {
	s.mu.Lock()
	delete(s.tokens, tok)
	s.mu.Unlock()
}

// ValidateToken resolves tok into its bound SessionClaims if valid.
func (s *Server) ValidateToken(tok string) (SessionClaims, bool) {
	s.mu.RLock()
	claims, ok := s.tokens[tok]
	s.mu.RUnlock()
	return claims, ok
}

// SetHTTPHandler registers an optional HTTP/1.1 handler served on the same local IPC listener
// whenever an incoming connection starts with an HTTP request line instead of JSON-RPC '{'.
func (s *Server) SetHTTPHandler(h http.Handler) {
	s.mu.Lock()
	s.httpHandler = h
	s.mu.Unlock()
}

// CallInProcess invokes a registered IPC method directly inside the server process using
// the exact same token validation, RouteMeta propagation, and per-method timeout as socket RPC.
func (s *Server) CallInProcess(ctx context.Context, token, method string, params any, resultOut any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return fmt.Errorf("ipc: marshal params: %w", err)
		}
		rawParams = b
	}

	s.mu.RLock()
	claims, tokOK := s.tokens[token]
	handler, methodOK := s.handlers[method]
	timeout := s.methodTimeouts[method]
	s.mu.RUnlock()

	if !tokOK {
		return &RPCError{Code: "UNAUTHORIZED", Message: "invalid or expired session token"}
	}
	if !methodOK {
		return &RPCError{Code: "METHOD_NOT_FOUND", Message: fmt.Sprintf("unknown IPC method %q", method)}
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	if timeout != NoTimeout {
		if timeout <= 0 {
			timeout = DefaultCallTimeout
		}
		reqCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if len(claims.RouteMeta) > 0 {
		reqCtx = storage.WithRouteMeta(reqCtx, claims.RouteMeta)
	}

	res, err := handler(reqCtx, claims, rawParams)
	if err != nil {
		if rpcErr, ok := errors.AsType[*RPCError](err); ok {
			return rpcErr
		}
		return &RPCError{Code: "INTERNAL_ERROR", Message: err.Error()}
	}
	if resultOut != nil && res != nil {
		raw, err := json.Marshal(res)
		if err != nil {
			return &RPCError{Code: "ENCODE_ERROR", Message: err.Error()}
		}
		if err := json.Unmarshal(raw, resultOut); err != nil {
			return fmt.Errorf("ipc: decode result: %w", err)
		}
	}
	return nil
}

// Start begins accepting local IPC connections in the background.
func (s *Server) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.wg.Go(func() {
		for {
			conn, err := s.listener.Accept()
			if err != nil {
				if runCtx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				continue
			}
			s.wg.Go(func() {
				s.handleConn(runCtx, conn)
			})
		}
	})
}

// Close closes the IPC listener, removes socket/endpoint files, and waits for active handlers.
func (s *Server) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	err := s.listener.Close()
	cleanupLocal(s.homeDir, s.endpoint)
	s.wg.Wait()
	return err
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(DefaultCallTimeout))

	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	})
	defer stopCancel()

	if ctx.Err() != nil {
		return
	}

	br := bufio.NewReaderSize(conn, 64<<10)
	first, err := br.Peek(1)
	if err != nil {
		return
	}
	if first[0] != '{' {
		s.mu.RLock()
		h := s.httpHandler
		s.mu.RUnlock()
		if h != nil {
			s.handleHTTPConn(ctx, conn, br, h)
		}
		return
	}

	line, err := readUnlimitedLine(br)
	if err != nil {
		return
	}

	var req Request
	if err := json.Unmarshal(line, &req); err != nil {
		writeResp(conn, Response{Error: &RPCError{Code: "INVALID_REQUEST", Message: err.Error()}})
		return
	}
	if req.Kind == "cancel" {
		return
	}

	s.mu.RLock()
	claims, tokOK := s.tokens[req.Token]
	handler, methodOK := s.handlers[req.Method]
	timeout := s.methodTimeouts[req.Method]
	s.mu.RUnlock()

	if !tokOK {
		writeResp(conn, Response{Error: &RPCError{Code: "UNAUTHORIZED", Message: "invalid or expired session token"}})
		return
	}
	if !methodOK {
		writeResp(conn, Response{Error: &RPCError{Code: "METHOD_NOT_FOUND", Message: fmt.Sprintf("unknown IPC method %q", req.Method)}})
		return
	}

	// Clear the read deadline once the request frame is received so we can monitor for
	// caller disconnect or explicit cancel frames (0.3 sidecar/streams.py:217-222, F69).
	_ = conn.SetDeadline(time.Time{})

	var reqCtx context.Context
	var cancelReq context.CancelFunc
	if timeout == NoTimeout {
		reqCtx, cancelReq = context.WithCancel(ctx)
	} else {
		if timeout <= 0 {
			timeout = DefaultCallTimeout
		}
		reqCtx, cancelReq = context.WithTimeout(ctx, timeout)
	}
	defer cancelReq()

	if len(claims.RouteMeta) > 0 {
		reqCtx = storage.WithRouteMeta(reqCtx, claims.RouteMeta)
	}

	var handlerDone atomic.Bool
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		for {
			nextLine, rerr := readUnlimitedLine(br)
			if rerr != nil {
				if !handlerDone.Load() {
					cancelReq()
				}
				return
			}
			var frame Request
			if json.Unmarshal(nextLine, &frame) == nil && frame.Kind == "cancel" {
				if frame.ID == "" || req.ID == "" || frame.ID == req.ID {
					cancelReq()
					return
				}
			}
		}
	}()

	res, err := handler(reqCtx, claims, req.Params)
	handlerDone.Store(true)

	_ = conn.SetWriteDeadline(time.Now().Add(DefaultCallTimeout))
	if err != nil {
		if rpcErr, ok := errors.AsType[*RPCError](err); ok {
			writeResp(conn, Response{Error: rpcErr})
		} else {
			writeResp(conn, Response{Error: &RPCError{Code: "INTERNAL_ERROR", Message: err.Error()}})
		}
	} else {
		raw, merr := json.Marshal(res)
		if merr != nil {
			writeResp(conn, Response{Error: &RPCError{Code: "ENCODE_ERROR", Message: merr.Error()}})
		} else {
			writeResp(conn, Response{Result: raw})
		}
	}
	_ = conn.Close()
	<-watchDone
}

func writeResp(conn net.Conn, resp Response) {
	b, _ := json.Marshal(resp)
	b = append(b, '\n')
	_, _ = conn.Write(b)
}

// readUnlimitedLine reads one newline-delimited JSON frame without an arbitrary byte cap
// (0.3 sidecar/streams.py:43-67 UnlimitedLineReader parity, F68).
func readUnlimitedLine(br *bufio.Reader) ([]byte, error) {
	line, err := br.ReadBytes('\n')
	if err != nil {
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return bytes.TrimRight(line, "\r\n"), nil
		}
		return nil, err
	}
	return bytes.TrimRight(line, "\r\n"), nil
}

type bufferedResponseWriter struct {
	header http.Header
	status int
	body   []byte
}

func (w *bufferedResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *bufferedResponseWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
}

func (w *bufferedResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	w.body = append(w.body, p...)
	return len(p), nil
}

func (s *Server) handleHTTPConn(ctx context.Context, conn net.Conn, br *bufio.Reader, h http.Handler) {
	_ = conn.SetReadDeadline(time.Now().Add(DefaultCallTimeout))
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	defer req.Body.Close()

	// Clear the connection deadline after parsing the HTTP request so long-running bcc
	// commands (e.g. large attachment uploads with retries) are bounded by handler policy
	// and caller cancellation rather than an arbitrary 40s transport cutoff.
	_ = conn.SetDeadline(time.Time{})

	rw := &bufferedResponseWriter{}
	h.ServeHTTP(rw, req.WithContext(ctx))

	status := rw.status
	if status == 0 {
		status = http.StatusOK
	}
	statusText := http.StatusText(status)
	if statusText == "" {
		statusText = "OK"
	}

	var buf strings.Builder
	buf.WriteString("HTTP/1.1 ")
	buf.WriteString(strconv.Itoa(status))
	buf.WriteByte(' ')
	buf.WriteString(statusText)
	buf.WriteString("\r\n")
	hdr := rw.Header()
	hdr.Set("Content-Length", strconv.Itoa(len(rw.body)))
	hdr.Set("Connection", "close")
	if hdr.Get("Content-Type") == "" {
		hdr.Set("Content-Type", "text/plain; charset=utf-8")
	}
	_ = hdr.Write(&buf)
	buf.WriteString("\r\n")

	_, _ = io.WriteString(conn, buf.String())
	if len(rw.body) > 0 {
		_, _ = conn.Write(rw.body)
	}
}

// DialError indicates that the local IPC socket or loopback endpoint could not be reached
// before any request was transmitted to the node.
type DialError struct {
	Endpoint string
	Err      error
}

func (e *DialError) Error() string { return fmt.Sprintf("ipc: connect %s: %v", e.Endpoint, e.Err) }
func (e *DialError) Unwrap() error { return e.Err }

// dialLocalWithRetry retries local IPC connection establishment up to 3 times with
// exponential backoff (250ms -> 500ms, capped at 4s), matching 0.3 sidecar/streams.py:147-165 (F70).
// Requests already written to a connection are never replayed.
func dialLocalWithRetry(ctx context.Context, endpoint string) (net.Conn, error) {
	delay := firstRetryDelay
	var lastErr error
	for attempt := 1; attempt <= connectAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		conn, err := dialLocal(ctx, endpoint)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		if attempt == connectAttempts || ctx.Err() != nil {
			break
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, ctx.Err()
			}
			// A short probe deadline (e.g. 500ms service readiness check) expired while backing off
			// after an unreachable dial attempt; preserve the underlying connection error as DialError.
			return nil, &DialError{Endpoint: endpoint, Err: lastErr}
		case <-t.C:
		}
		delay = min(delay*2, lastRetryDelay)
	}
	return nil, &DialError{Endpoint: endpoint, Err: lastErr}
}

// Call invokes a local IPC method directly (used by built-in bcc and CLI admin commands).
func Call(ctx context.Context, endpoint, token, method string, params any, resultOut any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	conn, err := dialLocalWithRetry(ctx, endpoint)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return ctx.Err()
		}
		if dialErr, ok := errors.AsType[*DialError](err); ok {
			return dialErr
		}
		return &DialError{Endpoint: endpoint, Err: err}
	}
	defer conn.Close()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Time{})
	}

	reqID := uuid.NewV7().String()
	var requestWritten atomic.Bool
	var writeMu sync.Mutex

	stopCancel := context.AfterFunc(ctx, func() {
		if requestWritten.Load() {
			cancelLine, _ := json.Marshal(Request{Kind: "cancel", ID: reqID})
			cancelLine = append(cancelLine, '\n')
			writeMu.Lock()
			_ = conn.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
			_, _ = conn.Write(cancelLine)
			writeMu.Unlock()
		}
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	})
	defer stopCancel()

	if err := ctx.Err(); err != nil {
		return err
	}

	var rawParams json.RawMessage
	if params != nil {
		rawParams, err = json.Marshal(params)
		if err != nil {
			return err
		}
	}

	line, err := json.Marshal(Request{Kind: "call", ID: reqID, Token: token, Method: method, Params: rawParams})
	if err != nil {
		return err
	}
	line = append(line, '\n')
	writeMu.Lock()
	_, err = conn.Write(line)
	if err == nil {
		requestWritten.Store(true)
	}
	writeMu.Unlock()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}

	br := bufio.NewReaderSize(conn, 64<<10)
	respLine, err := readUnlimitedLine(br)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if errors.Is(err, io.EOF) {
			return errors.New("ipc: empty response from node")
		}
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	var resp Response
	if err := json.Unmarshal(respLine, &resp); err != nil {
		return err
	}
	if resp.Error != nil {
		return resp.Error
	}
	if resultOut != nil && len(resp.Result) > 0 {
		return json.Unmarshal(resp.Result, resultOut)
	}
	return nil
}

type adminEndpointFile struct {
	Endpoint string `json:"endpoint"`
	Token    string `json:"token"`
}

func adminEndpointPath(homeDir string) string {
	return filepath.Join(homeDir, "runtime", "admin-ipc.json")
}

// WriteAdminEndpoint persists the running node's local admin IPC endpoint and token (0600)
// so online CLI commands (`bcn agent review`, `bcn agent add/edit/remove`) can route through the orchestrator.
func WriteAdminEndpoint(homeDir, endpoint, token string) error {
	dir := filepath.Join(homeDir, "runtime")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(adminEndpointFile{Endpoint: endpoint, Token: token})
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "admin-ipc.*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, adminEndpointPath(homeDir))
}

// RemoveAdminEndpoint deletes the local admin IPC descriptor on node shutdown.
func RemoveAdminEndpoint(homeDir string) {
	_ = os.Remove(adminEndpointPath(homeDir))
}

// CallAdmin attempts to invoke a control method on a running local node in homeDir.
// Returns (false, nil) ONLY when no node is reachable (missing/invalid descriptor or connection
// establishment failure) so callers can fall back to offline mode. Once a connection reaches the
// running node, any RPC, timeout, or transport error is returned with online=true so callers do
// not silently repeat potentially committed mutations offline.
func CallAdmin(ctx context.Context, homeDir, controlMethod string, params map[string]any, resultOut any) (bool, error) {
	raw, err := os.ReadFile(adminEndpointPath(homeDir))
	if err != nil {
		return false, nil
	}
	var info adminEndpointFile
	if err := json.Unmarshal(raw, &info); err != nil || info.Endpoint == "" || info.Token == "" {
		return false, nil
	}
	// 0.3 parity (agent/command/__init__.py:66-81, F67): admin client calls have no
	// arbitrary 2-minute deadline so long hot-reload/busy drains are not truncated.
	if ctx == nil {
		ctx = context.Background()
	}
	if held, known := probeNodeOwnershipLock(homeDir); known && !held {
		// Ownership lock exists on disk (e.g. Windows runtime/bcn.ipc.lock) but no live node
		// holds it -> stale admin-ipc.json left behind after forced termination. Clean up and
		// report offline without waiting for connect retries (B6).
		RemoveAdminEndpoint(homeDir)
		cleanupLocal(homeDir, info.Endpoint)
		return false, nil
	}
	err = Call(ctx, info.Endpoint, info.Token, "control.call", map[string]any{
		"method": controlMethod,
		"params": params,
	}, resultOut)
	if err != nil {
		if dialErr, ok := errors.AsType[*DialError](err); ok {
			if errors.Is(ctx.Err(), context.Canceled) {
				return true, ctx.Err()
			}
			if held, known := probeNodeOwnershipLock(homeDir); known {
				if !held {
					RemoveAdminEndpoint(homeDir)
					cleanupLocal(homeDir, info.Endpoint)
					return false, nil
				}
				// Live node still owns bcn.ipc.lock; do not mask a deadline timeout as offline.
				if ctx.Err() != nil {
					return true, ctx.Err()
				}
				if isDefiniteOfflineDialErr(dialErr.Err) {
					return false, nil
				}
				return true, err
			}
			if isDefiniteOfflineDialErr(dialErr.Err) {
				return false, nil
			}
			if ctx.Err() != nil {
				return true, ctx.Err()
			}
			return false, nil
		}
		return true, err
	}
	return true, nil
}
