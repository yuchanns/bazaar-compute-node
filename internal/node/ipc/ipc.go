package ipc

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// Request is a single line-delimited JSON-RPC request over local IPC.
type Request struct {
	Token  string          `json:"token,omitempty"`
	Method string          `json:"method"`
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
	ConversationID string
	WorkspaceDir   string
	Mode           string
	IsAdmin        bool
	RouteMeta      map[string]any
}

// Handler executes an authenticated IPC method.
type Handler func(ctx context.Context, claims SessionClaims, params json.RawMessage) (any, error)

const (
	// DefaultCallTimeout bounds standard local IPC requests.
	DefaultCallTimeout = 30 * time.Second
	// UpgradeCallTimeout bounds long-running release download and binary swap operations (`bcc upgrade`).
	UpgradeCallTimeout = 5 * time.Minute
)

// Server serves local JSON-RPC over a Unix domain socket (Unix) or loopback endpoint (Windows).
type Server struct {
	endpoint string
	listener net.Listener

	mu             sync.RWMutex
	handlers       map[string]Handler
	methodTimeouts map[string]time.Duration
	tokens         map[string]SessionClaims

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

// RegisterWithTimeout binds a JSON-RPC method name to handler with an explicit per-request deadline.
func (s *Server) RegisterWithTimeout(method string, timeout time.Duration, handler Handler) {
	if timeout <= 0 {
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

// Close closes the IPC listener, removes socket files, and waits for active handlers.
func (s *Server) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	err := s.listener.Close()
	cleanupLocal(s.endpoint)
	s.wg.Wait()
	return err
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(DefaultCallTimeout))

	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
		_ = conn.Close()
	})
	defer stopCancel()

	if ctx.Err() != nil {
		return
	}

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	if !scanner.Scan() {
		return
	}

	var req Request
	if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
		writeResp(conn, Response{Error: &RPCError{Code: "INVALID_REQUEST", Message: err.Error()}})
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

	if timeout <= 0 {
		timeout = DefaultCallTimeout
	}
	_ = conn.SetDeadline(time.Now().Add(timeout))
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if len(claims.RouteMeta) > 0 {
		reqCtx = storage.WithRouteMeta(reqCtx, claims.RouteMeta)
	}

	res, err := handler(reqCtx, claims, req.Params)
	if err != nil {
		if rpcErr, ok := errors.AsType[*RPCError](err); ok {
			writeResp(conn, Response{Error: rpcErr})
			return
		}
		writeResp(conn, Response{Error: &RPCError{Code: "INTERNAL_ERROR", Message: err.Error()}})
		return
	}

	raw, err := json.Marshal(res)
	if err != nil {
		writeResp(conn, Response{Error: &RPCError{Code: "ENCODE_ERROR", Message: err.Error()}})
		return
	}
	writeResp(conn, Response{Result: raw})
}

func writeResp(conn net.Conn, resp Response) {
	b, _ := json.Marshal(resp)
	b = append(b, '\n')
	_, _ = conn.Write(b)
}

// DialError indicates that the local IPC socket or loopback endpoint could not be reached
// before any request was transmitted to the node.
type DialError struct {
	Endpoint string
	Err      error
}

func (e *DialError) Error() string { return fmt.Sprintf("ipc: connect %s: %v", e.Endpoint, e.Err) }
func (e *DialError) Unwrap() error { return e.Err }

// Call invokes a local IPC method directly (used by built-in bcc and CLI admin commands).
func Call(ctx context.Context, endpoint, token, method string, params any, resultOut any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	conn, err := dialLocal(ctx, endpoint)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return &DialError{Endpoint: endpoint, Err: err}
	}
	defer conn.Close()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(DefaultCallTimeout))
	}

	stopCancel := context.AfterFunc(ctx, func() {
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

	line, err := json.Marshal(Request{Token: token, Method: method, Params: rawParams})
	if err != nil {
		return err
	}
	line = append(line, '\n')
	if _, err := conn.Write(line); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	if !scanner.Scan() {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if err := scanner.Err(); err != nil {
			return err
		}
		return errors.New("ipc: empty response from node")
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	var resp Response
	if err := json.Unmarshal(scanner.Bytes(), &resp); err != nil {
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
	callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err = Call(callCtx, info.Endpoint, info.Token, "control.call", map[string]any{
		"method": controlMethod,
		"params": params,
	}, resultOut)
	if err != nil {
		if _, ok := errors.AsType[*DialError](err); ok && ctx.Err() == nil {
			// Socket/pipe unreachable (stale descriptor from crashed process) -> treat as offline.
			return false, nil
		}
		return true, err
	}
	return true, nil
}
