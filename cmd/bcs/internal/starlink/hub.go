package starlink

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/yuchanns/spacenet"
	sphttp "github.com/yuchanns/spacenet/contrib/http"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

const (
	edgeServiceName = "bcs_edge"
	edgeExtKey      = "bcs.starlink.hub"
)

type syncCursor struct {
	gen uint64
	rev uint64
}

// Hub manages the embedded SpaceNet actor runtime (with contrib/http and isolated per-computer
// node_bridge Lua actors), live Starlink v2 WebSocket sessions, and the SSE invalidation bus.
type Hub struct {
	store  *store.Store
	bus    *Bus
	logger *slog.Logger

	node   *spacenet.Node
	waitCh chan error

	nextServerGen atomic.Uint64
	nextReqSeq    atomic.Uint64

	mu       sync.RWMutex
	closed   bool
	sessions map[string]*wsSession // computerID -> active session
	bridges  map[string]string     // computerID -> SpaceNet actor address ":xxxxxxxx"
	stateMu  map[string]*sync.Mutex
	syncRev  map[string]syncCursor
}

// NewHub builds a Hub backed by an embedded SpaceNet v0.1.0-alpha.4 node with contrib/http.
func NewHub(st *store.Store, logger *slog.Logger) (*Hub, error) {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	h := &Hub{
		store:    st,
		bus:      NewBus(),
		logger:   logger,
		sessions: make(map[string]*wsSession),
		bridges:  make(map[string]string),
		stateMu:  make(map[string]*sync.Mutex),
		syncRev:  make(map[string]syncCursor),
	}

	edgeContrib := contrib.New("bcs_edge",
		contrib.WithInit(func(n *runtime.Node) (io.Closer, error) {
			n.SetExt(edgeExtKey, h)
			return nil, nil
		}),
		contrib.WithService(edgeServiceName, func() runtime.ServiceHandler {
			return &edgeService{hub: h}
		}),
	)

	node, err := spacenet.New(
		spacenet.WithContrib(sphttp.New(), edgeContrib),
		spacenet.WithFS(luaFS),
		spacenet.WithStart("bcs_main"),
		spacenet.WithDisableOSFS(),
		spacenet.WithOutput(io.Discard),
		spacenet.WithLogOutput(io.Discard),
	)
	if err != nil {
		return nil, fmt.Errorf("create spacenet node: %w", err)
	}
	h.node = node
	return h, nil
}

// Start boots SpaceNet, launches the .bcs_edge native service, and waits until .bcs_supervisor is ready.
func (h *Hub) Start(ctx context.Context) error {
	if err := h.store.MarkAllComputersOffline(ctx); err != nil {
		return fmt.Errorf("reset offline state: %w", err)
	}
	if err := h.node.Start(); err != nil {
		return fmt.Errorf("start spacenet: %w", err)
	}
	h.waitCh = make(chan error, 1)
	go func() {
		h.waitCh <- h.node.Wait(context.Background())
	}()

	if _, err := h.node.Launch(edgeServiceName, ""); err != nil {
		h.node.Abort()
		_ = h.node.Close()
		return fmt.Errorf("launch %s: %w", edgeServiceName, err)
	}

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		if h.node.Runtime().Handles().FindName("bcs_supervisor") != 0 &&
			h.node.Runtime().Handles().FindName("bcs_edge") != 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			_ = h.Close(context.Background())
			return ctx.Err()
		case <-deadline.C:
			_ = h.Close(context.Background())
			return errors.New("timed out waiting for .bcs_supervisor")
		case <-ticker.C:
		}
	}
}

// Close sends GOAWAY to all connected computers and shuts down the SpaceNet runtime cleanly.
func (h *Hub) Close(ctx context.Context) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	sessions := make([]*wsSession, 0, len(h.sessions))
	for _, s := range h.sessions {
		sessions = append(sessions, s)
	}
	clear(h.sessions)
	h.mu.Unlock()

	h.bus.Close()
	for _, s := range sessions {
		s.gracefulGoAway("server shutdown")
	}

	if h.node != nil {
		h.node.Abort()
		_ = h.node.Close()
	}
	if h.waitCh != nil {
		select {
		case <-h.waitCh:
		case <-ctx.Done():
		case <-time.After(3 * time.Second):
		}
	}
	return nil
}

// Node exposes the underlying SpaceNet node (used for diagnostics and future BCS plugins).
func (h *Hub) Node() *spacenet.Node { return h.node }

// Bus returns the live SSE invalidation bus.
func (h *Hub) Bus() *Bus { return h.bus }

// allocReqID allocates an odd positive uint64 request ID for Go-initiated RPCs and streams,
// cleanly partitioned from node_bridge's internal even request IDs (2, 4, 6...).
func (h *Hub) allocReqID() uint64 {
	return h.nextReqSeq.Add(1)*2 - 1
}

func (h *Hub) ensureBridge(ctx context.Context, computerID string) (string, error) {
	h.mu.RLock()
	if h.closed {
		h.mu.RUnlock()
		return "", errors.New("starlink hub is closed")
	}
	if addr, ok := h.bridges[computerID]; ok && addr != "" {
		h.mu.RUnlock()
		return addr, nil
	}
	h.mu.RUnlock()

	res, err := h.node.Call(ctx, ".bcs_supervisor", "ensure", computerID)
	if err != nil {
		return "", fmt.Errorf("ensure bridge for %s: %w", computerID, err)
	}
	if len(res) < 1 {
		return "", errors.New("empty bridge address from supervisor")
	}
	addr, _ := res[0].(string)
	if addr == "" {
		return "", errors.New("invalid bridge address from supervisor")
	}

	h.mu.Lock()
	if !h.closed {
		h.bridges[computerID] = addr
	}
	h.mu.Unlock()
	return addr, nil
}

// CallRPC invokes a BCN .ipc RPC through the computer's isolated node_bridge SpaceNet actor.
func (h *Hub) CallRPC(
	ctx context.Context,
	computerID, service, method string,
	args any,
	kwargs map[string]any,
	timeout time.Duration,
) ([]byte, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	if args == nil {
		args = []any{}
	}
	argsJSON, err := json.Marshal(args)
	if err != nil {
		return nil, fmt.Errorf("encode rpc args: %w", err)
	}
	var kwargsJSON []byte
	if len(kwargs) > 0 {
		kwargsJSON, err = json.Marshal(kwargs)
		if err != nil {
			return nil, fmt.Errorf("encode rpc kwargs: %w", err)
		}
	}
	if len(argsJSON)+len(kwargsJSON) > MaxAssembledBytes {
		return nil, ErrPayloadTooBig
	}

	bridgeAddr, err := h.ensureBridge(ctx, computerID)
	if err != nil {
		return nil, err
	}

	reqID := h.allocReqID()
	callCtx, cancel := context.WithTimeout(ctx, timeout+2*time.Second)
	defer cancel()

	// If the caller cancels ctx before node_bridge finishes, immediately signal cancellation
	// so the actor wakes up and transmits RPC_CANCEL to the remote BCN node.
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = h.node.Send(bridgeAddr, "cancel", int64(reqID))
		case <-done:
		}
	}()

	res, err := h.node.Call(
		callCtx,
		bridgeAddr,
		"rpc",
		int64(reqID),
		service,
		method,
		string(argsJSON),
		string(kwargsJSON),
		int64(timeout.Milliseconds()),
	)
	close(done)
	if err != nil {
		return nil, err
	}
	if len(res) < 4 {
		return nil, errors.New("malformed rpc reply from node_bridge")
	}
	ok, _ := res[0].(bool)
	payload, _ := res[1].(string)
	errType, _ := res[2].(string)
	errMsg, _ := res[3].(string)
	if !ok {
		if errType == "Offline" {
			return nil, ErrOffline
		}
		return nil, &RemoteError{Type: errType, Message: errMsg}
	}
	return []byte(payload), nil
}

// TriggerSync asks the computer's node_bridge actor to refresh its local agent snapshot.
func (h *Hub) TriggerSync(computerID string) {
	h.mu.RLock()
	addr := h.bridges[computerID]
	h.mu.RUnlock()
	if addr != "" {
		_ = h.node.Send(addr, "trigger_sync")
	}
}

func (h *Hub) computerStateLock(computerID string) *sync.Mutex {
	h.mu.Lock()
	m := h.stateMu[computerID]
	if m == nil {
		m = &sync.Mutex{}
		h.stateMu[computerID] = m
	}
	h.mu.Unlock()
	return m
}

// detachSession atomically removes sess if it is still the active session for its computer
// and runs the generation-fenced offline DB/bridge/SSE transition exactly once under the
// per-computer state lock so a stale disconnect can never overwrite a newer online reconnect.
func (h *Hub) detachSession(sess *wsSession) {
	if sess == nil {
		return
	}
	compLock := h.computerStateLock(sess.computerID)
	compLock.Lock()
	h.mu.Lock()
	stillCurrent := h.sessions[sess.computerID] == sess
	if stillCurrent {
		delete(h.sessions, sess.computerID)
	}
	closed := h.closed
	h.mu.Unlock()
	if !stillCurrent {
		compLock.Unlock()
		return
	}
	_ = h.store.SetComputerConnectionState(context.Background(), sess.computerID, "offline", "")
	compLock.Unlock()

	if !closed && h.node != nil && sess.bridgeAddr != "" {
		_ = h.node.Send(sess.bridgeAddr, "disconnect", int64(sess.serverGen))
	}
	h.bus.Publish(Event{
		Topic:      "computer.status",
		ComputerID: sess.computerID,
		Data:       map[string]any{"status": "offline"},
	})
	h.bus.Publish(Event{
		Topic:      "agents.updated",
		ComputerID: sess.computerID,
	})
}

// KickComputer terminates any active WebSocket session for computerID with an explicit RFC 6455 close code
// (e.g. 4001 on token rotation or deletion so plugin-bridge-starlink stops retrying) and immediately
// runs the generation-fenced offline transition.
func (h *Hub) KickComputer(computerID string, code websocket.StatusCode, reason string) {
	h.mu.RLock()
	sess := h.sessions[computerID]
	h.mu.RUnlock()
	if sess != nil {
		h.detachSession(sess)
		sess.closeWithCode(code, reason)
	}
}

// RemoveComputer kicks any live connection and shuts down the computer's isolated node_bridge actor.
func (h *Hub) RemoveComputer(computerID string) {
	h.KickComputer(computerID, 4001, "computer deleted")
	h.mu.Lock()
	delete(h.bridges, computerID)
	delete(h.stateMu, computerID)
	delete(h.syncRev, computerID)
	closed := h.closed
	h.mu.Unlock()
	if !closed && h.node != nil {
		_ = h.node.Send(".bcs_supervisor", "remove", computerID)
	}
}

func (h *Hub) IsOnline(computerID string) bool {
	h.mu.RLock()
	_, ok := h.sessions[computerID]
	h.mu.RUnlock()
	return ok
}

func (h *Hub) OnlineCount() int {
	h.mu.RLock()
	n := len(h.sessions)
	h.mu.RUnlock()
	return n
}

func (h *Hub) getSession(computerID string) *wsSession {
	h.mu.RLock()
	s := h.sessions[computerID]
	h.mu.RUnlock()
	return s
}

func (h *Hub) sendRPCFromBridge(computerID string, serverGen, reqID uint64, service, method string, argsJSON, kwargsJSON []byte, timeoutMs uint32) error {
	h.mu.RLock()
	sess := h.sessions[computerID]
	h.mu.RUnlock()
	if sess == nil || sess.serverGen != serverGen {
		return ErrOffline
	}
	return sess.sendRPCRequest(reqID, service, method, argsJSON, kwargsJSON, timeoutMs)
}

func (h *Hub) sendCancelFromBridge(computerID string, serverGen, reqID uint64) {
	h.mu.RLock()
	sess := h.sessions[computerID]
	h.mu.RUnlock()
	if sess == nil || sess.serverGen != serverGen {
		return
	}
	_ = sess.enqueueFrame(&Frame{
		Version: ProtocolVersion,
		Kind:    KindRPCCancel,
		ID:      reqID,
		Gen:     sess.wireGen,
	})
}

func (h *Hub) persistAgentSync(computerID string, serverGen, syncRev uint64, cfgRaw, actRaw string) {
	var cfgItems []map[string]any
	if err := UnwrapRPCResult([]byte(cfgRaw), &cfgItems); err != nil {
		h.logger.Warn("starlink: decode agent-configuration.list failed", "computer_id", computerID, "err", err)
		return
	}

	actMap := make(map[string]map[string]any)
	if strings.TrimSpace(actRaw) != "" {
		_ = UnwrapRPCResult([]byte(actRaw), &actMap)
	}

	agents := make([]store.Agent, 0, len(cfgItems))
	for _, item := range cfgItems {
		aid, _ := item["id"].(string)
		if aid == "" {
			continue
		}
		name, _ := item["name"].(string)
		if name == "" {
			name = aid
		}
		workspace, _ := item["workspace"].(string)
		channels := extractProviderKinds(item["channel"])
		harnesses := extractProviderKinds(item["harness"])
		state := "idle"
		meta := make(map[string]any)

		if act, ok := actMap[aid]; ok {
			state = normalizeAgentState(act)
			meta["activity"] = act
		}
		metaBytes, _ := json.Marshal(meta)
		agents = append(agents, store.Agent{
			ComputerID: computerID,
			AgentID:    aid,
			Name:       name,
			State:      state,
			Workspace:  workspace,
			Channels:   channels,
			Harnesses:  harnesses,
			MetaJSON:   string(metaBytes),
		})
	}

	// Serialize and revision-fence persistence per computer so late snapshots never overwrite newer ones.
	compLock := h.computerStateLock(computerID)
	compLock.Lock()
	h.mu.RLock()
	sess := h.sessions[computerID]
	last := h.syncRev[computerID]
	h.mu.RUnlock()
	if sess == nil || sess.serverGen != serverGen {
		compLock.Unlock()
		return
	}
	if serverGen < last.gen || (serverGen == last.gen && syncRev <= last.rev) {
		compLock.Unlock()
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err := h.store.SyncComputerAgents(ctx, computerID, agents)
	cancel()
	if err != nil {
		compLock.Unlock()
		h.logger.Warn("starlink: persist agents failed", "computer_id", computerID, "err", err)
		return
	}
	h.mu.Lock()
	h.syncRev[computerID] = syncCursor{gen: serverGen, rev: syncRev}
	h.mu.Unlock()
	compLock.Unlock()

	h.bus.Publish(Event{
		Topic:      "agents.updated",
		ComputerID: computerID,
		Data:       map[string]any{"count": len(agents)},
	})
}

func extractProviderKinds(v any) []string {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(list))
	seen := make(map[string]struct{}, len(list))
	for _, elem := range list {
		m, ok := elem.(map[string]any)
		if !ok {
			continue
		}
		kind, _ := m["kind"].(string)
		if kind == "" {
			continue
		}
		if _, dup := seen[kind]; dup {
			continue
		}
		seen[kind] = struct{}{}
		out = append(out, kind)
	}
	return out
}

func normalizeAgentState(act map[string]any) string {
	// Real BCN snapshots (lua/lualib/agent/activity.lua) keep state="running" during active
	// turns and signal work via working=true and non-empty turns. Check active work first.
	if w, ok := act["working"].(bool); ok && w {
		return "working"
	}
	if turns, ok := act["turns"].([]any); ok && len(turns) > 0 {
		return "working"
	}
	if s, ok := act["state"].(string); ok && s != "" {
		switch strings.ToLower(s) {
		case "working", "busy", "running_turn":
			return "working"
		case "failed", "error":
			return "failed"
		case "stopped", "stopping", "offline":
			return "stopped"
		case "idle", "ready", "running":
			return "idle"
		default:
			return strings.ToLower(s)
		}
	}
	return "idle"
}

// edgeService is the Go native SpaceNet service registered as .bcs_edge, allowing
// node_bridge Lua actors to transmit Starlink v2 frames and persist agent snapshots.
type edgeService struct {
	hub    *Hub
	node   *runtime.Node
	handle uint32
}

func (e *edgeService) Init(actor *runtime.Actor, _ string) error {
	e.node = actor.Node()
	e.handle = actor.Handle()
	e.node.Command(actor, "REG", ".bcs_edge")
	return nil
}

func (e *edgeService) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) == 0 {
		e.reply(msg.Source, msg.Session, false, "malformed bcs_edge request")
		return nil
	}
	cmd, _ := args[0].(string)
	switch cmd {
	case "send_rpc":
		if len(args) < 9 {
			e.reply(msg.Source, msg.Session, false, "send_rpc requires 8 arguments")
			return nil
		}
		cid, _ := args[1].(string)
		gen := toUint64(args[2])
		reqID := toUint64(args[3])
		svc, _ := args[4].(string)
		method, _ := args[5].(string)
		argsJSON, _ := args[6].(string)
		kwargsJSON, _ := args[7].(string)
		timeoutMs := uint32(toUint64(args[8]))

		err := e.hub.sendRPCFromBridge(cid, gen, reqID, svc, method, []byte(argsJSON), []byte(kwargsJSON), timeoutMs)
		if err != nil {
			e.reply(msg.Source, msg.Session, false, err.Error())
		} else {
			e.reply(msg.Source, msg.Session, true, "")
		}
	case "send_cancel":
		if len(args) >= 4 {
			cid, _ := args[1].(string)
			gen := toUint64(args[2])
			reqID := toUint64(args[3])
			e.hub.sendCancelFromBridge(cid, gen, reqID)
		}
	case "sync_agents":
		if len(args) >= 6 {
			cid, _ := args[1].(string)
			gen := toUint64(args[2])
			rev := toUint64(args[3])
			cfgRaw, _ := args[4].(string)
			actRaw, _ := args[5].(string)
			go e.hub.persistAgentSync(cid, gen, rev, cfgRaw, actRaw)
		}
	default:
		e.reply(msg.Source, msg.Session, false, "unknown bcs_edge cmd: "+cmd)
	}
	return nil
}

func (e *edgeService) reply(dest uint32, session int32, vals ...any) {
	if session == 0 {
		return
	}
	data, err := runtime.PackGoValues(vals...)
	if err != nil {
		return
	}
	e.node.Send(nil, e.handle, dest, runtime.PTypeResponse|runtime.PTypeTagDontCopy, session, data)
}

func (e *edgeService) Signal(*runtime.Actor, int) {}
func (e *edgeService) Close(*runtime.Actor)       {}

func toUint64(v any) uint64 {
	switch x := v.(type) {
	case int64:
		if x < 0 {
			return 0
		}
		return uint64(x)
	case float64:
		if x < 0 {
			return 0
		}
		return uint64(x)
	case uint64:
		return x
	case int:
		if x < 0 {
			return 0
		}
		return uint64(x)
	default:
		return 0
	}
}
