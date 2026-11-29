package bcc

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

type activeCall struct {
	agentID string
	cancel  context.CancelFunc
}

// Dispatcher wires conversation & collaboration IPC methods onto an ipc.Server with
// graceful admission control and in-flight draining (mirroring 0.3 CommandDispatcher).
type Dispatcher struct {
	store     *conversation.Store
	transport conversation.ChannelTransport
	agentName func(agentID string) string
	onSend    func(agentID string, outcome *conversation.SendOutcome)

	mu            sync.Mutex
	accepting     bool
	stoppedAgents map[string]bool
	inFlight      int
	agentInFlight map[string]int
	drainedCh     chan struct{}
	agentDrained  map[string]chan struct{}
	nextCallID    uint64
	activeCalls   map[uint64]activeCall
}

// DispatcherOptions configures optional hooks on a bcc Dispatcher.
type DispatcherOptions struct {
	AgentName func(agentID string) string
	OnSend    func(agentID string, outcome *conversation.SendOutcome)
}

// NewDispatcher creates a Dispatcher (call StartAccepting before serving live requests).
func NewDispatcher(store *conversation.Store, transport conversation.ChannelTransport, opts DispatcherOptions) *Dispatcher {
	return &Dispatcher{
		store:         store,
		transport:     transport,
		agentName:     opts.AgentName,
		onSend:        opts.OnSend,
		accepting:     true,
		stoppedAgents: make(map[string]bool),
		agentInFlight: make(map[string]int),
		agentDrained:  make(map[string]chan struct{}),
		activeCalls:   make(map[uint64]activeCall),
	}
}

// StartAccepting enables handling of incoming IPC commands.
func (d *Dispatcher) StartAccepting() {
	d.mu.Lock()
	d.accepting = true
	d.mu.Unlock()
}

// StopAccepting rejects new IPC commands with SERVICE_NOT_READY.
func (d *Dispatcher) StopAccepting() {
	d.mu.Lock()
	d.accepting = false
	d.mu.Unlock()
}

// StartAcceptingAgent re-enables command admission for agentID after an agent restart.
func (d *Dispatcher) StartAcceptingAgent(agentID string) {
	d.mu.Lock()
	delete(d.stoppedAgents, agentID)
	d.mu.Unlock()
}

// StopAcceptingAgent rejects new commands for agentID while letting in-flight commands drain (F16).
func (d *Dispatcher) StopAcceptingAgent(agentID string) {
	d.mu.Lock()
	d.stoppedAgents[agentID] = true
	d.mu.Unlock()
}

// Drain stops accepting new commands and waits until all in-flight commands finish.
// On ctx timeout (0.3 parity F62, messages/node/dispatch.py:313-337), cancels remaining
// in-flight handler contexts and waits for them to unwind before returning ctx.Err().
func (d *Dispatcher) Drain(ctx context.Context) error {
	d.mu.Lock()
	d.accepting = false
	if d.inFlight == 0 {
		d.mu.Unlock()
		return nil
	}
	if d.drainedCh == nil {
		d.drainedCh = make(chan struct{})
	}
	ch := d.drainedCh
	d.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		d.mu.Lock()
		for _, ac := range d.activeCalls {
			ac.cancel()
		}
		if d.inFlight == 0 {
			d.mu.Unlock()
			return ctx.Err()
		}
		if d.drainedCh == nil {
			d.drainedCh = make(chan struct{})
		}
		waitCh := d.drainedCh
		d.mu.Unlock()
		<-waitCh
		return ctx.Err()
	}
}

// DrainAgent stops admitting new commands for agentID and waits until agentID's in-flight
// commands finish (cancelling & awaiting convergence on ctx expiry, 0.3 parity F16/F62).
func (d *Dispatcher) DrainAgent(ctx context.Context, agentID string) error {
	d.mu.Lock()
	d.stoppedAgents[agentID] = true
	if d.agentInFlight[agentID] == 0 {
		d.mu.Unlock()
		return nil
	}
	ch := d.agentDrained[agentID]
	if ch == nil {
		ch = make(chan struct{})
		d.agentDrained[agentID] = ch
	}
	d.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		d.mu.Lock()
		for _, ac := range d.activeCalls {
			if ac.agentID == agentID {
				ac.cancel()
			}
		}
		if d.agentInFlight[agentID] == 0 {
			d.mu.Unlock()
			return ctx.Err()
		}
		waitCh := d.agentDrained[agentID]
		if waitCh == nil {
			waitCh = make(chan struct{})
			d.agentDrained[agentID] = waitCh
		}
		d.mu.Unlock()
		<-waitCh
		return ctx.Err()
	}
}

// Register binds all message, inbox, and thread IPC handlers on srv without artificial RPC deadlines
// (matching 0.3 bcc timeout=None so large attachment uploads/retries are never cut off mid-flight).
func (d *Dispatcher) Register(srv *ipc.Server) {
	srv.RegisterNoTimeout(MethodInboxCheck, d.Wrap(d.handleInboxCheck))
	srv.RegisterNoTimeout(MethodMessageCheck, d.Wrap(d.handleMessageCheck))
	srv.RegisterNoTimeout(MethodMessageRead, d.Wrap(d.handleMessageRead))
	srv.RegisterNoTimeout(MethodMessageSend, d.Wrap(d.handleMessageSend))
	srv.RegisterNoTimeout(MethodMessageSearch, d.Wrap(d.handleMessageSearch))
	srv.RegisterNoTimeout(MethodThreadUnfollow, d.Wrap(d.handleThreadUnfollow))
}

// Wrap wraps an IPC handler with admission control, per-agent draining, and timeout cancellation.
func (d *Dispatcher) Wrap(fn ipc.Handler) ipc.Handler {
	return func(ctx context.Context, claims ipc.SessionClaims, params json.RawMessage) (any, error) {
		agentID := strings.TrimSpace(claims.AgentID)
		d.mu.Lock()
		if !d.accepting || d.stoppedAgents[agentID] {
			d.mu.Unlock()
			return nil, &ipc.RPCError{
				Code:    "SERVICE_NOT_READY",
				Message: "command service is not accepting requests",
			}
		}
		if agentID == "" {
			d.mu.Unlock()
			return nil, &ipc.RPCError{
				Code:    "SESSION_REQUIRED",
				Message: "authenticated agent session is required",
			}
		}
		callCtx, callCancel := context.WithCancel(ctx)
		d.nextCallID++
		callID := d.nextCallID
		d.inFlight++
		d.agentInFlight[agentID]++
		d.activeCalls[callID] = activeCall{agentID: agentID, cancel: callCancel}
		d.mu.Unlock()
		defer func() {
			callCancel()
			d.mu.Lock()
			delete(d.activeCalls, callID)
			d.inFlight--
			d.agentInFlight[agentID]--
			if d.agentInFlight[agentID] <= 0 {
				delete(d.agentInFlight, agentID)
				if ch := d.agentDrained[agentID]; ch != nil {
					close(ch)
					delete(d.agentDrained, agentID)
				}
			}
			if d.inFlight == 0 && d.drainedCh != nil {
				close(d.drainedCh)
				d.drainedCh = nil
			}
			d.mu.Unlock()
		}()
		ctx = callCtx

		res, err := fn(ctx, claims, params)
		if err != nil {
			return nil, toRPCError(err)
		}
		return res, nil
	}
}

func scopeForClaims(claims ipc.SessionClaims) string {
	if claims.Mode == config.ModeDangerousIndividual {
		return ""
	}
	return strings.TrimSpace(claims.ConversationID)
}

func (d *Dispatcher) handleInboxCheck(ctx context.Context, claims ipc.SessionClaims, _ json.RawMessage) (any, error) {
	targets, err := d.store.CheckInbox(ctx, claims.AgentID, scopeForClaims(claims))
	if err != nil {
		return nil, err
	}
	return InboxCheckResult{Targets: targets}, nil
}

func (d *Dispatcher) handleMessageCheck(ctx context.Context, claims ipc.SessionClaims, _ json.RawMessage) (any, error) {
	return d.store.CheckMessages(ctx, claims.AgentID, scopeForClaims(claims))
}

func (d *Dispatcher) handleMessageRead(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
	var p MessageReadParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
		}
	}
	if strings.TrimSpace(p.Target) == "" {
		return nil, &ipc.RPCError{Code: "TARGET_REQUIRED", Message: "target must be a non-empty string"}
	}
	if p.Limit < 0 {
		return nil, &ipc.RPCError{Code: "INVALID_LIMIT", Message: "limit must be a positive integer"}
	}
	return d.store.ReadHistory(ctx, claims.AgentID, scopeForClaims(claims), p.Target, p.AroundMessageID, p.Limit, conversation.ReviewApproved)
}

func (d *Dispatcher) handleMessageSend(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
	var p MessageSendParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
		}
	}
	if strings.TrimSpace(p.Target) == "" {
		return nil, &ipc.RPCError{Code: "TARGET_REQUIRED", Message: "target must be a non-empty string"}
	}
	agentName := ""
	if d.agentName != nil {
		agentName = d.agentName(claims.AgentID)
	}
	outcome, err := d.store.SendMessage(ctx, conversation.SendInput{
		AgentID:             claims.AgentID,
		AgentName:           agentName,
		ScopeConversationID: scopeForClaims(claims),
		WorkspaceDir:        claims.WorkspaceDir,
		RawTarget:           p.Target,
		Body:                p.Body,
		ReplyToID:           p.ReplyToID,
		AttachmentPaths:     p.AttachmentPaths,
		SendDraft:           p.SendDraft,
		CreatedAtMs:         p.CreatedAtMs,
	}, d.transport)
	if err != nil {
		return nil, err
	}
	if d.onSend != nil {
		d.onSend(claims.AgentID, outcome)
	}
	return MessageSendResult{
		Text:    FormatSendOutcome(outcome),
		Outcome: *outcome,
	}, nil
}

func (d *Dispatcher) handleMessageSearch(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
	var p MessageSearchParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
		}
	}
	return d.store.SearchMessages(ctx, conversation.SearchRequest{
		AgentID:             claims.AgentID,
		ScopeConversationID: scopeForClaims(claims),
		Query:               p.Query,
		RawTarget:           p.Target,
		Sender:              p.Sender,
		SenderSet:           p.SenderSet,
		AfterMs:             p.AfterMs,
		BeforeMs:            p.BeforeMs,
		Sort:                p.Sort,
		Limit:               p.Limit,
		LimitSet:            p.LimitSet,
		Offset:              p.Offset,
		ReviewStatus:        conversation.ReviewApproved,
	})
}

func (d *Dispatcher) handleThreadUnfollow(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
	var p ThreadUnfollowParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
		}
	}
	if strings.TrimSpace(p.Target) == "" {
		return nil, &ipc.RPCError{Code: "TARGET_REQUIRED", Message: "target must be a non-empty string"}
	}
	return d.store.UnfollowThread(ctx, claims.AgentID, scopeForClaims(claims), p.Target)
}

func toRPCError(err error) error {
	var rpcErr *ipc.RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr
	}
	var cmdErr *conversation.CommandError
	if errors.As(err, &cmdErr) {
		return &ipc.RPCError{
			Code:       cmdErr.Code,
			Message:    cmdErr.Message,
			DraftSaved: cmdErr.DraftSaved,
			NextAction: cmdErr.NextAction,
		}
	}
	return &ipc.RPCError{
		Code:    "COMMAND_FAILED",
		Message: err.Error(),
	}
}
