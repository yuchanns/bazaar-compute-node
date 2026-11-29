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

// Dispatcher wires conversation & collaboration IPC methods onto an ipc.Server with
// graceful admission control and in-flight draining (mirroring 0.3 CommandDispatcher).
type Dispatcher struct {
	store     *conversation.Store
	transport conversation.ChannelTransport
	agentName func(agentID string) string
	onSend    func(agentID string, outcome *conversation.SendOutcome)

	mu        sync.Mutex
	accepting bool
	inFlight  int
	drainedCh chan struct{}
}

// DispatcherOptions configures optional hooks on a bcc Dispatcher.
type DispatcherOptions struct {
	AgentName func(agentID string) string
	OnSend    func(agentID string, outcome *conversation.SendOutcome)
}

// NewDispatcher creates a Dispatcher (call StartAccepting before serving live requests).
func NewDispatcher(store *conversation.Store, transport conversation.ChannelTransport, opts DispatcherOptions) *Dispatcher {
	return &Dispatcher{
		store:     store,
		transport: transport,
		agentName: opts.AgentName,
		onSend:    opts.OnSend,
		accepting: true,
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

// Drain stops accepting new commands and waits until all in-flight commands finish or ctx expires.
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
		return ctx.Err()
	}
}

// Register binds all message, inbox, and thread IPC handlers on srv without artificial RPC deadlines
// (matching 0.3 bcc timeout=None so large attachment uploads/retries are never cut off mid-flight).
func (d *Dispatcher) Register(srv *ipc.Server) {
	srv.RegisterNoTimeout(MethodInboxCheck, d.wrap(d.handleInboxCheck))
	srv.RegisterNoTimeout(MethodMessageCheck, d.wrap(d.handleMessageCheck))
	srv.RegisterNoTimeout(MethodMessageRead, d.wrap(d.handleMessageRead))
	srv.RegisterNoTimeout(MethodMessageSend, d.wrap(d.handleMessageSend))
	srv.RegisterNoTimeout(MethodMessageSearch, d.wrap(d.handleMessageSearch))
	srv.RegisterNoTimeout(MethodThreadUnfollow, d.wrap(d.handleThreadUnfollow))
}

func (d *Dispatcher) wrap(fn ipc.Handler) ipc.Handler {
	return func(ctx context.Context, claims ipc.SessionClaims, params json.RawMessage) (any, error) {
		d.mu.Lock()
		if !d.accepting {
			d.mu.Unlock()
			return nil, &ipc.RPCError{
				Code:    "SERVICE_NOT_READY",
				Message: "command service is not accepting requests",
			}
		}
		if strings.TrimSpace(claims.AgentID) == "" {
			d.mu.Unlock()
			return nil, &ipc.RPCError{
				Code:    "SESSION_REQUIRED",
				Message: "authenticated agent session is required",
			}
		}
		d.inFlight++
		d.mu.Unlock()
		defer func() {
			d.mu.Lock()
			d.inFlight--
			if d.inFlight == 0 && d.drainedCh != nil {
				close(d.drainedCh)
				d.drainedCh = nil
			}
			d.mu.Unlock()
		}()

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
