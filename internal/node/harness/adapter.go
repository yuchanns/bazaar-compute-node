package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// OpenSessionInput supplies session context, workspace, instructions, and injected bcc environment.
type OpenSessionInput struct {
	SessionID         string            `json:"sessionId,omitempty"`
	ResumeSessionID   string            `json:"resumeSessionId,omitempty"`
	Workspace         string            `json:"workspace"`
	Instructions      string            `json:"instructions,omitempty"`
	SandboxPolicy     string            `json:"sandboxPolicy"`
	Env               map[string]string `json:"env,omitempty"`
	StartupTimeoutMs  int64             `json:"startupTimeoutMs,omitempty"`
	ShutdownTimeoutMs int64             `json:"shutdownTimeoutMs,omitempty"`

	// RedactSecrets holds host-only secrets (such as the per-session BCN_SESSION_TOKEN) that
	// must be scrubbed from emitted events and errors without being serialized to Lua as a field.
	RedactSecrets []string `json:"-"`
}

// ErrReconcileUnsupported is returned by ReconcileSession when the harness plugin does not
// declare the "reconcile" capability.
var ErrReconcileUnsupported = errors.New("harness: reconcile capability not supported")

// SessionFailureError carries a structured harness failure (reason, message, reconcile flag)
// returned by openSession, startTurn, or reconcileSession (0.3 HarnessFailure parity).
type SessionFailureError struct {
	SessionID string
	Reason    string
	Message   string
	Reconcile bool
}

func (e *SessionFailureError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Reason != "" {
		return e.Reason
	}
	return "harness operation failed"
}

// OpenSessionResult identifies the active runtime session created by the harness plugin,
// or carries a structured failure outcome (status="failed") when openSession fails gracefully.
type OpenSessionResult struct {
	Status            string `json:"status,omitempty"` // confirmed | failed
	SessionID         string `json:"sessionId"`
	ProviderSessionID string `json:"providerSessionId,omitempty"`
	ProviderThreadID  string `json:"providerThreadId,omitempty"`
	Model             string `json:"model,omitempty"`
	FailureReason     string `json:"failureReason,omitempty"`
	Error             string `json:"error,omitempty"`
	Reconcile         bool   `json:"reconcile,omitempty"`
}

// ResolvedProviderThreadID returns whichever provider thread/session ID was reported.
func (r OpenSessionResult) ResolvedProviderThreadID() string {
	if s := strings.TrimSpace(r.ProviderThreadID); s != "" {
		return s
	}
	return strings.TrimSpace(r.ProviderSessionID)
}

// ReconcileSessionInput supplies optional active turn correlation when reconciling a session.
type ReconcileSessionInput struct {
	TurnID string `json:"turnId,omitempty"`
}

// ReconcileSessionResult reports whether a harness session was confirmed (optionally re-attaching
// an in-progress turn) or failed reconciliation (0.3 Harness.reconcile_session parity).
type ReconcileSessionResult struct {
	Status            string `json:"status"` // confirmed | failed
	SessionID         string `json:"sessionId,omitempty"`
	ProviderSessionID string `json:"providerSessionId,omitempty"`
	ProviderThreadID  string `json:"providerThreadId,omitempty"`
	RecoveredTurn     bool   `json:"recoveredTurn,omitempty"`
	FailureReason     string `json:"failureReason,omitempty"`
	Error             string `json:"error,omitempty"`
	Reconcile         bool   `json:"reconcile,omitempty"`
}

// ResolvedProviderThreadID returns whichever provider thread/session ID was reported.
func (r ReconcileSessionResult) ResolvedProviderThreadID() string {
	if s := strings.TrimSpace(r.ProviderThreadID); s != "" {
		return s
	}
	return strings.TrimSpace(r.ProviderSessionID)
}

// TurnAttachment provides structured attachment path + media type metadata for a turn.
type TurnAttachment struct {
	Path      string `json:"path"`
	MediaType string `json:"mediaType,omitempty"`
	Filename  string `json:"filename,omitempty"`
}

// TurnInput initiates a turn inside an open harness session.
type TurnInput struct {
	TurnID            string           `json:"turnId"`
	InputText         string           `json:"inputText"`
	Attachments       []string         `json:"attachments,omitempty"`
	AttachmentDetails []TurnAttachment `json:"attachmentDetails,omitempty"`
}

// Event is the unified harness output IR emitted during a session/turn.
type Event struct {
	Type              string         `json:"type"` // session_started | model_updated | content_delta | thought_delta | tool_started | tool_completed | tool_failed | usage_updated | approval_requested | turn_started | turn_completed | turn_failed | turn_cancelled | session_expired
	SessionID         string         `json:"sessionId,omitempty"`
	TurnID            string         `json:"turnId,omitempty"`
	ProviderSessionID string         `json:"providerSessionId,omitempty"`
	ProviderThreadID  string         `json:"providerThreadId,omitempty"`
	Model             string         `json:"model,omitempty"`
	Text              string         `json:"text,omitempty"`
	ToolName          string         `json:"toolName,omitempty"`
	ToolCallID        string         `json:"toolCallId,omitempty"`
	RequestID         string         `json:"requestId,omitempty"`
	Title             string         `json:"title,omitempty"`
	Description       string         `json:"description,omitempty"`
	Action            string         `json:"action,omitempty"`
	AllowedScopes     []string       `json:"allowedScopes,omitempty"`
	Details           map[string]any `json:"details,omitempty"`
	Error             string         `json:"error,omitempty"`
	Code              string         `json:"code,omitempty"`
	FailureReason     string         `json:"failureReason,omitempty"` // timeout | connection_lost | interrupted | unavailable | state_mismatch | protocol | execution | internal
	Reconcile         bool           `json:"reconcile,omitempty"`
	Usage             map[string]any `json:"usage,omitempty"`
	Metadata          map[string]any `json:"metadata,omitempty"`
}

// ResolvedProviderThreadID extracts a provider thread/session ID from top-level fields or metadata
// (accommodating both Antigravity's `providerSessionId` and Codex/Claude's `providerThreadId`).
func (e Event) ResolvedProviderThreadID() string {
	for _, cand := range []string{e.ProviderThreadID, e.ProviderSessionID} {
		if s := strings.TrimSpace(cand); s != "" {
			return s
		}
	}
	for _, k := range []string{"providerThreadId", "providerSessionId", "provider_thread_id", "provider_session_id"} {
		if s, ok := e.Metadata[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

// PreserveProviderThread reports whether a session_expired event is due to an
// unexpected process exit or transport drop (so the next turn should reopen the
// subprocess and resume the saved provider thread) rather than an instruction or
// skill refresh (which must clear the provider thread and start fresh).
func (e Event) PreserveProviderThread() bool {
	if v, ok := e.Metadata["preserveThread"].(bool); ok {
		return v
	}
	if reason, ok := e.Metadata["reason"].(string); ok {
		switch strings.ToLower(strings.TrimSpace(reason)) {
		case "process_exited", "connection_lost", "transport":
			return true
		}
	}
	return false
}

// InspectModel describes one selectable model exposed by a harness plugin.
// Supports decoding both bare strings ("model-id") and structured objects.
type InspectModel struct {
	ID            string   `json:"id"`
	Name          string   `json:"name,omitempty"`
	Efforts       []string `json:"efforts,omitempty"`
	DefaultEffort string   `json:"defaultEffort,omitempty"`
	Default       bool     `json:"default,omitempty"`
}

func (m *InspectModel) UnmarshalJSON(data []byte) error {
	var bare string
	if err := json.Unmarshal(data, &bare); err == nil {
		m.ID = strings.TrimSpace(bare)
		return nil
	}
	type alias InspectModel
	var obj alias
	if err := json.Unmarshal(data, &obj); err != nil {
		return err
	}
	*m = InspectModel(obj)
	return nil
}

// InspectSkill describes a discovered harness skill.
type InspectSkill struct {
	Name        string `json:"name"`
	Scope       string `json:"scope,omitempty"`
	Description string `json:"description,omitempty"`
}

// InspectMCPTool describes a tool exposed by a configured MCP server.
type InspectMCPTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// InspectMCPServer describes an MCP server discovered during harness inspection.
type InspectMCPServer struct {
	Name       string           `json:"name"`
	Connection string           `json:"connection,omitempty"`
	Auth       string           `json:"auth,omitempty"`
	Status     string           `json:"status,omitempty"`
	Error      string           `json:"error,omitempty"`
	Tools      []InspectMCPTool `json:"tools,omitempty"`
}

// InspectResult summarizes runtime availability, version, models, skills, and MCP servers without opening a session.
type InspectResult struct {
	Available  bool               `json:"available"`
	Version    string             `json:"version,omitempty"`
	Models     []InspectModel     `json:"models,omitempty"`
	Skills     []InspectSkill     `json:"skills,omitempty"`
	MCPServers []InspectMCPServer `json:"mcpServers,omitempty"`
	Error      string             `json:"error,omitempty"`
}

// QuotaWindow represents one rate-limit or usage quota window reported by a harness account.
type QuotaWindow struct {
	Key              string  `json:"key,omitempty"`
	Label            string  `json:"label,omitempty"`
	Group            string  `json:"group,omitempty"`
	Name             string  `json:"name,omitempty"`
	DurationSeconds  *int    `json:"durationSeconds,omitempty"`
	DurationMinutes  *int    `json:"durationMinutes,omitempty"`
	RemainingPercent float64 `json:"remainingPercent"`
	ResetsAtMs       *int64  `json:"resetsAtMs,omitempty"`
}

func (w *QuotaWindow) UnmarshalJSON(data []byte) error {
	var raw struct {
		Key              string   `json:"key"`
		Label            string   `json:"label"`
		Group            string   `json:"group"`
		Name             string   `json:"name"`
		DurationSeconds  *int     `json:"durationSeconds"`
		DurationMinutes  *int     `json:"durationMinutes"`
		RemainingPercent *float64 `json:"remainingPercent"`
		RemainingPct     *float64 `json:"remainingPct"`
		ResetsAtMs       *int64   `json:"resetsAtMs"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	rem := 0.0
	switch {
	case raw.RemainingPercent != nil:
		rem = *raw.RemainingPercent
	case raw.RemainingPct != nil:
		rem = *raw.RemainingPct
	default:
		return errors.New("quota window missing remainingPercent")
	}
	if math.IsNaN(rem) || math.IsInf(rem, 0) {
		return errors.New("quota window remainingPercent must be finite")
	}
	rem = max(0.0, min(100.0, rem))

	durSec := raw.DurationSeconds
	durMin := raw.DurationMinutes
	if durSec == nil && durMin != nil && *durMin > 0 {
		durSec = new(*durMin * 60)
	}
	if durMin == nil && durSec != nil && *durSec > 0 {
		durMin = new((*durSec + 59) / 60)
	}
	label := strings.TrimSpace(raw.Label)
	name := strings.TrimSpace(raw.Name)
	if label == "" {
		label = name
	}
	if name == "" {
		name = label
	}
	*w = QuotaWindow{
		Key:              strings.TrimSpace(raw.Key),
		Label:            label,
		Group:            strings.TrimSpace(raw.Group),
		Name:             name,
		DurationSeconds:  durSec,
		DurationMinutes:  durMin,
		RemainingPercent: rem,
		ResetsAtMs:       raw.ResetsAtMs,
	}
	return nil
}

// QuotaSnapshot is a point-in-time quota reading for a harness runtime instance.
type QuotaSnapshot struct {
	ObservedAtMs int64         `json:"observedAtMs"`
	Windows      []QuotaWindow `json:"windows"`
}

type sessionStream struct {
	qMu       sync.Mutex
	qCond     *sync.Cond
	queue     []Event
	draining  bool
	aborted   bool
	done      chan struct{}
	secrets   []string
	providerT string
}

func newSessionStream(secrets []string, onEvent func(Event)) *sessionStream {
	ss := &sessionStream{
		done:    make(chan struct{}),
		secrets: cleanSecrets(secrets),
	}
	ss.qCond = sync.NewCond(&ss.qMu)
	go func() {
		defer close(ss.done)
		for {
			ss.qMu.Lock()
			for len(ss.queue) == 0 && !ss.draining && !ss.aborted {
				ss.qCond.Wait()
			}
			if ss.aborted || (len(ss.queue) == 0 && ss.draining) {
				ss.qMu.Unlock()
				return
			}
			ev := ss.queue[0]
			ss.queue[0] = Event{}
			ss.queue = ss.queue[1:]
			if len(ss.queue) == 0 {
				ss.queue = nil
			}
			ss.qMu.Unlock()
			if onEvent != nil {
				onEvent(ev)
			}
		}
	}()
	return ss
}

func (ss *sessionStream) push(ev Event) {
	ss.qMu.Lock()
	if !ss.draining && !ss.aborted {
		ss.queue = append(ss.queue, ev)
		ss.qCond.Signal()
	}
	ss.qMu.Unlock()
}

// closeAndDrain closes ingestion and waits for all already-buffered trailing events to be delivered.
func (ss *sessionStream) closeAndDrain() {
	ss.qMu.Lock()
	ss.draining = true
	ss.qCond.Broadcast()
	ss.qMu.Unlock()
	<-ss.done
}

// abort terminates dispatch immediately (used on OpenSession failure or Adapter.Stop).
func (ss *sessionStream) abort() {
	ss.qMu.Lock()
	ss.aborted = true
	ss.qCond.Broadcast()
	ss.qMu.Unlock()
}

// Adapter wraps a resident moelua harness plugin instance with strict isolation from channels.
type Adapter struct {
	InstanceID string
	PluginID   string
	inst       *plugin.Instance
	options    map[string]any

	mu          sync.Mutex
	sessions    map[string]*sessionStream
	reconcileBy map[string]bool
	lastFailBy  map[string]SessionFailureError
}

// NewAdapter wraps an already-started harness *plugin.Instance.
func NewAdapter(instanceID string, inst *plugin.Instance, options map[string]any) (*Adapter, error) {
	if inst == nil || inst.Manifest == nil {
		return nil, errors.New("harness: nil plugin instance")
	}
	if inst.Manifest.Kind != plugin.KindHarness {
		return nil, fmt.Errorf("harness: plugin %q has kind %q (expected harness)", inst.Manifest.ID, inst.Manifest.Kind)
	}
	return &Adapter{
		InstanceID:  instanceID,
		PluginID:    inst.Manifest.ID,
		inst:        inst,
		options:     options,
		sessions:    make(map[string]*sessionStream),
		reconcileBy: make(map[string]bool),
		lastFailBy:  make(map[string]SessionFailureError),
	}, nil
}

// HasCapability reports whether the harness manifest declares capName.
func (a *Adapter) HasCapability(capName string) bool {
	return slices.Contains(a.inst.Manifest.Capabilities, capName)
}

// ConsumeReconcile atomically checks and clears whether sessionID emitted a session_expired
// or turn_failed(reconcile=true) event synchronously on the plugin callback path.
func (a *Adapter) ConsumeReconcile(sessionID string) bool {
	if a == nil || sessionID == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	v := a.reconcileBy[sessionID]
	delete(a.reconcileBy, sessionID)
	return v
}

// ConsumeFailure atomically reads and clears the most recent turn_failed classification
// observed synchronously on the plugin callback path for sessionID.
func (a *Adapter) ConsumeFailure(sessionID string) (SessionFailureError, bool) {
	if a == nil || sessionID == "" {
		return SessionFailureError{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	f, ok := a.lastFailBy[sessionID]
	delete(a.lastFailBy, sessionID)
	return f, ok
}

// ProviderThreadID returns the latest provider-side thread/session ID observed for sessionID.
func (a *Adapter) ProviderThreadID(sessionID string) string {
	if a == nil || sessionID == "" {
		return ""
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if ss := a.sessions[sessionID]; ss != nil {
		return ss.providerT
	}
	return ""
}

// Inspect queries availability/version/models/skills/MCP servers without opening a session.
// When workspace is non-empty, it is forwarded in the Lua context table as ctx.workspace.
func (a *Adapter) Inspect(ctx context.Context, workspace string) (InspectResult, error) {
	if !a.HasCapability("inspect") {
		return InspectResult{Available: true}, nil
	}
	luaCtx := map[string]any{"instanceId": a.InstanceID}
	if ws := strings.TrimSpace(workspace); ws != "" {
		luaCtx["workspace"] = ws
	}
	raw, err := a.inst.Call(ctx, "inspect", luaCtx, a.options)
	if err != nil {
		msg := a.inst.Redact(err.Error())
		return InspectResult{Available: false, Error: msg}, errors.New(msg)
	}
	var res InspectResult
	if err := decodeAny(raw, &res); err != nil {
		msg := fmt.Sprintf("harness: decode inspect result: %v", err)
		return InspectResult{Available: false, Error: msg}, errors.New(msg)
	}
	if res.Error != "" {
		res.Error = a.inst.Redact(res.Error)
	}
	return res, nil
}

// ReadQuota reads account quota windows when supported.
// When workspace is non-empty, it is forwarded in the Lua context table as ctx.workspace.
func (a *Adapter) ReadQuota(ctx context.Context, workspace string) (*QuotaSnapshot, error) {
	if !a.HasCapability("quota") {
		return nil, nil
	}
	luaCtx := map[string]any{"instanceId": a.InstanceID}
	if ws := strings.TrimSpace(workspace); ws != "" {
		luaCtx["workspace"] = ws
	}
	raw, err := a.inst.Call(ctx, "readQuota", luaCtx, a.options)
	if err != nil {
		return nil, errors.New(a.inst.Redact(err.Error()))
	}
	if raw == nil {
		return nil, nil
	}
	var snap QuotaSnapshot
	if err := decodeAny(raw, &snap); err != nil {
		return nil, fmt.Errorf("harness: decode quota snapshot: %w", err)
	}
	if len(snap.Windows) == 0 {
		return nil, nil
	}
	if snap.ObservedAtMs <= 0 {
		snap.ObservedAtMs = time.Now().UTC().UnixMilli()
	}
	return &snap, nil
}

// OpenSession opens or resumes a runtime session and wires its event emitter on an ordered,
// non-blocking FIFO background dispatcher so bursts never drop or deadlock the Lua event loop.
func (a *Adapter) OpenSession(ctx context.Context, input OpenSessionInput, onEvent func(Event)) (OpenSessionResult, error) {
	secrets := cleanSecrets(input.RedactSecrets)
	if tok := strings.TrimSpace(input.Env["BCN_SESSION_TOKEN"]); tok != "" {
		secrets = appendUnique(secrets, tok)
	}
	ss := newSessionStream(secrets, onEvent)
	if input.ResumeSessionID != "" {
		ss.providerT = strings.TrimSpace(input.ResumeSessionID)
	}

	resolvedSID := input.SessionID
	raw, err := a.inst.CallWithCallback(ctx, "openSession", func(evRaw any) {
		var ev Event
		if decodeAny(evRaw, &ev) != nil || ev.Type == "" {
			return
		}
		a.redactEvent(&ev, secrets)
		if pt := ev.ResolvedProviderThreadID(); pt != "" {
			a.mu.Lock()
			ss.providerT = pt
			a.mu.Unlock()
		}
		if ev.Type == "session_expired" || ev.Type == "turn_failed" {
			a.mu.Lock()
			sid := ev.SessionID
			if sid == "" || (sid == input.SessionID && resolvedSID != "") {
				sid = resolvedSID
			}
			if sid != "" {
				if ev.Type == "session_expired" || ev.Reconcile {
					a.reconcileBy[sid] = true
				}
				if ev.Type == "turn_failed" {
					a.lastFailBy[sid] = SessionFailureError{
						SessionID: sid,
						Reason:    ev.FailureReason,
						Message:   ev.Error,
						Reconcile: ev.Reconcile,
					}
				}
			}
			a.mu.Unlock()
		}
		ss.push(ev)
	}, map[string]any{"instanceId": a.InstanceID}, a.options, structToMap(input))
	if err != nil {
		ss.abort()
		<-ss.done
		return OpenSessionResult{}, errors.New(a.redactString(err.Error(), secrets))
	}

	if raw == nil {
		ss.abort()
		<-ss.done
		return OpenSessionResult{}, errors.New("harness: openSession returned nil result")
	}
	var res OpenSessionResult
	if err := decodeAny(raw, &res); err != nil {
		ss.abort()
		<-ss.done
		return OpenSessionResult{}, fmt.Errorf("harness: decode openSession result: %w", err)
	}
	if res.Error != "" {
		res.Error = a.redactString(res.Error, secrets)
	}

	if strings.EqualFold(strings.TrimSpace(res.Status), "failed") {
		if res.SessionID == "" {
			res.SessionID = input.SessionID
		}
		failErr := &SessionFailureError{
			SessionID: res.SessionID,
			Reason:    strings.TrimSpace(res.FailureReason),
			Message:   strings.TrimSpace(res.Error),
			Reconcile: res.Reconcile,
		}
		if failErr.Reason == "" {
			failErr.Reason = "unavailable"
		}
		if !res.Reconcile {
			ss.abort()
			<-ss.done
			return res, failErr
		}
		a.mu.Lock()
		if pt := res.ResolvedProviderThreadID(); pt != "" {
			ss.providerT = pt
		}
		if res.SessionID != resolvedSID {
			if a.reconcileBy[resolvedSID] {
				a.reconcileBy[res.SessionID] = true
				delete(a.reconcileBy, resolvedSID)
			}
			resolvedSID = res.SessionID
		}
		prev := a.sessions[res.SessionID]
		a.sessions[res.SessionID] = ss
		a.mu.Unlock()
		if prev != nil {
			prev.abort()
		}
		return res, failErr
	}

	// 0.3 parity (loop.py:659-664, F09): confirmed openSession MUST return a non-empty
	// session ID strictly matching the requested SessionID.
	if res.SessionID == "" || (input.SessionID != "" && res.SessionID != input.SessionID) {
		ss.abort()
		<-ss.done
		return OpenSessionResult{}, fmt.Errorf("harness: openSession returned mismatched session id %q (expected %q)", res.SessionID, input.SessionID)
	}

	a.mu.Lock()
	if pt := res.ResolvedProviderThreadID(); pt != "" {
		ss.providerT = pt
	} else if ss.providerT != "" {
		res.ProviderThreadID = ss.providerT
		res.ProviderSessionID = ss.providerT
	}
	if res.SessionID != resolvedSID {
		if a.reconcileBy[resolvedSID] {
			a.reconcileBy[res.SessionID] = true
			delete(a.reconcileBy, resolvedSID)
		}
		if f, ok := a.lastFailBy[resolvedSID]; ok {
			f.SessionID = res.SessionID
			a.lastFailBy[res.SessionID] = f
			delete(a.lastFailBy, resolvedSID)
		}
		resolvedSID = res.SessionID
	}
	prev := a.sessions[res.SessionID]
	a.sessions[res.SessionID] = ss
	a.mu.Unlock()

	if prev != nil {
		prev.abort()
	}
	return res, nil
}

// ReconcileSession reconciles a potentially disconnected or recovering session, optionally
// re-attaching an in-flight turn (0.3 Harness.reconcile_session parity).
func (a *Adapter) ReconcileSession(ctx context.Context, sessionID string, input ReconcileSessionInput) (ReconcileSessionResult, error) {
	if !a.HasCapability("reconcile") {
		return ReconcileSessionResult{}, ErrReconcileUnsupported
	}
	a.mu.Lock()
	var secrets []string
	if ss := a.sessions[sessionID]; ss != nil {
		secrets = ss.secrets
	}
	a.mu.Unlock()

	raw, err := a.inst.Call(ctx, "reconcileSession", sessionID, structToMap(input))
	if err != nil {
		return ReconcileSessionResult{}, errors.New(a.redactString(err.Error(), secrets))
	}
	var res ReconcileSessionResult
	if err := decodeAny(raw, &res); err != nil {
		return ReconcileSessionResult{}, fmt.Errorf("harness: decode reconcileSession result: %w", err)
	}
	if res.Error != "" {
		res.Error = a.redactString(res.Error, secrets)
	}
	res.Status = strings.ToLower(strings.TrimSpace(res.Status))
	if res.Status == "" {
		if res.Error != "" || res.FailureReason != "" {
			res.Status = "failed"
		} else {
			res.Status = "confirmed"
		}
	}
	if res.Status == "confirmed" {
		if res.SessionID != "" && res.SessionID != sessionID {
			return ReconcileSessionResult{}, fmt.Errorf("harness: reconcileSession returned mismatched session %q (expected %q)", res.SessionID, sessionID)
		}
		if res.SessionID == "" {
			res.SessionID = sessionID
		}
		a.mu.Lock()
		delete(a.reconcileBy, sessionID)
		delete(a.lastFailBy, sessionID)
		if ss := a.sessions[sessionID]; ss != nil {
			if pt := res.ResolvedProviderThreadID(); pt != "" {
				ss.providerT = pt
			} else if ss.providerT != "" {
				res.ProviderThreadID = ss.providerT
				res.ProviderSessionID = ss.providerT
			}
		}
		a.mu.Unlock()
	}
	return res, nil
}

// StartTurn executes a turn inside sessionID.
func (a *Adapter) StartTurn(ctx context.Context, sessionID string, input TurnInput) (any, error) {
	a.mu.Lock()
	delete(a.reconcileBy, sessionID)
	delete(a.lastFailBy, sessionID)
	var secrets []string
	if ss := a.sessions[sessionID]; ss != nil {
		secrets = ss.secrets
	}
	a.mu.Unlock()

	res, err := a.inst.Call(ctx, "startTurn", sessionID, structToMap(input))
	if err != nil {
		msg := a.redactString(err.Error(), secrets)
		if f, ok := a.ConsumeFailure(sessionID); ok && f.Reason != "" {
			if f.Message == "" {
				f.Message = msg
			}
			return nil, &f
		}
		return nil, errors.New(msg)
	}
	if m, ok := res.(map[string]any); ok {
		status, _ := m["status"].(string)
		if strings.EqualFold(strings.TrimSpace(status), "failed") {
			var sf struct {
				FailureReason string `json:"failureReason"`
				Error         string `json:"error"`
				Reconcile     bool   `json:"reconcile"`
			}
			_ = decodeAny(m, &sf)
			reason := strings.TrimSpace(sf.FailureReason)
			if reason == "" {
				reason = "execution"
			}
			return res, &SessionFailureError{
				SessionID: sessionID,
				Reason:    reason,
				Message:   a.redactString(strings.TrimSpace(sf.Error), secrets),
				Reconcile: sf.Reconcile,
			}
		}
	}
	return res, nil
}

// SteerTurn injects an in-flight steer prompt when supported.
// Strictly preserves the Lua plugin's boolean acceptance result (fixes P0 #5):
// returning (false, nil) when the plugin declines steering without throwing.
func (a *Adapter) SteerTurn(ctx context.Context, sessionID, turnID, inputText string) (bool, error) {
	if !a.HasCapability("steer") {
		return false, nil
	}
	a.mu.Lock()
	var secrets []string
	if ss := a.sessions[sessionID]; ss != nil {
		secrets = ss.secrets
	}
	a.mu.Unlock()

	raw, err := a.inst.Call(ctx, "steerTurn", sessionID, turnID, inputText)
	if err != nil {
		return false, errors.New(a.redactString(err.Error(), secrets))
	}
	switch v := raw.(type) {
	case bool:
		return v, nil
	case map[string]any:
		if acc, ok := v["accepted"].(bool); ok {
			return acc, nil
		}
		if okVal, ok := v["ok"].(bool); ok {
			return okVal, nil
		}
		return true, nil
	case nil:
		// Legacy Lua harness exports that return nil on accepted steer and error on failure.
		return true, nil
	default:
		return true, nil
	}
}

// CancelTurn cancels an in-flight turn.
func (a *Adapter) CancelTurn(ctx context.Context, sessionID, turnID string) error {
	_, err := a.inst.Call(ctx, "cancelTurn", sessionID, turnID)
	if err != nil {
		return errors.New(a.inst.Redact(err.Error()))
	}
	return nil
}

// RespondApproval returns an approval decision and optional human-readable reason to the harness plugin.
func (a *Adapter) RespondApproval(ctx context.Context, sessionID, requestID, decision, reason string) error {
	if !a.HasCapability("approval") {
		return errors.New("harness: approval capability not supported")
	}
	_, err := a.inst.Call(ctx, "respondApproval", sessionID, requestID, decision, reason)
	if err != nil {
		return errors.New(a.inst.Redact(err.Error()))
	}
	return nil
}

// HasBackgroundJob checks whether background subagents/timers remain active before idle teardown.
func (a *Adapter) HasBackgroundJob(ctx context.Context, sessionID string) (bool, error) {
	if !a.HasCapability("background_check") {
		return false, nil
	}
	raw, err := a.inst.Call(ctx, "hasBackgroundJob", sessionID)
	if err != nil {
		return false, errors.New(a.inst.Redact(err.Error()))
	}
	b, _ := raw.(bool)
	return b, nil
}

// CloseSession invokes Lua closeSession FIRST so trailing session events are still captured,
// then drains the FIFO event dispatcher cleanly before returning (fixes P1 #2).
// If the caller cancels or times out before Lua closeSession finishes, the session stays
// tracked so a subsequent CloseSession or Adapter.Stop() still tears it down cleanly and
// flushes harness.source.closed (0.3 lifecycle parity).
func (a *Adapter) CloseSession(ctx context.Context, sessionID string) error {
	_, err := a.inst.Call(ctx, "closeSession", sessionID)
	if err != nil && ctx.Err() != nil {
		return errors.New(a.inst.Redact(err.Error()))
	}

	a.mu.Lock()
	ss := a.sessions[sessionID]
	delete(a.sessions, sessionID)
	delete(a.reconcileBy, sessionID)
	delete(a.lastFailBy, sessionID)
	a.mu.Unlock()

	if ss != nil {
		ss.closeAndDrain()
	}
	if err != nil {
		return errors.New(a.inst.Redact(err.Error()))
	}
	return nil
}

// Stop closes any still-open harness sessions cleanly (0.3 lifespan exit parity),
// then stops the underlying moelua instance, aborts remaining dispatchers, and terminates spawned process trees.
func (a *Adapter) Stop() error {
	a.mu.Lock()
	openIDs := make([]string, 0, len(a.sessions))
	for id := range a.sessions {
		openIDs = append(openIDs, id)
	}
	a.mu.Unlock()

	for _, id := range openIDs {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = a.CloseSession(cctx, id)
		cancel()
	}

	stopErr := a.inst.Stop()

	a.mu.Lock()
	streams := make([]*sessionStream, 0, len(a.sessions))
	for id, ss := range a.sessions {
		streams = append(streams, ss)
		delete(a.sessions, id)
	}
	clear(a.reconcileBy)
	clear(a.lastFailBy)
	a.mu.Unlock()

	for _, ss := range streams {
		ss.abort()
		<-ss.done
	}
	return stopErr
}

func (a *Adapter) redactString(s string, extra []string) string {
	if s == "" {
		return ""
	}
	out := a.inst.Redact(s)
	for _, sec := range extra {
		if sec != "" {
			out = strings.ReplaceAll(out, sec, "<redacted>")
		}
	}
	return out
}

func (a *Adapter) redactEvent(ev *Event, extra []string) {
	if ev.Text != "" {
		ev.Text = a.redactString(ev.Text, extra)
	}
	if ev.Error != "" {
		ev.Error = a.redactString(ev.Error, extra)
	}
	if ev.Title != "" {
		ev.Title = a.redactString(ev.Title, extra)
	}
	if ev.Description != "" {
		ev.Description = a.redactString(ev.Description, extra)
	}
}

func cleanSecrets(in []string) []string {
	var out []string
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s != "" {
			out = appendUnique(out, s)
		}
	}
	return out
}

func appendUnique(dst []string, val string) []string {
	if slices.Contains(dst, val) {
		return dst
	}
	return append(dst, val)
}

func decodeAny(in any, dst any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func structToMap(v any) map[string]any {
	b, _ := json.Marshal(v)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return m
}
