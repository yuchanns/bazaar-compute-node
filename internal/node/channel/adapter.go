package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

// Identity identifies a connected channel bot account.
type Identity struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Username string `json:"username,omitempty"`
}

// InboundAttachment carries attachment metadata emitted by a channel plugin.
type InboundAttachment struct {
	AttachmentID string `json:"attachmentId,omitempty"`
	Filename     string `json:"filename"`
	ContentType  string `json:"contentType,omitempty"`
	SizeBytes    int64  `json:"sizeBytes,omitempty"`
	SHA256       string `json:"sha256,omitempty"`
	LocalPath    string `json:"localPath,omitempty"`
	Status       string `json:"status,omitempty"`
	ErrorReason  string `json:"errorReason,omitempty"`
}

// InboundEvent represents an event emitted by a channel plugin's connect() callback.
type InboundEvent struct {
	Type                  string              `json:"type"` // connected | message | interaction_response | disconnected | error
	Identity              *Identity           `json:"identity,omitempty"`
	Target                string              `json:"target,omitempty"`
	ConversationKey       string              `json:"conversationKey,omitempty"`
	ParentConversationKey string              `json:"parentConversationKey,omitempty"`
	ParentTarget          string              `json:"parentTarget,omitempty"`
	ParentDisplayName     string              `json:"parentDisplayName,omitempty"`
	Kind                  string              `json:"kind,omitempty"` // dm | group | thread
	DisplayName           string              `json:"displayName,omitempty"`
	ProviderMsgID         string              `json:"providerMsgId,omitempty"`
	SenderID              string              `json:"senderId,omitempty"`
	SenderHandle          string              `json:"senderHandle,omitempty"`
	SenderName            string              `json:"senderName,omitempty"`
	SenderType            string              `json:"senderType,omitempty"`
	Body                  string              `json:"body,omitempty"`
	ReplyToID             string              `json:"replyToId,omitempty"`
	EditOfID              string              `json:"editOfId,omitempty"`
	EditVersion           int                 `json:"editVersion,omitempty"`
	MentionsAgent         bool                `json:"mentionsAgent,omitempty"`
	Silent                bool                `json:"silent,omitempty"`
	TimestampMs           int64               `json:"timestampMs,omitempty"`
	Attachments           []InboundAttachment `json:"attachments,omitempty"`
	PromptID              string              `json:"promptId,omitempty"`
	ActionID              string              `json:"actionId,omitempty"`
	ResponderID           string              `json:"responderId,omitempty"`
	Error                 string              `json:"error,omitempty"`
	Meta                  map[string]any      `json:"meta,omitempty"`
}

// SendRequest is passed to a channel plugin's send() export.
type SendRequest struct {
	Target          string         `json:"target"`
	TargetKind      string         `json:"targetKind,omitempty"`
	Body            string         `json:"body"`
	ReplyToID       string         `json:"replyToId,omitempty"`
	AttachmentIDs   []string       `json:"attachmentIds,omitempty"`
	AttachmentPaths []string       `json:"attachmentPaths,omitempty"`
	Meta            map[string]any `json:"meta,omitempty"`
}

// SendResult is returned by a channel plugin's send() export.
type SendResult struct {
	Status string   `json:"status,omitempty"` // sent | queued | partial | unknown | failed
	IDs    []string `json:"ids,omitempty"`
	Error  string   `json:"error,omitempty"`
}

// SendOutcomeError represents a non-terminal or ambiguous channel send outcome
// (such as partial delivery or unknown confirmation) that callers must not blindly retry.
type SendOutcomeError struct {
	Code       string
	Status     string
	Message    string
	NextAction string
	IDs        []string
}

func (e *SendOutcomeError) Error() string { return e.Message }

// InteractionAction represents one button/choice in a generic channel interaction card.
type InteractionAction struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Style string `json:"style,omitempty"` // primary | danger | default
}

// InteractionPrompt is the domain-neutral prompt sent by the host to a channel with interactive_prompt capability.
// Channels never reference harness concepts directly (§7.1).
type InteractionPrompt struct {
	PromptID       string              `json:"promptId"`
	Target         string              `json:"target"`
	TargetKind     string              `json:"targetKind,omitempty"`
	ReplyToID      string              `json:"replyToId,omitempty"`
	AllowedActorID string              `json:"allowedActorId,omitempty"`
	Title          string              `json:"title"`
	Body           string              `json:"body"`
	Actions        []InteractionAction `json:"actions"`
	TimeoutMs      int64               `json:"timeoutMs,omitempty"`
	Meta           map[string]any      `json:"meta,omitempty"`
}

// DMResolveContact provides optional known-sender context alongside a dm:@handle query.
type DMResolveContact struct {
	SenderID     string `json:"senderId,omitempty"`
	SenderHandle string `json:"senderHandle,omitempty"`
	SenderName   string `json:"senderName,omitempty"`
	SenderType   string `json:"senderType,omitempty"`
}

// Adapter is the Go typed wrapper over a resident moelua channel plugin instance.
type Adapter struct {
	InstanceID string
	PluginID   string
	inst       *plugin.Instance
	options    map[string]any

	evCancel func()
}

// NewAdapter wraps an already-started channel *plugin.Instance.
func NewAdapter(instanceID string, inst *plugin.Instance, options map[string]any) (*Adapter, error) {
	if inst == nil || inst.Manifest == nil {
		return nil, errors.New("channel: nil plugin instance")
	}
	if inst.Manifest.Kind != plugin.KindChannel {
		return nil, fmt.Errorf("channel: plugin %q has kind %q (expected channel)", inst.Manifest.ID, inst.Manifest.Kind)
	}
	return &Adapter{
		InstanceID: instanceID,
		PluginID:   inst.Manifest.ID,
		inst:       inst,
		options:    options,
	}, nil
}

// HasCapability reports whether the underlying channel manifest declared capName.
func (a *Adapter) HasCapability(capName string) bool {
	return slices.Contains(a.inst.Manifest.Capabilities, capName)
}

// Connect starts the channel connection and streams emitted InboundEvents to onEvent
// on an ordered background goroutine backed by a non-blocking FIFO queue so synchronous
// bursts can never block the plugin event loop even when handlers call back into Send().
func (a *Adapter) Connect(ctx context.Context, onEvent func(InboundEvent)) error {
	evCtx, cancel := context.WithCancel(ctx)
	a.evCancel = cancel

	var qMu sync.Mutex
	qCond := sync.NewCond(&qMu)
	var queue []InboundEvent
	closed := false

	stopWake := context.AfterFunc(evCtx, func() {
		qMu.Lock()
		closed = true
		qCond.Broadcast()
		qMu.Unlock()
	})

	go func() {
		defer stopWake()
		for {
			qMu.Lock()
			for len(queue) == 0 && !closed {
				qCond.Wait()
			}
			if closed {
				qMu.Unlock()
				return
			}
			ev := queue[0]
			queue[0] = InboundEvent{}
			queue = queue[1:]
			if len(queue) == 0 {
				queue = nil
			}
			qMu.Unlock()
			if onEvent != nil {
				onEvent(ev)
			}
		}
	}()

	_, err := a.inst.CallWithCallback(ctx, "connect", func(raw any) {
		var ev InboundEvent
		if decodeAny(raw, &ev) == nil && ev.Type != "" {
			if ev.Error != "" {
				ev.Error = a.inst.Redact(ev.Error)
			}
			if ev.TimestampMs == 0 {
				ev.TimestampMs = time.Now().UTC().UnixMilli()
			}
			qMu.Lock()
			if !closed {
				queue = append(queue, ev)
				qCond.Signal()
			}
			qMu.Unlock()
		}
	}, map[string]any{"instanceId": a.InstanceID}, a.options)
	if err != nil {
		cancel()
		return errors.New(a.inst.Redact(err.Error()))
	}
	return nil
}

// Send delivers a message through the channel plugin.
func (a *Adapter) Send(ctx context.Context, req SendRequest) (SendResult, error) {
	raw, err := a.inst.Call(ctx, "send", structToMap(req))
	if err != nil {
		redacted := a.inst.Redact(err.Error())
		return SendResult{Status: "failed", Error: redacted}, errors.New(redacted)
	}
	var res SendResult
	if err := decodeAny(raw, &res); err != nil {
		return SendResult{Status: "sent"}, nil
	}
	if res.Error != "" {
		res.Error = a.inst.Redact(res.Error)
	}
	if res.Status == "" {
		res.Status = "sent"
	}
	switch strings.ToLower(strings.TrimSpace(res.Status)) {
	case "failed", "error":
		msg := strings.TrimSpace(res.Error)
		if msg == "" {
			msg = "channel plugin reported delivery failure"
		}
		return res, fmt.Errorf("channel %s send failed: %s", a.InstanceID, msg)
	case "partial":
		msg := strings.TrimSpace(res.Error)
		if msg == "" {
			msg = fmt.Sprintf("channel %s reported partial delivery", a.InstanceID)
		}
		return res, &SendOutcomeError{
			Code:       "SEND_PARTIAL",
			Status:     "partial",
			Message:    msg,
			NextAction: "Delivery was partial. Do not blindly retry the complete send command; inspect delivered parts before sending only missing items.",
			IDs:        res.IDs,
		}
	case "unknown":
		msg := strings.TrimSpace(res.Error)
		if msg == "" {
			msg = fmt.Sprintf("channel %s reported unknown delivery outcome", a.InstanceID)
		}
		return res, &SendOutcomeError{
			Code:       "SEND_UNKNOWN",
			Status:     "unknown",
			Message:    msg,
			NextAction: "Delivery outcome is unknown. Do not blindly retry the complete send command; confirm whether the message arrived before retrying.",
			IDs:        res.IDs,
		}
	}
	return res, nil
}

// Disconnect cleanly disconnects the channel plugin and stops its moelua instance.
func (a *Adapter) Disconnect(ctx context.Context) error {
	if a.evCancel != nil {
		a.evCancel()
	}
	_, err := a.inst.Call(ctx, "disconnect")
	stopErr := a.inst.Stop()
	if err != nil {
		return err
	}
	return stopErr
}

// SetTyping updates typing status (or read marker when meta carries messageId) when the channel supports "typing".
func (a *Adapter) SetTyping(ctx context.Context, target string, active bool, meta ...map[string]any) error {
	if !a.HasCapability("typing") {
		return nil
	}
	if len(meta) > 0 && len(meta[0]) > 0 {
		_, err := a.inst.Call(ctx, "setTyping", target, active, meta[0])
		return err
	}
	_, err := a.inst.Call(ctx, "setTyping", target, active)
	return err
}

// PromptInteraction displays a generic interactive prompt when the channel supports "interactive_prompt".
func (a *Adapter) PromptInteraction(ctx context.Context, prompt InteractionPrompt) error {
	if !a.HasCapability("interactive_prompt") {
		return errors.New("channel: interactive_prompt capability not supported")
	}
	_, err := a.inst.Call(ctx, "promptInteraction", structToMap(prompt))
	return err
}

// CancelInteraction asks the channel plugin to close/clear an unresolved interactive prompt (best-effort).
func (a *Adapter) CancelInteraction(ctx context.Context, promptID, reason string) error {
	if !a.HasCapability("interactive_prompt") || promptID == "" {
		return nil
	}
	_, err := a.inst.Call(ctx, "cancelInteraction", promptID, reason)
	return err
}

// ResolveDM resolves a dm:@handle query into a platform target when supported.
func (a *Adapter) ResolveDM(ctx context.Context, query string, contact ...DMResolveContact) (string, error) {
	if !a.HasCapability("dm_resolve") {
		return "", errors.New("channel: dm_resolve capability not supported")
	}
	var raw any
	var err error
	if len(contact) > 0 && (contact[0].SenderID != "" || contact[0].SenderHandle != "" || contact[0].SenderName != "" || contact[0].SenderType != "") {
		raw, err = a.inst.Call(ctx, "resolveDM", query, structToMap(contact[0]))
	} else {
		raw, err = a.inst.Call(ctx, "resolveDM", query)
	}
	if err != nil {
		return "", errors.New(a.inst.Redact(err.Error()))
	}
	if s, ok := raw.(string); ok {
		return s, nil
	}
	return "", errors.New("channel: resolveDM returned non-string")
}

// ConversationKey returns the plugin's canonical conversation key for target when supported.
func (a *Adapter) ConversationKey(ctx context.Context, target string) string {
	if !a.HasCapability("conversation_key") || strings.TrimSpace(target) == "" {
		return target
	}
	raw, err := a.inst.Call(ctx, "conversationKey", target)
	if err != nil {
		return target
	}
	if s, ok := raw.(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	return target
}

// HandleWebhook forwards a host-received HTTP webhook into the channel plugin, passing req
// directly via WebhookRequest.MarshalLua and decoding the response map directly so raw
// non-UTF-8 / compressed bodies are preserved verbatim in both directions.
func (a *Adapter) HandleWebhook(ctx context.Context, req host.WebhookRequest) (host.WebhookResponse, error) {
	if !a.HasCapability("webhook") {
		return host.WebhookResponse{Status: 404}, errors.New("channel: webhook capability not supported")
	}
	raw, err := a.inst.Call(ctx, "handleWebhook", req)
	if err != nil {
		return host.WebhookResponse{Status: 500}, err
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return host.WebhookResponse{Status: 200}, nil
	}
	res := host.WebhookResponse{Status: 200}
	switch v := m["status"].(type) {
	case int64:
		res.Status = int(v)
	case int:
		res.Status = v
	case float64:
		res.Status = int(v)
	}
	if body, ok := m["body"].(string); ok {
		res.Body = body
	}
	if hdrs, ok := m["headers"].(map[string]any); ok && len(hdrs) > 0 {
		res.Headers = make(map[string]string, len(hdrs))
		for k, hv := range hdrs {
			if s, ok := hv.(string); ok {
				res.Headers[k] = s
			}
		}
	}
	return res, nil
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
