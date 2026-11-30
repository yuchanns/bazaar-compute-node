// Package messages is the node's message store: 0.3's messages module, its
// conversations (channel sessions and threads), messages, attachments and read cursors.
package messages

import (
	"fmt"
)

// The values 0.3 stores in its enum columns.
const (
	KindDM    = "dm"
	KindGroup = "group"

	ReviewPending  = "pending"
	ReviewApproved = "approved"
	ReviewDenied   = "denied"

	Inbound  = "inbound"
	Outbound = "outbound"

	DeliveryPending = "pending"
	DeliveryQueued  = "queued"
	DeliverySent    = "sent"
	DeliveryPartial = "partial"
	DeliveryFailed  = "failed"
	DeliveryUnknown = "unknown"

	SenderHuman   = "human"
	SenderAgent   = "agent"
	SenderSystem  = "system"
	SenderUnknown = "unknown"
)

// historyStates are the outbound states a history shows: a message the provider took.
var historyStates = []string{DeliveryQueued, DeliverySent}

// TargetPresentation is how a channel names a conversation.
type TargetPresentation struct {
	DisplayName *string
	Handle      *string
}

// ChannelSession is a conversation's address on its provider.
type ChannelSession struct {
	ID                string
	Channel           string
	ProviderThreadID  string
	CreatedAtMs       int64
	UpdatedAtMs       int64
	ChannelIdentity   *string
	TargetKind        string
	Following         bool
	Review            string
	LastInboundAtMs   *int64
	LastOutboundAtMs  *int64
	TargetDisplayName *string
	TargetHandle      *string
	TargetHandleKey   *string
	Metadata          map[string]any
}

// CanonicalTarget is <kind>:<id>, the name the store keeps.
func (c ChannelSession) CanonicalTarget() string {
	return c.TargetKind + ":" + c.ID
}

// withPresentation applies a channel's naming: a group keeps a display name, a DM a
// handle and its case-folded key.
func (c ChannelSession) withPresentation(p TargetPresentation, nowMs int64) ChannelSession {
	c.UpdatedAtMs = nowMs
	if c.TargetKind == KindGroup {
		c.TargetDisplayName, c.TargetHandle, c.TargetHandleKey = p.DisplayName, nil, nil
		return c
	}
	c.TargetDisplayName, c.TargetHandle, c.TargetHandleKey = nil, p.Handle, nil
	if p.Handle != nil {
		key := casefold(*p.Handle)
		c.TargetHandleKey = &key
	}
	return c
}

// DisplayTarget is the target shown to readers: #name:id for a named group, dm:@handle
// for a DM whose handle no other DM shares, the canonical target otherwise.
func (c ChannelSession) DisplayTarget(handleIsUnique bool) string {
	if c.TargetKind == KindGroup && c.TargetDisplayName != nil {
		return "#" + *c.TargetDisplayName + ":" + c.ID
	}
	if c.TargetKind == KindDM && c.TargetHandle != nil && handleIsUnique {
		return "dm:@" + *c.TargetHandle
	}
	return c.CanonicalTarget()
}

// Thread is a conversation's local identity; it and its channel session are one to one.
type Thread struct {
	ID               string
	ChannelSessionID string
	WorkspaceID      string
	CreatedAtMs      int64
	UpdatedAtMs      int64
	LastActivityAtMs *int64
	Metadata         map[string]any
}

// ConsumerCursor is how far a thread's runtime has been delivered.
type ConsumerCursor struct {
	ThreadID            string
	DeliveredThroughSeq int64
	LastCheckAtMs       *int64
	LastReadAtMs        *int64
	UpdatedAtMs         int64
}

// Attachment is an inbound attachment (AttachmentID set) or an outbound one (SHA256 set).
type Attachment struct {
	AttachmentID *string
	Name         string
	Kind         string
	State        string
	MediaType    *string
	RelativePath *string
	SizeBytes    *int64
	Error        *string
	SHA256       *string
}

// Sender identifies who wrote a message.
type Sender struct {
	ID          *string
	Name        *string
	DisplayName *string
}

// Message is one inbound or outbound message.
type Message struct {
	Direction          string
	Seq                int64
	MessageID          string
	ThreadID           string
	ChannelSessionID   string
	Target             string
	Body               string
	Sender             *Sender
	MessageType        string
	TargetKind         string
	TargetPresentation *TargetPresentation
	Attachments        []Attachment
	ReplyToMessageID   *string
	Channel            *string
	ChannelIdentity    *string
	ProviderThreadID   *string
	ProviderMessageID  *string
	EditVersion        *string
	EditOfMessageID    *string
	ProviderTimeMs     *int64
	ReceivedAtMs       *int64
	MentionsAgent      bool
	NotifiesRuntime    bool
	ProviderPayloadRef *string
	DeliveryState      *string
	CreatedAtMs        *int64
	AttemptedAtMs      *int64
	ProviderReceiptRef *string
	CompletedAtMs      *int64
	ErrorKind          *string
	ErrorMessage       *string
	Metadata           map[string]any
}

// SenderKind is agent for an outbound message, and metadata.sender_kind otherwise.
func (m Message) SenderKind() string {
	if m.Direction == Outbound {
		return SenderAgent
	}
	if kind, ok := m.Metadata["sender_kind"].(string); ok {
		return kind
	}
	return SenderUnknown
}

// transition moves an outbound message to state, stamping completion for a terminal
// state and keeping evidence it already has.
func (m Message) transition(state string, atMs int64, providerMessageID, receiptRef, errorKind, errorMessage *string) Message {
	if m.DeliveryState != nil && *m.DeliveryState == state {
		return m
	}
	switch state {
	case DeliverySent, DeliveryPartial, DeliveryFailed, DeliveryUnknown:
		m.CompletedAtMs = &atMs
	}
	m.DeliveryState = &state
	m.ProviderMessageID = or(providerMessageID, m.ProviderMessageID)
	m.ProviderReceiptRef = or(receiptRef, m.ProviderReceiptRef)
	m.ErrorKind = or(errorKind, m.ErrorKind)
	m.ErrorMessage = or(errorMessage, m.ErrorMessage)
	return m
}

func or[T comparable](a, b *T) *T {
	var zero T
	if a != nil && *a != zero {
		return a
	}
	return b
}

func ptr[T any](v T) *T { return &v }

func errorf(format string, args ...any) error { return fmt.Errorf("messages: "+format, args...) }

type codedError struct {
	code    string
	message string
}

func (e *codedError) Error() string        { return "messages: " + e.message }
func (e *codedError) ErrorCode() string    { return e.code }
func (e *codedError) ErrorMessage() string { return e.message }

func codedf(code, format string, args ...any) error {
	return &codedError{code: code, message: fmt.Sprintf(format, args...)}
}
