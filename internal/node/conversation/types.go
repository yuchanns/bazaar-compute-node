package conversation

import (
	"fmt"
	"strings"
	"time"
)

const (
	ReviewPending  = "pending"
	ReviewApproved = "approved"
	ReviewDenied   = "denied"

	DeliveryPending = "pending"
	DeliveryQueued  = "queued"
	DeliverySent    = "sent"
	DeliveryPartial = "partial"
	DeliveryFailed  = "failed"
	DeliveryUnknown = "unknown"

	KindDM     = "dm"
	KindGroup  = "group"
	KindThread = "thread"

	SenderHuman   = "human"
	SenderAgent   = "agent"
	SenderSystem  = "system"
	SenderUnknown = "unknown"
)

// NormalizeReviewStatus maps CLI/user spellings ("rejected" -> "denied") to canonical review states.
func NormalizeReviewStatus(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ReviewPending:
		return ReviewPending, nil
	case ReviewApproved:
		return ReviewApproved, nil
	case ReviewDenied, "rejected":
		return ReviewDenied, nil
	default:
		return "", fmt.Errorf("conversation: invalid review status %q", raw)
	}
}

// TargetDeliveryOutcome records one per-conversation delivery outcome inside a SendOutcome
// or failed multi-target CommandError so callers and audit listeners observe every target.
type TargetDeliveryOutcome struct {
	ConversationID string   `json:"conversationId,omitempty"`
	ChannelID      string   `json:"channelId,omitempty"`
	Target         string   `json:"target"`
	Status         string           `json:"status"`
	MessageID      string           `json:"messageId,omitempty"`
	ProviderIDs    []string         `json:"providerIds,omitempty"`
	Body           string           `json:"body,omitempty"`
	ReplyToID      string           `json:"replyToId,omitempty"`
	Attachments    []AttachmentSpec `json:"attachments,omitempty"`
	ErrorCode      string           `json:"errorCode,omitempty"`
	ErrorMessage   string           `json:"errorMessage,omitempty"`
}

// CommandError mirrors 0.3 CommandDispatchError with stable error code, draft flag, and recovery hint.
type CommandError struct {
	Code       string
	Message    string
	DraftSaved bool
	NextAction string
	Deliveries []TargetDeliveryOutcome
}

func (e *CommandError) Error() string { return e.Message }

// Conversation represents one channel-bound conversation owned by an agent.
type Conversation struct {
	ID                   string `json:"id"`
	AgentID              string `json:"agentId"`
	ChannelID            string `json:"channelId"`
	Target               string `json:"target"`
	ConversationKey      string `json:"conversationKey"`
	ProviderTarget       string `json:"providerTarget,omitempty"`
	ParentConversationID string `json:"parentConversationId,omitempty"`
	Kind                 string `json:"kind"` // dm | group | thread
	DisplayName          string `json:"displayName,omitempty"`
	TargetHandle         string `json:"targetHandle,omitempty"`
	TargetHandleKey      string `json:"targetHandleKey,omitempty"`
	ChannelIdentity      string `json:"channelIdentity,omitempty"`
	ReviewStatus         string `json:"reviewStatus"` // pending | approved | denied
	Following            bool   `json:"following"`
	DeliveredSeq         int64  `json:"deliveredSeq"`
	LatestSeq            int64  `json:"latestSeq"`
	LastInboundAt        int64  `json:"lastInboundAt,omitempty"`
	LastOutboundAt       int64  `json:"lastOutboundAt,omitempty"`
	CreatedAt            int64  `json:"createdAt"`
	UpdatedAt            int64  `json:"updatedAt"`
}

// DeliveryTarget returns the channel provider delivery target, falling back to ConversationKey.
func (c Conversation) DeliveryTarget() string {
	if t := strings.TrimSpace(c.ProviderTarget); t != "" {
		return t
	}
	return strings.TrimSpace(c.ConversationKey)
}

// CanonicalTarget returns the stable ID-based canonical target (`dm:<id>` or `group:<id>`).
func (c Conversation) CanonicalTarget() string {
	if c.Kind == KindDM {
		return "dm:" + c.ID
	}
	return "group:" + c.ID
}

// Message represents a persisted inbound or outbound conversation message.
type Message struct {
	ID                    string         `json:"id"`
	ConversationID        string         `json:"conversationId"`
	AgentID               string         `json:"agentId"`
	Seq                   int64          `json:"seq"`
	Target                string         `json:"target"`
	ProviderMsgID         string         `json:"providerMsgId,omitempty"`
	ProviderMsgIDs        []string       `json:"providerMsgIds,omitempty"`
	SenderID              string         `json:"senderId,omitempty"`
	SenderHandle          string         `json:"senderHandle,omitempty"`
	SenderName            string         `json:"senderName,omitempty"`
	SenderType            string         `json:"senderType"` // human | agent | system
	Body                  string         `json:"body"`
	ReplyToID             string         `json:"replyToId,omitempty"`
	EditOfID              string         `json:"editOfId,omitempty"`
	EditVersion           string         `json:"editVersion,omitempty"`
	MentionsAgent         bool           `json:"mentionsAgent,omitempty"`
	NotifiesRuntime       bool           `json:"notifiesRuntime,omitempty"`
	IsOutbound            bool           `json:"isOutbound,omitempty"`
	DeliveryState         string         `json:"deliveryState,omitempty"`
	ErrorMessage          string         `json:"errorMessage,omitempty"`
	ProviderTimeMs        *int64         `json:"providerTimeMs,omitempty"`
	ReceivedAtMs          *int64         `json:"receivedAtMs,omitempty"`
	ProviderAttemptedAtMs *int64         `json:"providerAttemptedAtMs,omitempty"`
	CompletedAtMs         *int64         `json:"completedAtMs,omitempty"`
	ProviderReceiptRef    string         `json:"providerReceiptRef,omitempty"`
	ErrorKind             string         `json:"errorKind,omitempty"`
	Metadata              map[string]any `json:"metadata,omitempty"`
	Attachments           []Attachment   `json:"attachments,omitempty"`
	CreatedAt             int64          `json:"createdAt"`
}

// EffectiveReceivedAtMs returns ReceivedAtMs when recorded, falling back to CreatedAt.
func (m Message) EffectiveReceivedAtMs() int64 {
	if m.ReceivedAtMs != nil && *m.ReceivedAtMs > 0 {
		return *m.ReceivedAtMs
	}
	return m.CreatedAt
}

// EffectiveSearchTimeMs returns COALESCE(provider_time_ms, received_at_ms, created_at).
func (m Message) EffectiveSearchTimeMs() int64 {
	if m.ProviderTimeMs != nil && *m.ProviderTimeMs > 0 {
		return *m.ProviderTimeMs
	}
	if m.ReceivedAtMs != nil && *m.ReceivedAtMs > 0 {
		return *m.ReceivedAtMs
	}
	return m.CreatedAt
}

// Attachment represents persisted inbound or outbound attachment metadata.
type Attachment struct {
	ID             string         `json:"id"`
	MessageID      string         `json:"messageId"`
	ConversationID string         `json:"conversationId"`
	AttachmentID   string         `json:"attachmentId,omitempty"`
	Ordinal        int            `json:"ordinal,omitempty"`
	Filename       string         `json:"filename"`
	Kind           string         `json:"kind,omitempty"`
	ContentType    string         `json:"contentType,omitempty"`
	SizeBytes      int64          `json:"sizeBytes,omitempty"`
	SHA256         string         `json:"sha256,omitempty"`
	LocalPath      string         `json:"localPath,omitempty"`
	Status         string         `json:"status"` // downloading | ready | failed
	ErrorReason    string         `json:"errorReason,omitempty"`
	RemoteRef      map[string]any `json:"remoteRef,omitempty"`
	CreatedAt      int64          `json:"createdAt"`
}

// AttachmentSpec describes a validated local outbound attachment inside the agent workspace.
type AttachmentSpec struct {
	AbsPath      string `json:"absPath"`
	RelativePath string `json:"relativePath"`
	Filename     string `json:"filename"`
	ContentType  string `json:"contentType,omitempty"`
	SizeBytes    int64  `json:"sizeBytes"`
	SHA256       string `json:"sha256"`
}

// Draft represents a saved unsent outbound message held for freshness review.
type Draft struct {
	AgentID        string           `json:"agentId"`
	ConversationID string           `json:"conversationId"`
	Target         string           `json:"target"`
	Body           string           `json:"body"`
	ReplyToID      string           `json:"replyToId,omitempty"`
	Attachments    []AttachmentSpec `json:"attachments,omitempty"`
	SnapshotSeq    int64            `json:"snapshotSeq"`
	UpdatedAt      int64            `json:"updatedAt"`
}

// PendingTarget summarizes unread notifying messages for one conversation without draining them.
type PendingTarget struct {
	ConversationID string `json:"conversationId"`
	Target         string `json:"target"`
	Kind           string `json:"kind"`
	PendingCount   int    `json:"pendingCount"`
	FirstMsgID     string `json:"firstMsgId"`
	LatestMsgID    string `json:"latestMsgId"`
	LatestSender   string `json:"latestSender,omitempty"`
	LatestAt       int64  `json:"latestAt"`
	MentionsAgent  bool   `json:"mentionsAgent,omitempty"`
}

// UnreadSummary summarizes unread notifying messages across one conversation or all agent conversations.
type UnreadSummary struct {
	Total    int       `json:"total"`
	Messages []Message `json:"messages,omitempty"`
}

// UnreadOwner identifies an agent/conversation that currently has unread notifying messages.
type UnreadOwner struct {
	AgentID        string
	ConversationID string
	TriggerMessage Message
}

// KnownSender describes a previously observed inbound human or agent sender for dm:@handle resolution.
type KnownSender struct {
	ChannelID       string
	ChannelIdentity string
	SenderID        string
	SenderHandle    string
	SenderName      string
	SenderType      string
}

// CheckResult is returned by CheckMessages (bcc message check).
type CheckResult struct {
	Messages           []Message `json:"messages"`
	ReferencedMessages []Message `json:"referencedMessages,omitempty"`
}

// ReadResult is returned by ReadHistory (bcc message read).
type ReadResult struct {
	Conversation       Conversation `json:"conversation"`
	Messages           []Message    `json:"messages"`
	ReferencedMessages []Message    `json:"referencedMessages,omitempty"`
	SnapshotSeq        int64        `json:"snapshotSeq"`
	FirstSeq           int64        `json:"firstSeq,omitempty"`
	LastSeq            int64        `json:"lastSeq,omitempty"`
	HasBefore          bool         `json:"hasBefore"`
}

// FreshnessHold is returned when unreviewed notifying inbound messages exist before sending.
type FreshnessHold struct {
	Target             string    `json:"target"`
	ConversationID     string    `json:"conversationId"`
	Messages           []Message `json:"messages"`
	ReferencedMessages []Message `json:"referencedMessages,omitempty"`
	NewerTotal         int       `json:"newerTotal"`
	SnapshotSeq        int64     `json:"snapshotSeq"`
	CurrentInboundSeq  int64     `json:"currentInboundSeq"`
	DraftReplaced      bool      `json:"draftReplaced"`
}

// SendInput carries validated parameters for SendMessage (bcc message send).
type SendInput struct {
	AgentID             string
	AgentName           string
	ScopeConversationID string // non-empty in session mode; empty in dangerous_individual mode
	WorkspaceDir        string
	RawTarget           string
	Body                string
	ReplyToID           string
	AttachmentPaths     []string
	SendDraft           bool
	CreatedAtMs         int64
}

// SendOutcome describes the result of SendMessage (delivery success, freshness hold, or delivery error).
type SendOutcome struct {
	Status        string                  `json:"status"` // sent | queued | freshness_hold | partial | unknown | failed
	Target        string                  `json:"target"`
	Message       *Message                `json:"message,omitempty"`
	MessageID     string                  `json:"messageId,omitempty"`
	ProviderIDs   []string                `json:"providerIds,omitempty"`
	Deliveries    []TargetDeliveryOutcome `json:"deliveries,omitempty"`
	FreshnessHold *FreshnessHold          `json:"freshnessHold,omitempty"`
	HeldTargets   []FreshnessHold         `json:"heldTargets,omitempty"`
	ErrorCode     string                  `json:"errorCode,omitempty"`
	ErrorMessage  string                  `json:"errorMessage,omitempty"`
	NextAction    string                  `json:"nextAction,omitempty"`
	DraftSaved    bool                    `json:"draftSaved,omitempty"`
}

// RecordInboundResult describes the persisted outcome of an inbound channel event.
type RecordInboundResult struct {
	Conversation        Conversation
	Message             Message
	ConversationCreated bool
	MessageCreated      bool
	NotifiesRuntime     bool
	ActivatedCount      int
	ShouldReviewReply   bool
	Deduplicated        bool
}

// UnfollowResult is returned by UnfollowThread (bcc thread unfollow).
type UnfollowResult struct {
	Target  string `json:"target"`
	Changed bool   `json:"changed"`
}

// SearchRequest configures SQL-level message search (bcc message search).
type SearchRequest struct {
	AgentID             string
	ScopeConversationID string // non-empty in session mode; empty in dangerous_individual mode
	Query               string
	RawTarget           string
	Sender              string
	SenderSet           bool
	AfterMs             *int64
	BeforeMs            *int64
	Sort                string // time | relevance
	Limit               int
	LimitSet            bool
	Offset              int
	ReviewStatus        string // defaults to ReviewApproved; "*" searches all review states
	QueryBudget         time.Duration
}

// SnippetPart is one text segment inside a search preview (matched or unmatched).
type SnippetPart struct {
	Text    string `json:"text"`
	Matched bool   `json:"matched"`
}

// SearchHit is one matched message returned by SearchMessages.
type SearchHit struct {
	MessageID       string        `json:"messageId"`
	ConversationID  string        `json:"conversationId"`
	Target          string        `json:"target"`
	CanonicalTarget string        `json:"canonicalTarget"`
	ChannelID       string        `json:"channelId"`
	Kind            string        `json:"kind"`
	IsOutbound      bool          `json:"isOutbound"`
	SenderID        string        `json:"senderId,omitempty"`
	SenderHandle    string        `json:"senderHandle,omitempty"`
	SenderName      string        `json:"senderName,omitempty"`
	SenderType      string        `json:"senderType"`
	AtMs            int64         `json:"atMs"`
	Body            string        `json:"body"`
	Snippet         string        `json:"snippet"`
	Parts           []SnippetPart `json:"parts"`
}

// SearchResult is returned by SearchMessages.
type SearchResult struct {
	Query      string      `json:"query"`
	Sort       string      `json:"sort"`
	Hits       []SearchHit `json:"hits"`
	Offset     int         `json:"offset"`
	HasMore    bool        `json:"hasMore"`
	NextOffset *int        `json:"nextOffset,omitempty"`
}

// DisplayTarget computes the 0.3-compatible human-readable target for a conversation.
func DisplayTarget(kind, id, displayName, targetHandle string, handleUnique bool) string {
	if kind == KindDM {
		h := strings.TrimSpace(strings.TrimPrefix(targetHandle, "@"))
		if h != "" && handleUnique {
			return "dm:@" + h
		}
		return "dm:" + id
	}
	name := strings.TrimSpace(displayName)
	if name != "" {
		return "#" + name + ":" + id
	}
	return "group:" + id
}

// isHistoryDeliveryState reports whether an outbound delivery_state is visible in conversation history.
// 0.3 parity: ONLY sent/queued outbound states are history-visible (never empty string).
func isHistoryDeliveryState(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case DeliverySent, DeliveryQueued:
		return true
	default:
		return false
	}
}
