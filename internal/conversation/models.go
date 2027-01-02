// Package conversation reads an agent's conversations, history, search hits,
// attachments, and scheduled reminders straight from the node's storage tables,
// whether or not the agent is currently running.
package conversation

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"slices"
)

// Sender identifies a participant in a conversation.
type Sender struct {
	ID          *string `json:"id"`
	Name        *string `json:"name"`
	DisplayName *string `json:"display_name"`
}

// Preview is a short excerpt of the first or latest message in a conversation.
type Preview struct {
	MessageID  string  `json:"message_id"`
	Direction  string  `json:"direction"`
	Sender     *Sender `json:"sender"`
	SenderKind string  `json:"sender_kind"`
	AtMs       int64   `json:"at_ms"`
	Text       string  `json:"text"`
}

// Conversation summarizes one thread in an agent's directory.
type Conversation struct {
	ThreadID         string   `json:"thread_id"`
	ProviderThreadID string   `json:"provider_thread_id"`
	ChannelIdentity  *string  `json:"channel_identity"`
	Name             *string  `json:"name"`
	Handle           *string  `json:"handle"`
	Kind             string   `json:"kind"`
	Channel          string   `json:"channel"`
	Review           string   `json:"review"`
	LastActivityAtMs int64    `json:"last_activity_at_ms"`
	PendingCount     int64    `json:"pending_count"`
	MemberCount      int64    `json:"member_count"`
	First            *Preview `json:"first"`
	Latest           *Preview `json:"latest"`
	ConversationKey  *string  `json:"conversation_key"`
}

// Page is one slice of conversations filtered by review state.
type Page struct {
	Conversations []Conversation `json:"conversations"`
	Total         int64          `json:"total"`
	PendingReview int64          `json:"pending_review"`
	HasMore       bool           `json:"has_more"`
}

// SyncCursor identifies the watermark returned by Sync so callers can resume
// pagination or incremental boundary-replay syncs without losing same-millisecond
// mutations. When HasMore is true during a multi-page pass, AfterThreadID and
// UntilMs pin the pass's visible upper watermark; once the pass reaches UntilMs
// (or finishes with HasMore == false), AfterThreadID and UntilMs reset to zero so
// the next sync replays sync_at_ms >= AfterMs.
type SyncCursor struct {
	AfterMs       int64  `json:"after_ms"`
	AfterThreadID string `json:"after_thread_id"`
	UntilMs       int64  `json:"until_ms,omitempty"`
}

// SyncPage is one incremental batch of conversations ordered ascending by
// sync watermark and thread_id across all review states.
type SyncPage struct {
	Conversations []Conversation   `json:"conversations"`
	Totals        map[string]int64 `json:"totals"`
	NextCursor    *SyncCursor      `json:"next_cursor"`
	HasMore       bool             `json:"has_more"`
}

// Member is a participant who has spoken in a conversation, newest first.
type Member struct {
	Sender     *Sender `json:"sender"`
	SenderKind string  `json:"sender_kind"`
	IsSelf     bool    `json:"is_self"`
}

// Detail expands one conversation with its message count and members.
type Detail struct {
	Conversation Conversation `json:"conversation"`
	CreatedAtMs  int64        `json:"created_at_ms"`
	MessageCount int64        `json:"message_count"`
	Members      []Member     `json:"members"`
}

// Attachment describes one inbound or outbound file attached to a message.
type Attachment struct {
	AttachmentID *string `json:"attachment_id"`
	Name         string  `json:"name"`
	Kind         string  `json:"kind"`
	State        string  `json:"state"`
	MediaType    *string `json:"media_type"`
	SizeBytes    *int64  `json:"size_bytes"`
}

// Entry is one message in a conversation history or timeline window.
type Entry struct {
	MessageID         string       `json:"message_id"`
	ProviderMessageID *string      `json:"provider_message_id"`
	EditVersion       *string      `json:"edit_version"`
	Seq               int64        `json:"seq"`
	Direction         string       `json:"direction"`
	Sender            *Sender      `json:"sender"`
	SenderKind        string       `json:"sender_kind"`
	AtMs              int64        `json:"at_ms"`
	Body              string       `json:"body"`
	SystemMessageKind *string      `json:"system_message_kind"`
	Attachments       []Attachment `json:"attachments"`
}

// History is a window of messages with boundary flags.
type History struct {
	Messages  []Entry `json:"messages"`
	HasBefore bool    `json:"has_before"`
	HasAfter  bool    `json:"has_after"`
}

// Part is one span of a search snippet and whether it matched the query, encoded as
// a 2-element JSON tuple [text, matched].
type Part struct {
	Text    string
	Matched bool
}

// MarshalJSONTo encodes Part as a 2-element JSON array [text, matched].
func (p Part) MarshalJSONTo(enc *jsontext.Encoder) error {
	if err := enc.WriteToken(jsontext.BeginArray); err != nil {
		return err
	}
	if err := enc.WriteToken(jsontext.String(p.Text)); err != nil {
		return err
	}
	if err := enc.WriteToken(jsontext.Bool(p.Matched)); err != nil {
		return err
	}
	return enc.WriteToken(jsontext.EndArray)
}

// UnmarshalJSONFrom decodes a 2-element JSON array [text, matched] into Part.
func (p *Part) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	tok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	if tok.Kind() != '[' {
		return errors.New("conversation: part must be a JSON array")
	}
	textTok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	if textTok.Kind() != '"' {
		return errors.New("conversation: part[0] must be a string")
	}
	text := textTok.String()
	boolTok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	if !slices.Contains([]jsontext.Kind{'t', 'f'}, boolTok.Kind()) {
		return errors.New("conversation: part[1] must be a boolean")
	}
	matched := boolTok.Bool()
	endTok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	if endTok.Kind() != ']' {
		return errors.New("conversation: part must have exactly 2 elements")
	}
	p.Text = text
	p.Matched = matched
	return nil
}

// Ensure json.MarshalerTo / json.UnmarshalerFrom are satisfied.
var (
	_ json.MarshalerTo     = Part{}
	_ json.UnmarshalerFrom = (*Part)(nil)
)

// Hit is one message returned by search.
type Hit struct {
	MessageID         string  `json:"message_id"`
	ProviderMessageID *string `json:"provider_message_id"`
	EditVersion       *string `json:"edit_version"`
	ThreadID          string  `json:"thread_id"`
	Conversation      *string `json:"conversation"`
	Kind              string  `json:"kind"`
	Channel           string  `json:"channel"`
	Direction         string  `json:"direction"`
	Sender            *Sender `json:"sender"`
	SenderKind        string  `json:"sender_kind"`
	AtMs              int64   `json:"at_ms"`
	Snippet           string  `json:"snippet"`
	Parts             []Part  `json:"parts"`
	Score             float64 `json:"score"`
}

// Found is one page of search results.
type Found struct {
	Query      string `json:"query"`
	Sort       string `json:"sort"`
	Messages   []Hit  `json:"messages"`
	Total      int64  `json:"total"`
	Offset     int64  `json:"offset"`
	HasMore    bool   `json:"has_more"`
	NextOffset *int64 `json:"next_offset"`
}

// Segment is one base64-encoded chunk of an attachment file.
type Segment struct {
	MediaType *string `json:"media_type"`
	SizeBytes int64   `json:"size_bytes"`
	Data      string  `json:"data"`
}

// Reminder is a scheduled reminder with its conversation's name and kind.
type Reminder struct {
	ReminderID   string  `json:"reminder_id"`
	ThreadID     string  `json:"thread_id"`
	Conversation *string `json:"conversation"`
	Kind         string  `json:"kind"`
	Title        string  `json:"title"`
	NextFireAtMs int64   `json:"next_fire_at_ms"`
	RepeatRule   *string `json:"repeat_rule"`
	Timezone     string  `json:"timezone"`
}

// Position is a chronological cursor in a conversation timeline:
// (at_ms, coalesce(provider_message_id, message_id), coalesce(edit_version, "")).
type Position struct {
	AtMs        int64
	MessageKey  string
	EditVersion string
}

// SearchParams configures a conversation search query.
type SearchParams struct {
	Query    string
	Sort     string
	ThreadID *string
	Sender   *string
	AfterMs  *int64
	BeforeMs *int64
	Offset   int64
	Limit    int64
}
