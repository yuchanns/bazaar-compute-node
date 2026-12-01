package messages

import (
	"database/sql"
	"encoding/json/v2"
	"fmt"
	"strings"

	"golang.org/x/text/cases"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

var folder = cases.Fold()

// casefold is Python's str.casefold, which 0.3 keys handles with.
func casefold(s string) string { return folder.String(s) }

// encodeMetadata is 0.3's encode_metadata: compact JSON with sorted keys and unescaped
// non-ASCII.
func encodeMetadata(m map[string]any) (string, error) {
	if m == nil {
		m = map[string]any{}
	}
	data, err := json.Marshal(m, json.Deterministic(true))
	if err != nil {
		return "", fmt.Errorf("messages: metadata must be JSON serializable: %w", err)
	}
	return string(data), nil
}

func decodeMetadata(raw sql.NullString) (map[string]any, error) {
	if !raw.Valid || raw.String == "" {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(raw.String), &out, lualib.Int64Numbers); err != nil {
		return nil, fmt.Errorf("messages: metadata_json contains invalid JSON: %w", err)
	}
	if out == nil {
		return nil, fmt.Errorf("messages: metadata_json must contain a JSON object")
	}
	return out, nil
}

func nullString(n sql.NullString) *string {
	if !n.Valid {
		return nil
	}
	return &n.String
}

func nullInt(n sql.NullInt64) *int64 {
	if !n.Valid {
		return nil
	}
	return &n.Int64
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

type scanner interface{ Scan(...any) error }

const channelSessionColumns = `id, channel, provider_thread_id, created_at_ms, updated_at_ms, channel_identity,
	target_kind, following, review, last_inbound_at_ms, last_outbound_at_ms, target_display_name, target_handle,
	target_handle_key, provider_identity_ref_json`

func prefixed(columns, alias string) string {
	fields := strings.Split(columns, ",")
	for i, f := range fields {
		fields[i] = alias + "." + strings.TrimSpace(f)
	}
	return strings.Join(fields, ", ")
}

// sessionRaw receives a channel_sessions row in channelSessionColumns order.
type sessionRaw struct {
	c                                           ChannelSession
	identity, display, handle, handleKey, extra sql.NullString
	lastIn, lastOut                             sql.NullInt64
	following                                   int
}

func (r *sessionRaw) fields() []any {
	return []any{&r.c.ID, &r.c.Channel, &r.c.ProviderThreadID, &r.c.CreatedAtMs, &r.c.UpdatedAtMs, &r.identity,
		&r.c.TargetKind, &r.following, &r.c.Review, &r.lastIn, &r.lastOut, &r.display, &r.handle, &r.handleKey, &r.extra}
}

func (r *sessionRaw) session() (ChannelSession, error) {
	c := r.c
	c.ChannelIdentity, c.TargetDisplayName, c.TargetHandle, c.TargetHandleKey = nullString(r.identity), nullString(r.display), nullString(r.handle), nullString(r.handleKey)
	c.LastInboundAtMs, c.LastOutboundAtMs = nullInt(r.lastIn), nullInt(r.lastOut)
	c.Following = r.following != 0
	var err error
	c.Metadata, err = decodeMetadata(r.extra)
	if err != nil {
		return ChannelSession{}, err
	}
	return c, nil
}

func scanChannelSession(row scanner) (ChannelSession, error) {
	var raw sessionRaw
	if err := row.Scan(raw.fields()...); err != nil {
		return ChannelSession{}, err
	}
	return raw.session()
}

const threadColumns = `id, channel_session_id, workspace_id, created_at_ms, updated_at_ms, last_activity_at_ms, metadata_json`

func scanThread(row scanner, extra ...any) (Thread, error) {
	var t Thread
	var lastActivity sql.NullInt64
	var metadata sql.NullString
	err := row.Scan(append([]any{&t.ID, &t.ChannelSessionID, &t.WorkspaceID, &t.CreatedAtMs, &t.UpdatedAtMs, &lastActivity, &metadata}, extra...)...)
	if err != nil {
		return t, err
	}
	t.LastActivityAtMs = nullInt(lastActivity)
	t.Metadata, err = decodeMetadata(metadata)
	if err != nil {
		return Thread{}, err
	}
	return t, nil
}

const messageColumns = `message_id, seq, direction, agent_id, thread_id, channel_session_id, channel,
	provider_thread_id, provider_message_id, edit_version, edit_of_message_id, provider_time_ms, received_at_ms,
	sender, sender_id, sender_display_name, message_type, target, target_kind, reply_to_message_id, body,
	mentions_agent, notifies_runtime, provider_payload_ref, delivery_state, provider_receipt_ref, created_at_ms,
	provider_attempted_at_ms, completed_at_ms, error_kind, error_message, metadata_json, attachments_json`

// scanMessage is 0.3's message_from_row, without inbound attachments.
func scanMessage(row scanner, extra ...any) (Message, error) {
	var m Message
	var agentID, channel, providerThread, editVersion string
	var providerMessage, editOf, sender, senderID, senderDisplay, replyTo, payload, delivery, receipt, errKind, errMessage, metadata, attachments sql.NullString
	var providerTime, received, created, attempted, completed, mentions, notifies sql.NullInt64
	err := row.Scan(append([]any{&m.MessageID, &m.Seq, &m.Direction, &agentID, &m.ThreadID, &m.ChannelSessionID, &channel,
		&providerThread, &providerMessage, &editVersion, &editOf, &providerTime, &received,
		&sender, &senderID, &senderDisplay, &m.MessageType, &m.Target, &m.TargetKind, &replyTo, &m.Body,
		&mentions, &notifies, &payload, &delivery, &receipt, &created,
		&attempted, &completed, &errKind, &errMessage, &metadata, &attachments}, extra...)...)
	if err != nil {
		return m, err
	}
	m.Channel, m.ProviderThreadID = &channel, &providerThread
	m.ProviderMessageID, m.ReplyToMessageID = nullString(providerMessage), nullString(replyTo)
	m.Metadata, err = decodeMetadata(metadata)
	if err != nil {
		return Message{}, err
	}
	if sender.Valid || senderID.Valid {
		if m.Metadata["sender_kind"] == SenderSystem {
			m.Sender = &Sender{ID: ptr("system"), Name: ptr("system")}
		} else {
			m.Sender = &Sender{ID: nullString(senderID), Name: nullString(sender), DisplayName: nullString(senderDisplay)}
		}
	}
	if m.Direction == Inbound {
		m.ProviderTimeMs, m.ReceivedAtMs = nullInt(providerTime), nullInt(received)
		m.MentionsAgent, m.NotifiesRuntime = mentions.Int64 == 1, notifies.Int64 == 1
		m.ProviderPayloadRef = nullString(payload)
		if editVersion != "" {
			m.EditVersion = &editVersion
		}
		m.EditOfMessageID = nullString(editOf)
		return m, nil
	}
	m.DeliveryState, m.ProviderReceiptRef = nullString(delivery), nullString(receipt)
	m.CreatedAtMs, m.AttemptedAtMs, m.CompletedAtMs = nullInt(created), nullInt(attempted), nullInt(completed)
	m.ErrorKind, m.ErrorMessage = nullString(errKind), nullString(errMessage)
	if attachments.Valid && attachments.String != "" {
		var list []outboundAttachment
		if err := json.Unmarshal([]byte(attachments.String), &list); err != nil {
			return Message{}, fmt.Errorf("messages: attachments_json contains invalid JSON: %w", err)
		}
		for _, a := range list {
			m.Attachments = append(m.Attachments, Attachment{Name: a.Name, Kind: "file", State: "ready",
				RelativePath: a.RelativePath, MediaType: a.MediaType, SizeBytes: a.SizeBytes, SHA256: a.SHA256})
		}
	}
	return m, nil
}

const cursorColumns = `thread_id, delivered_through_seq, last_check_at_ms, last_read_at_ms, updated_at_ms`

func scanCursor(row scanner) (ConsumerCursor, error) {
	var c ConsumerCursor
	var check, read sql.NullInt64
	err := row.Scan(&c.ThreadID, &c.DeliveredThroughSeq, &check, &read, &c.UpdatedAtMs)
	c.LastCheckAtMs, c.LastReadAtMs = nullInt(check), nullInt(read)
	return c, err
}
