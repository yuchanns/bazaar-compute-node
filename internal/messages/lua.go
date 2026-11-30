package messages

import (
	"fmt"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
)

// table is a Lua table as runtime.UnpackGoValues delivers it.
type table = map[any]any

func field[T any](t table, key string) (T, bool) {
	v, ok := t[key].(T)
	return v, ok
}

func str(t table, key string) string { v, _ := field[string](t, key); return v }

func strPtr(t table, key string) *string {
	if v, ok := field[string](t, key); ok {
		return &v
	}
	return nil
}

func intPtr(t table, key string) *int64 {
	switch v := t[key].(type) {
	case int64:
		return &v
	case float64:
		i := int64(v)
		return &i
	}
	return nil
}

func floatPtr(t table, key string) *float64 {
	switch v := t[key].(type) {
	case float64:
		return &v
	case int64:
		f := float64(v)
		return &f
	}
	return nil
}

func boolean(t table, key string) bool { v, _ := field[bool](t, key); return v }

func list(t table, key string) []table {
	sub, _ := field[table](t, key)
	out := make([]table, 0, len(sub))
	for i := int64(1); ; i++ {
		item, ok := sub[i].(table)
		if !ok {
			return out
		}
		out = append(out, item)
	}
}

// plain turns an unpacked Lua table into JSON-shaped Go values for metadata.
func plain(v any) any {
	t, ok := v.(table)
	if !ok {
		return v
	}
	if len(t) > 0 {
		items := make([]any, len(t))
		for i := range items {
			item, ok := t[int64(i+1)]
			if !ok {
				items = nil
				break
			}
			items[i] = plain(item)
		}
		if items != nil {
			return items
		}
	}
	obj := make(map[string]any, len(t))
	for k, item := range t {
		obj[fmt.Sprint(k)] = plain(item)
	}
	return obj
}

func metadataOf(t table, key string) map[string]any {
	if m, ok := plain(t[key]).(map[string]any); ok {
		return m
	}
	return map[string]any{}
}

func set(out map[string]any, key string, v any) {
	switch p := v.(type) {
	case *string:
		if p != nil {
			out[key] = *p
		}
	case *int64:
		if p != nil {
			out[key] = *p
		}
	default:
		out[key] = v
	}
}

func senderToLua(s *Sender) any {
	if s == nil {
		return nil
	}
	out := map[string]any{}
	set(out, "id", s.ID)
	set(out, "name", s.Name)
	set(out, "display_name", s.DisplayName)
	return out
}

func senderFromLua(t table, key string) *Sender {
	sub, ok := field[table](t, key)
	if !ok {
		return nil
	}
	return &Sender{ID: strPtr(sub, "id"), Name: strPtr(sub, "name"), DisplayName: strPtr(sub, "display_name")}
}

func attachmentToLua(a Attachment) map[string]any {
	out := map[string]any{"name": a.Name, "kind": a.Kind, "state": a.State}
	set(out, "attachment_id", a.AttachmentID)
	set(out, "media_type", a.MediaType)
	set(out, "relative_path", a.RelativePath)
	set(out, "size_bytes", a.SizeBytes)
	set(out, "error", a.Error)
	set(out, "sha256", a.SHA256)
	return out
}

func attachmentFromLua(t table) Attachment {
	return Attachment{
		AttachmentID: strPtr(t, "attachment_id"), Name: str(t, "name"), Kind: str(t, "kind"), State: str(t, "state"),
		MediaType: strPtr(t, "media_type"), RelativePath: strPtr(t, "relative_path"), SizeBytes: intPtr(t, "size_bytes"),
		Error: strPtr(t, "error"), SHA256: strPtr(t, "sha256"),
	}
}

func attachmentsToLua(as []Attachment) []any {
	out := make([]any, len(as))
	for i, a := range as {
		out[i] = attachmentToLua(a)
	}
	return out
}

func attachmentsFromLua(t table, key string) []Attachment {
	items := list(t, key)
	out := make([]Attachment, len(items))
	for i, item := range items {
		out[i] = attachmentFromLua(item)
	}
	return out
}

// MessageToLua carries every field of m under 0.3's names, plus sender_kind.
func MessageToLua(m Message) map[string]any {
	out := map[string]any{
		"direction": m.Direction, "seq": m.Seq, "message_id": m.MessageID, "thread_id": m.ThreadID,
		"channel_session_id": m.ChannelSessionID, "target": m.Target, "body": m.Body, "message_type": m.MessageType,
		"target_kind": m.TargetKind, "mentions_agent": m.MentionsAgent, "notifies_runtime": m.NotifiesRuntime,
		"attachments": attachmentsToLua(m.Attachments), "metadata": m.Metadata, "sender_kind": m.SenderKind(),
	}
	if m.Sender != nil {
		out["sender"] = senderToLua(m.Sender)
	}
	for key, v := range map[string]any{
		"reply_to_message_id": m.ReplyToMessageID, "channel": m.Channel, "channel_identity": m.ChannelIdentity,
		"provider_thread_id": m.ProviderThreadID, "provider_message_id": m.ProviderMessageID,
		"edit_version": m.EditVersion, "edit_of_message_id": m.EditOfMessageID, "provider_time_ms": m.ProviderTimeMs,
		"received_at_ms": m.ReceivedAtMs, "provider_payload_ref": m.ProviderPayloadRef, "delivery_state": m.DeliveryState,
		"created_at_ms": m.CreatedAtMs, "provider_attempted_at_ms": m.AttemptedAtMs,
		"provider_receipt_ref": m.ProviderReceiptRef, "completed_at_ms": m.CompletedAtMs, "error_kind": m.ErrorKind,
		"error_message": m.ErrorMessage,
	} {
		set(out, key, v)
	}
	return out
}

// MessageFromLua reads a message table written with MessageToLua's names; an inbound
// one from a channel may also carry target_presentation.
func MessageFromLua(t table) Message {
	m := Message{
		Direction: str(t, "direction"), MessageID: str(t, "message_id"), ThreadID: str(t, "thread_id"),
		ChannelSessionID: str(t, "channel_session_id"), Target: str(t, "target"), Body: str(t, "body"),
		Sender: senderFromLua(t, "sender"), MessageType: str(t, "message_type"), TargetKind: str(t, "target_kind"),
		Attachments: attachmentsFromLua(t, "attachments"), ReplyToMessageID: strPtr(t, "reply_to_message_id"),
		Channel: strPtr(t, "channel"), ChannelIdentity: strPtr(t, "channel_identity"),
		ProviderThreadID: strPtr(t, "provider_thread_id"), ProviderMessageID: strPtr(t, "provider_message_id"),
		EditVersion: strPtr(t, "edit_version"), EditOfMessageID: strPtr(t, "edit_of_message_id"),
		ProviderTimeMs: intPtr(t, "provider_time_ms"), ReceivedAtMs: intPtr(t, "received_at_ms"),
		MentionsAgent: boolean(t, "mentions_agent"), NotifiesRuntime: boolean(t, "notifies_runtime"),
		ProviderPayloadRef: strPtr(t, "provider_payload_ref"), DeliveryState: strPtr(t, "delivery_state"),
		CreatedAtMs: intPtr(t, "created_at_ms"), AttemptedAtMs: intPtr(t, "provider_attempted_at_ms"),
		ProviderReceiptRef: strPtr(t, "provider_receipt_ref"), CompletedAtMs: intPtr(t, "completed_at_ms"),
		ErrorKind: strPtr(t, "error_kind"), ErrorMessage: strPtr(t, "error_message"), Metadata: metadataOf(t, "metadata"),
	}
	if seq := intPtr(t, "seq"); seq != nil {
		m.Seq = *seq
	}
	if m.MessageType == "" {
		m.MessageType = "text"
	}
	if p, ok := field[table](t, "target_presentation"); ok {
		m.TargetPresentation = &TargetPresentation{DisplayName: strPtr(p, "display_name"), Handle: strPtr(p, "handle")}
	}
	return m
}

func messagesToLua(msgs []Message) []any {
	out := make([]any, len(msgs))
	for i, m := range msgs {
		out[i] = MessageToLua(m)
	}
	return out
}

func sessionToLua(c ChannelSession) map[string]any {
	out := map[string]any{
		"id": c.ID, "channel": c.Channel, "provider_thread_id": c.ProviderThreadID, "created_at_ms": c.CreatedAtMs,
		"updated_at_ms": c.UpdatedAtMs, "target_kind": c.TargetKind, "following": c.Following, "review": c.Review,
		"metadata": c.Metadata, "canonical_target": c.CanonicalTarget(),
	}
	for key, v := range map[string]any{
		"channel_identity": c.ChannelIdentity, "last_inbound_at_ms": c.LastInboundAtMs,
		"last_outbound_at_ms": c.LastOutboundAtMs, "target_display_name": c.TargetDisplayName,
		"target_handle": c.TargetHandle, "target_handle_key": c.TargetHandleKey,
	} {
		set(out, key, v)
	}
	return out
}

func sessionFromLua(t table) ChannelSession {
	c := ChannelSession{
		ID: str(t, "id"), Channel: str(t, "channel"), ProviderThreadID: str(t, "provider_thread_id"),
		ChannelIdentity: strPtr(t, "channel_identity"), TargetKind: str(t, "target_kind"), Following: boolean(t, "following"),
		Review: str(t, "review"), LastInboundAtMs: intPtr(t, "last_inbound_at_ms"), LastOutboundAtMs: intPtr(t, "last_outbound_at_ms"),
		TargetDisplayName: strPtr(t, "target_display_name"), TargetHandle: strPtr(t, "target_handle"),
		TargetHandleKey: strPtr(t, "target_handle_key"), Metadata: metadataOf(t, "metadata"),
	}
	if c.TargetHandle != nil && *c.TargetHandle != "" {
		key := casefold(*c.TargetHandle)
		c.TargetHandleKey = &key
	} else if c.TargetHandleKey != nil && *c.TargetHandleKey != "" {
		key := casefold(*c.TargetHandleKey)
		c.TargetHandleKey = &key
	}
	if v := intPtr(t, "created_at_ms"); v != nil {
		c.CreatedAtMs = *v
	}
	if v := intPtr(t, "updated_at_ms"); v != nil {
		c.UpdatedAtMs = *v
	}
	return c
}

func threadToLua(th Thread) map[string]any {
	out := map[string]any{
		"id": th.ID, "channel_session_id": th.ChannelSessionID, "workspace_id": th.WorkspaceID,
		"created_at_ms": th.CreatedAtMs, "updated_at_ms": th.UpdatedAtMs, "metadata": th.Metadata,
	}
	set(out, "last_activity_at_ms", th.LastActivityAtMs)
	return out
}

func threadFromLua(t table) Thread {
	th := Thread{
		ID: str(t, "id"), ChannelSessionID: str(t, "channel_session_id"), WorkspaceID: str(t, "workspace_id"),
		LastActivityAtMs: intPtr(t, "last_activity_at_ms"), Metadata: metadataOf(t, "metadata"),
	}
	if v := intPtr(t, "created_at_ms"); v != nil {
		th.CreatedAtMs = *v
	}
	if v := intPtr(t, "updated_at_ms"); v != nil {
		th.UpdatedAtMs = *v
	}
	return th
}

func targetToLua(r ResolvedTarget) map[string]any {
	return map[string]any{
		"thread": threadToLua(r.Thread), "channel_session": sessionToLua(r.Session),
		"handle_is_unique": r.HandleIsUnique, "canonical_target": r.CanonicalTarget(), "display_target": r.DisplayTarget(),
	}
}

func inboxTargetToLua(t InboxTarget) map[string]any {
	out := map[string]any{
		"target": t.Target, "canonical_target": t.CanonicalTarget, "thread_id": t.ThreadID, "review": t.Review,
		"target_kind": t.TargetKind, "channel": t.Channel, "pending_count": t.PendingCount,
		"last_activity_at_ms": t.LastActivityAtMs,
	}
	set(out, "latest_message_id", t.LatestMessageID)
	if t.LatestSender != nil {
		out["latest_sender"] = senderToLua(t.LatestSender)
	}
	latest := t.LatestProviderTimeMs
	if latest == nil {
		latest = t.LatestReceivedAtMs
	}
	set(out, "latest_time_ms", latest)
	return out
}

func draftFromLua(t table) Draft {
	d := Draft{Target: str(t, "target"), Thread: actor.Thread(str(t, "thread_id")), Body: str(t, "body"),
		Attachments: attachmentsFromLua(t, "attachments"), ReplyTo: strPtr(t, "reply_to_message_id")}
	if v := intPtr(t, "created_at_ms"); v != nil {
		d.CreatedAtMs = *v
	}
	return d
}

func holdToLua(h *Hold) map[string]any {
	out := map[string]any{
		"target": h.Target, "messages": messagesToLua(h.Messages), "referenced_messages": messagesToLua(h.References),
		"newer_message_total": h.NewerTotal, "current_inbound_seq": h.CurrentSeq, "draft_replaced": h.DraftReplaced,
		"target_projections": h.Projection.lua(),
	}
	set(out, "snapshot_seq", h.SnapshotSeq)
	return out
}

func (p Projection) lua() map[string]any {
	out := make(map[string]any, len(p))
	for k, v := range p {
		out[k] = v
	}
	return out
}

// actorToLua is the string a Lua service carries an actor as, bcn.actor's
// "thread:<id>" or "agent:<id>".
func actorToLua(a actor.Actor) string {
	if _, ok := a.(actor.Agent); ok {
		return "agent:" + a.ID()
	}
	return "thread:" + a.ID()
}

func actorFromLua(v any) actor.Actor {
	s, _ := v.(string)
	if id, ok := strings.CutPrefix(s, "agent:"); ok {
		return actor.Agent(id)
	}
	if id, ok := strings.CutPrefix(s, "thread:"); ok {
		return actor.Thread(id)
	}
	return nil
}
