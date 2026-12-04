package messages

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
)

// call is the shape every operation takes from Lua: (agent, agent_name, args...).
type call struct {
	store *Store
	args  []any
}

func (c call) str(i int) string {
	v, _ := c.arg(i).(string)
	return v
}

func (c call) strPtr(i int) *string {
	if v, ok := c.arg(i).(string); ok {
		return &v
	}
	return nil
}

func (c call) int(i int) int64 {
	switch v := c.arg(i).(type) {
	case int64:
		return v
	case float64:
		return int64(v)
	}
	return 0
}

func (c call) intPtr(i int) *int64 {
	switch v := c.arg(i).(type) {
	case int64:
		return &v
	case float64:
		n := int64(v)
		return &n
	}
	return nil
}

// thread is the conversation argument i names; any other actor reads as no thread.
func (c call) thread(i int) actor.Thread {
	t, _ := actorFromLua(c.arg(i)).(actor.Thread)
	return t
}

// scope returns the thread named by argument i, or nil for agent-wide scope.
func (c call) scope(i int) *actor.Thread {
	if t, ok := actorFromLua(c.arg(i)).(actor.Thread); ok {
		return &t
	}
	return nil
}

func (c call) table(i int) table {
	v, _ := c.arg(i).(table)
	return v
}

func (c call) arg(i int) any {
	if i >= len(c.args) {
		return nil
	}
	return c.args[i]
}

func op(tables db.Tables, name string, write bool, run func(c call) ([]any, error)) db.Op {
	return db.Op{Name: "messages." + name, Write: write, Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
		agent, _ := actorFromLua(argAt(args, 0)).(actor.Agent)
		agentName, _ := argAt(args, 1).(string)
		return run(call{NewStoreWithTables(ctx, q, d, tables, agent, agentName), args[min(2, len(args)):]})
	}}
}

func argAt(args []any, i int) any {
	if i >= len(args) {
		return nil
	}
	return args[i]
}

func found(v any, ok bool, err error) ([]any, error) {
	if err != nil || !ok {
		return []any{nil}, err
	}
	return []any{v}, nil
}

func threadList(list table) []actor.Thread {
	var out []actor.Thread
	for i := int64(1); ; i++ {
		t, ok := actorFromLua(list[i]).(actor.Thread)
		if !ok {
			return out
		}
		out = append(out, t)
	}
}

func stringsToLua(list []string) []any {
	out := make([]any, len(list))
	for i, v := range list {
		out[i] = v
	}
	return out
}

// Ops are the storage operations the agent services call as bcn.db.messages.<name>
// using the default unprefixed table names.
var Ops = OpsWithTables(db.DefaultTables())

// OpsWithTables returns the message storage operations bound to tables.
func OpsWithTables(tables db.Tables) []db.Op {
	tables = tables.Normalize()
	def := func(name string, write bool, run func(c call) ([]any, error)) db.Op {
		return op(tables, name, write, run)
	}
	return []db.Op{
		def("record_inbound", true, func(c call) ([]any, error) {
			r, err := c.store.RecordInbound(MessageFromLua(c.table(0)), c.int(1), c.str(2))
			if err != nil {
				return nil, err
			}
			return []any{map[string]any{
				"channel_session": sessionToLua(r.Session), "thread": threadToLua(r.Thread), "message": MessageToLua(r.Message),
				"channel_session_created": r.SessionCreated, "thread_created": r.ThreadCreated, "message_created": r.MessageCreated,
			}}, nil
		}),
		def("activate_pending_inbound", true, func(c call) ([]any, error) {
			return nil, c.store.ActivatePendingInbound(c.thread(0))
		}),
		def("check", true, func(c call) ([]any, error) {
			results, err := c.store.CheckMessages(threadList(c.table(0)), c.int(1))
			if err != nil {
				return nil, err
			}
			out := make([]any, len(results))
			for i, r := range results {
				out[i] = map[string]any{
					"messages": messagesToLua(r.Messages), "snapshot_seq": r.SnapshotSeq,
					"delivered_through_seq": r.DeliveredThroughSeq, "referenced_messages": messagesToLua(r.References),
					"target_projections": r.Projection.lua(),
				}
			}
			return []any{out}, nil
		}),
		def("unread_summary", false, func(c call) ([]any, error) {
			r, err := c.store.ReadUnreadSummary(c.scope(0), c.int(1))
			return []any{map[string]any{"total": r.Total, "messages": messagesToLua(r.Messages)}}, err
		}),
		def("read_history", false, func(c call) ([]any, error) {
			r, err := c.store.ReadHistory(c.str(0), c.str(1), c.int(2), c.str(3))
			if err != nil {
				return nil, err
			}
			out := map[string]any{
				"thread": threadToLua(r.Thread), "messages": messagesToLua(r.Messages), "snapshot_seq": r.SnapshotSeq,
				"has_before": r.HasBefore, "referenced_messages": messagesToLua(r.References), "target_projections": r.Projection.lua(),
			}
			set(out, "first_seq", r.FirstSeq)
			set(out, "last_seq", r.LastSeq)
			return []any{out}, nil
		}),
		def("inbox_catalog", false, func(c call) ([]any, error) {
			r, err := c.store.ReadInboxCatalog(c.intPtr(0), c.int(1), c.str(2), c.scope(3), c.arg(4) == true)
			if err != nil {
				return nil, err
			}
			targets := make([]any, len(r.Targets))
			for i, t := range r.Targets {
				targets[i] = inboxTargetToLua(t)
			}
			return []any{map[string]any{"targets": targets, "total": r.Total, "shown": int64(len(r.Targets)),
				"offset": r.Offset, "has_more": r.HasMore, "pending_review": r.PendingReview}}, nil
		}),
		def("resolve_targets", false, func(c call) ([]any, error) {
			targets, err := c.store.ResolveTargets(c.str(0))
			if errors.Is(err, ErrTargetNotFound) {
				return []any{[]any{}}, nil
			}
			if err != nil {
				return nil, err
			}
			out := make([]any, len(targets))
			for i, t := range targets {
				out[i] = targetToLua(t)
			}
			return []any{out}, nil
		}),
		def("resolve_target", false, func(c call) ([]any, error) {
			target, err := c.store.ResolveTarget(c.str(0))
			if err != nil {
				return nil, err
			}
			return []any{targetToLua(target)}, nil
		}),
		def("check_freshness", true, func(c call) ([]any, error) {
			current, hold, err := c.store.CheckOutboundFreshness(c.thread(0), c.strPtr(1), draftFromLua(c.table(2)), c.arg(3) == true)
			if err != nil || hold == nil {
				return []any{current, nil}, err
			}
			return []any{current, holdToLua(hold)}, nil
		}),
		def("materialize", true, func(c call) ([]any, error) {
			r, err := c.store.MaterializeOutbound(c.thread(0), c.str(1), draftFromLua(c.table(2)), c.int(3))
			if err != nil {
				return nil, err
			}
			out := map[string]any{"channel_session": sessionToLua(r.Session), "thread": threadToLua(r.Thread)}
			set(out, "reply_to_provider_message_id", r.ReplyToProviderID)
			if r.Hold != nil {
				out["hold"] = holdToLua(r.Hold)
			} else {
				out["outbound"] = MessageToLua(*r.Outbound)
			}
			return []any{out}, nil
		}),
		def("save_message", true, func(c call) ([]any, error) {
			m, err := c.store.SaveMessage(MessageFromLua(c.table(0)))
			if err != nil {
				return nil, err
			}
			return []any{MessageToLua(m)}, nil
		}),
		def("search", false, func(c call) ([]any, error) {
			t := c.table(0)
			r := SearchRequest{Query: str(t, "query"), RawTarget: strPtr(t, "raw_target"), Sender: strPtr(t, "sender"),
				AfterMs: intPtr(t, "after_ms"), BeforeMs: intPtr(t, "before_ms"), Sort: str(t, "sort"), Limit: 20}
			if v := intPtr(t, "limit"); v != nil {
				r.Limit = *v
			}
			if v := intPtr(t, "offset"); v != nil {
				r.Offset = *v
			}
			if r.Sort == "" {
				r.Sort = "time"
			}
			scope := c.scope(1)
			store := c.store
			searchCtx := store.ctx
			if budget := floatPtr(t, "query_budget"); budget != nil && *budget > 0 {
				ms := math.Ceil(*budget * 1000)
				if math.IsInf(ms, 0) || ms > float64(math.MaxInt64/int64(time.Millisecond)) {
					return nil, codedf("INVALID_ARGUMENT", "search query_budget out of range")
				}
				dur := time.Duration(ms) * time.Millisecond
				bounded, stop, err := db.WithTimeout(store.ctx, dur)
				if err != nil {
					return nil, err
				}
				defer stop()
				searchCtx = bounded
				store = NewStoreWithTables(bounded, store.q, store.d, store.t, store.agent, store.name)
			}
			res, err := store.SearchMessages(r, scope, c.str(2))
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) ||
					errors.Is(searchCtx.Err(), context.DeadlineExceeded) ||
					errors.Is(context.Cause(searchCtx), context.DeadlineExceeded) {
					msg := "Search exceeded its execution budget; narrow the keywords or time range"
					if scope == nil && r.RawTarget == nil {
						msg += ", or specify a target"
					}
					return nil, codedf("SEARCH_TIMEOUT", "%s", msg)
				}
				return nil, err
			}
			hits := make([]any, len(res.Hits))
			for i, h := range res.Hits {
				parts := HighlightParts(h.Snippet, res.Query)
				luaParts := make([]any, len(parts))
				for j, p := range parts {
					luaParts[j] = []any{p.Text, p.Matched}
				}
				hit := map[string]any{"message_id": h.MessageID, "thread_id": h.ThreadID, "target": h.Target,
					"canonical_target": h.CanonicalTarget, "channel": h.Channel, "target_kind": h.TargetKind,
					"direction": h.Direction, "sender_kind": h.SenderKind, "at_ms": h.AtMs, "body": h.Body,
					"snippet": h.Snippet, "parts": luaParts}
				if h.Sender != nil {
					hit["sender"] = senderToLua(h.Sender)
				}
				hits[i] = hit
			}
			out := map[string]any{"query": res.Query, "sort": res.Sort, "messages": hits, "offset": res.Offset,
				"has_more": res.HasMore, "shown": int64(len(hits))}
			set(out, "next_offset", res.NextOffset)
			return []any{out}, nil
		}),
		def("find_known_sender", false, func(c call) ([]any, error) {
			k, ok, err := c.store.FindKnownSender(c.str(0))
			if err != nil || !ok {
				return []any{nil}, err
			}
			out := map[string]any{"sender": senderToLua(&k.Sender), "channel": k.Channel, "sender_kind": k.SenderKind}
			set(out, "channel_identity", k.ChannelIdentity)
			return []any{out}, nil
		}),
		def("update_attachments", true, func(c call) ([]any, error) {
			items := list(table{"attachments": c.table(1)}, "attachments")
			atts := make([]Attachment, len(items))
			for i, item := range items {
				atts[i] = attachmentFromLua(item)
			}
			return nil, c.store.UpdateInboundAttachments(c.str(0), atts)
		}),
		def("ready_attachment_paths", false, func(c call) ([]any, error) {
			paths, err := c.store.ListReadyAttachmentPaths()
			return []any{stringsToLua(paths)}, err
		}),
		def("unread_owners", false, func(c call) ([]any, error) {
			var agent *actor.Agent
			if c.store.agent != "" {
				agent = &c.store.agent
			}
			owners, err := ListUnreadOwners(c.store, agent)
			if err != nil {
				return nil, err
			}
			out := make([]any, len(owners))
			for i, o := range owners {
				out[i] = map[string]any{"agent": actorToLua(o.Agent), "trigger_message": MessageToLua(o.Trigger)}
			}
			return []any{out}, nil
		}),
		def("thread_ids", false, func(c call) ([]any, error) {
			threads, err := c.store.ListThreadIDs(c.scope(0))
			out := make([]any, len(threads))
			for i, t := range threads {
				out[i] = actorToLua(t)
			}
			return []any{out}, err
		}),
		def("get_thread", false, func(c call) ([]any, error) {
			t, ok, err := c.store.GetThread(c.thread(0))
			return found(threadToLua(t), ok, err)
		}),
		def("find_thread", false, func(c call) ([]any, error) {
			t, ok, err := c.store.FindThread(c.str(0))
			return found(threadToLua(t), ok, err)
		}),
		def("save_thread", true, func(c call) ([]any, error) {
			return nil, c.store.SaveThread(threadFromLua(c.table(0)))
		}),
		def("has_inbound", false, func(c call) ([]any, error) {
			ok, err := c.store.HasInbound(c.thread(0), c.str(1))
			return []any{ok}, err
		}),
		def("get_channel_session", false, func(c call) ([]any, error) {
			s, ok, err := c.store.GetChannelSession(c.str(0))
			return found(sessionToLua(s), ok, err)
		}),
		def("find_channel_session", false, func(c call) ([]any, error) {
			s, ok, err := c.store.FindChannelSession(c.str(0), c.strPtr(1), c.str(2))
			return found(sessionToLua(s), ok, err)
		}),
		def("save_channel_session", true, func(c call) ([]any, error) {
			return nil, c.store.SaveChannelSession(sessionFromLua(c.table(0)))
		}),
		def("get_message", false, func(c call) ([]any, error) {
			m, ok, err := c.store.GetMessage(c.str(0), c.str(1))
			return found(MessageToLua(m), ok, err)
		}),
		def("resolve_message", false, func(c call) ([]any, error) {
			var states []string
			if c.arg(3) == true {
				states = historyStates
			}
			m, ok, err := c.store.ResolveMessage(c.scope(0), c.str(1), c.str(2), states)
			return found(MessageToLua(m), ok, err)
		}),
		def("find_message", false, func(c call) ([]any, error) {
			m, ok, err := c.store.FindMessage(c.str(0), c.str(1), c.str(2), c.strPtr(3), c.str(4))
			return found(MessageToLua(m), ok, err)
		}),
		def("sessions_without_identity", false, func(c call) ([]any, error) {
			sessions, err := c.store.ListChannelSessionsWithoutIdentity(c.str(0))
			out := make([]any, len(sessions))
			for i, s := range sessions {
				out[i] = sessionToLua(s)
			}
			return []any{out}, err
		}),
		def("review_contact", true, func(c call) ([]any, error) {
			session, previous, err := c.store.ReviewContact(c.thread(0), c.str(1), c.int(2))
			if err != nil {
				return nil, err
			}
			return []any{sessionToLua(session), previous}, nil
		}),
		def("get_setting", false, func(c call) ([]any, error) {
			v, err := c.store.GetSetting(c.str(0))
			if err != nil || v == nil {
				return []any{nil}, err
			}
			return []any{*v}, nil
		}),
		def("set_setting", true, func(c call) ([]any, error) {
			return nil, c.store.SetSetting(c.str(0), c.str(1), c.int(2))
		}),
		def("backfill_channel_identity", true, func(c call) ([]any, error) {
			return nil, c.store.BackfillChannelIdentity(c.str(0), c.str(1), c.str(2))
		}),
		def("get_consumer_cursor", false, func(c call) ([]any, error) {
			cursor, ok, err := c.store.GetConsumerCursor(c.thread(0))
			if err != nil || !ok {
				return []any{nil}, err
			}
			out := map[string]any{
				"thread_id":             cursor.ThreadID,
				"delivered_through_seq": cursor.DeliveredThroughSeq,
				"updated_at_ms":         cursor.UpdatedAtMs,
			}
			set(out, "last_check_at_ms", cursor.LastCheckAtMs)
			set(out, "last_read_at_ms", cursor.LastReadAtMs)
			return []any{out}, nil
		}),
		def("has_runtime_attempt", false, func(c call) ([]any, error) {
			ok, err := c.store.HasRuntimeAttempt(c.str(0))
			return []any{ok}, err
		}),
		def("record_runtime_attempt", true, func(c call) ([]any, error) {
			return nil, c.store.RecordRuntimeAttempt(c.str(0), c.str(1), c.str(2), c.int(3))
		}),
	}
}
