package messages

import (
	"slices"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
)

// Projection maps a canonical target to the form shown to readers.
type Projection map[string]string

// CheckResult is the result of draining unread messages for one or more threads.
type CheckResult struct {
	Messages            []Message
	SnapshotSeq         int64
	DeliveredThroughSeq int64
	References          []Message
	Projection          Projection
}

// ReadResult is a window of conversation messages along with its source thread.
type ReadResult struct {
	Thread      Thread
	Messages    []Message
	SnapshotSeq int64
	FirstSeq    *int64
	LastSeq     *int64
	HasBefore   bool
	References  []Message
	Projection  Projection
}

// UnreadSummary counts unread notifying messages and carries the latest of them.
type UnreadSummary struct {
	Total    int64
	Messages []Message
}

// InboxList is one page of inbox targets with pagination metadata.
type InboxList struct {
	Targets       []InboxTarget
	Total         int64
	Offset        int64
	HasMore       bool
	PendingReview int64
}

// Draft is an outbound message waiting for its target to be fresh.
type Draft struct {
	Target      string
	Thread      actor.Thread
	Body        string
	Attachments []Attachment
	ReplyTo     *string
	CreatedAtMs int64
}

// Hold reports newer inbound messages that arrived since the sender last observed the target.
type Hold struct {
	Target        string
	Messages      []Message
	References    []Message
	NewerTotal    int64
	SnapshotSeq   *int64
	CurrentSeq    int64
	DraftReplaced bool
	Projection    Projection
}

// Materialized holds either the pending outbound message to send or a freshness hold.
type Materialized struct {
	Session           ChannelSession
	Thread            Thread
	ReplyToProviderID *string
	Outbound          *Message
	Hold              *Hold
}

// CheckMessages drains the threads together, so none is read without arriving.
func (s *Store) CheckMessages(threads []actor.Thread, checkedAtMs int64) ([]CheckResult, error) {
	out := make([]CheckResult, 0, len(threads))
	for _, thread := range threads {
		r, err := s.checkOne(thread, checkedAtMs)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (s *Store) checkOne(thread actor.Thread, checkedAtMs int64) (CheckResult, error) {
	if _, ok, err := s.GetThread(thread); err != nil {
		return CheckResult{}, err
	} else if !ok {
		return CheckResult{}, codedf("SESSION_NOT_FOUND", "unknown thread: %s", thread)
	}
	cursor, ok, err := s.GetConsumerCursor(thread)
	if err != nil {
		return CheckResult{}, err
	}
	if !ok {
		cursor = ConsumerCursor{ThreadID: thread.ID()}
	}
	const limit = 100
	msgs, err := s.ListMessages(filter{thread: &thread, afterSeq: &cursor.DeliveredThroughSeq, direction: Inbound, notifyingOnly: true}, listOptions{limit: limit})
	if err != nil {
		return CheckResult{}, err
	}
	// A full page stops at its last message so the rest come in the next check.
	var latest int64
	if len(msgs) == limit {
		latest = msgs[len(msgs)-1].Seq
	} else if latest, err = s.LatestSeq(thread, Inbound, nil); err != nil {
		return CheckResult{}, err
	}
	refs, err := s.references(thread, msgs)
	if err != nil {
		return CheckResult{}, err
	}
	projection, err := s.project(msgs, refs)
	if err != nil {
		return CheckResult{}, err
	}
	cursor.DeliveredThroughSeq, cursor.LastCheckAtMs, cursor.UpdatedAtMs = latest, &checkedAtMs, checkedAtMs
	if err := s.SaveConsumerCursor(cursor); err != nil {
		return CheckResult{}, err
	}
	return CheckResult{msgs, latest, latest, refs, projection}, nil
}

// references resolves the earlier messages that msgs reply to; each must be in thread.
func (s *Store) references(thread actor.Thread, msgs []Message) ([]Message, error) {
	present := map[string]bool{}
	for _, m := range msgs {
		present[m.MessageID] = true
	}
	var refs []Message
	seen := map[string]bool{}
	for _, m := range msgs {
		if m.ReplyToMessageID == nil || present[*m.ReplyToMessageID] || seen[*m.ReplyToMessageID] {
			continue
		}
		seen[*m.ReplyToMessageID] = true
		ref, ok, err := s.ResolveMessage(&thread, *m.ReplyToMessageID, "", historyStates)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, codedf("INVALID_COMMAND", "reply reference does not resolve within the session")
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

// project resolves the display form of every target msgs and refs name, including the
// source target a system message points at.
func (s *Store) project(groups ...[]Message) (Projection, error) {
	var targets []string
	for _, msgs := range groups {
		for _, m := range msgs {
			targets = append(targets, m.Target)
			if source, ok := m.Metadata["system_message_source_target"].(string); ok {
				targets = append(targets, source)
			}
		}
	}
	slices.Sort(targets)
	projection := Projection{}
	for _, t := range slices.Compact(targets) {
		resolved, err := s.ResolveTarget(t)
		if err != nil {
			return nil, err
		}
		projection[t] = resolved.DisplayTarget()
	}
	return projection, nil
}

// ReadUnreadSummary counts and carries unread messages, for one thread or the agent.
func (s *Store) ReadUnreadSummary(thread *actor.Thread, limit int64) (UnreadSummary, error) {
	if limit < 0 {
		return UnreadSummary{}, codedf("INVALID_COMMAND", "unread limit must be non-negative")
	}
	if thread == nil {
		total, err := s.CountUnreadMessages()
		if err != nil || limit == 0 {
			return UnreadSummary{Total: total}, err
		}
		msgs, err := s.ListUnreadMessages(limit)
		return UnreadSummary{total, msgs}, err
	}
	cursor, _, err := s.GetConsumerCursor(*thread)
	if err != nil {
		return UnreadSummary{}, err
	}
	f := filter{thread: thread, afterSeq: &cursor.DeliveredThroughSeq, direction: Inbound, notifyingOnly: true}
	total, err := s.countMessages(f)
	if err != nil || limit == 0 {
		return UnreadSummary{Total: total}, err
	}
	msgs, err := s.ListMessages(f, listOptions{latest: true, limit: limit})
	return UnreadSummary{total, msgs}, err
}

// ReadHistory reads a conversation's latest messages, or those around an optional anchor message;
// conversations outside the requested review state are rejected unless review is empty.
func (s *Store) ReadHistory(rawTarget, around string, limit int64, review string) (ReadResult, error) {
	target, err := s.ResolveTarget(rawTarget)
	if err != nil {
		return ReadResult{}, err
	}
	if review != "" && target.Session.Review != review {
		return ReadResult{}, codedf("INVALID_COMMAND", "inbox target is not %s: %s", review, rawTarget)
	}
	thread := actor.Thread(target.Thread.ID)
	f := filter{thread: &thread, target: target.CanonicalTarget(), deliveryStates: historyStates}
	msgs, err := s.ListMessages(f, listOptions{around: around, latest: true, limit: limit})
	if err != nil {
		return ReadResult{}, err
	}
	oldest, err := s.ListMessages(f, listOptions{limit: 1})
	if err != nil {
		return ReadResult{}, err
	}
	refs, err := s.references(thread, msgs)
	if err != nil {
		return ReadResult{}, err
	}
	projection, err := s.project(msgs, refs)
	if err != nil {
		return ReadResult{}, err
	}
	latest, err := s.LatestSeq(thread, "", historyStates)
	if err != nil {
		return ReadResult{}, err
	}
	r := ReadResult{Thread: target.Thread, Messages: msgs, SnapshotSeq: latest, References: refs, Projection: projection}
	if len(msgs) > 0 {
		r.FirstSeq, r.LastSeq = &msgs[0].Seq, &msgs[len(msgs)-1].Seq
		r.HasBefore = msgs[0].Seq > oldest[0].Seq
	}
	return r, nil
}

// ReadInboxCatalog lists conversations the way a listing names them.
func (s *Store) ReadInboxCatalog(limit *int64, offset int64, review string, thread *actor.Thread, pendingOnly bool) (InboxList, error) {
	page, err := s.ListInboxTargets(limit, offset, review, thread, pendingOnly)
	if err != nil {
		return InboxList{}, err
	}
	for i, t := range page.Targets {
		resolved, err := s.ResolveTarget(t.Target)
		if err != nil {
			return InboxList{}, err
		}
		page.Targets[i].CanonicalTarget, page.Targets[i].Target = t.Target, resolved.DisplayTarget()
	}
	return InboxList{page.Targets, page.Total, page.Offset, page.Offset+int64(len(page.Targets)) < page.Total, page.PendingReview}, nil
}

func (s *Store) latestNotifyingSeq(thread actor.Thread) (int64, error) {
	msgs, err := s.ListMessages(filter{thread: &thread, direction: Inbound, notifyingOnly: true}, listOptions{latest: true, limit: 1})
	if err != nil || len(msgs) == 0 {
		return 0, err
	}
	return msgs[len(msgs)-1].Seq, nil
}

// CheckOutboundFreshness passes when no notifying message arrived after snapshot, and
// holds with the newer messages otherwise.
func (s *Store) CheckOutboundFreshness(thread actor.Thread, snapshot *int64, d Draft, replaced bool) (int64, *Hold, error) {
	if d.Thread != thread {
		return 0, nil, codedf("INVALID_COMMAND", "outbound draft target binding cannot change")
	}
	if _, ok, err := s.GetThread(thread); err != nil {
		return 0, nil, err
	} else if !ok {
		return 0, nil, codedf("SESSION_NOT_FOUND", "unknown thread: %s", thread)
	}
	current, err := s.latestNotifyingSeq(thread)
	if err != nil {
		return 0, nil, err
	}
	if current == 0 || (snapshot != nil && current <= *snapshot) {
		return current, nil, nil
	}
	f := filter{thread: &thread, afterSeq: snapshot, direction: Inbound, notifyingOnly: true}
	total, err := s.countMessages(f)
	if err != nil {
		return 0, nil, err
	}
	newer, err := s.ListMessages(f, listOptions{latest: true, limit: 20})
	if err != nil {
		return 0, nil, err
	}
	refs, err := s.references(thread, newer)
	if err != nil {
		return 0, nil, err
	}
	projection, err := s.project(newer, refs)
	if err != nil {
		return 0, nil, err
	}
	return current, &Hold{d.Target, newer, refs, total, snapshot, current, replaced, projection}, nil
}

// MaterializeOutbound returns a freshness hold when the target moved past expected,
// otherwise persists and returns the pending outbound message to send.
func (s *Store) MaterializeOutbound(thread actor.Thread, expected int64, d Draft, attemptedAtMs int64) (Materialized, error) {
	if d.Thread != thread {
		return Materialized{}, codedf("INVALID_COMMAND", "outbound draft target binding cannot change")
	}
	current, err := s.latestNotifyingSeq(thread)
	if err != nil {
		return Materialized{}, err
	}
	if current > expected {
		_, hold, err := s.CheckOutboundFreshness(thread, &expected, d, false)
		if err != nil {
			return Materialized{}, err
		}
		if hold == nil {
			return Materialized{}, errorf("target freshness recheck lost its stale boundary")
		}
		session, t, err := s.threadAndSession(thread)
		return Materialized{Session: session, Thread: t, Hold: hold}, err
	}
	target, err := s.ResolveTarget(d.Target)
	if err != nil {
		return Materialized{}, err
	}
	if actor.Thread(target.Thread.ID) != thread {
		return Materialized{}, codedf("INVALID_COMMAND", "outbound target alias binding cannot change")
	}
	session, t, err := s.threadAndSession(thread)
	if err != nil {
		return Materialized{}, err
	}
	// a reply the target cannot resolve is dropped on both sides
	var replyTo, replyProvider *string
	if d.ReplyTo != nil {
		reply, ok, err := s.ResolveMessage(&thread, *d.ReplyTo, "", historyStates)
		if err != nil {
			return Materialized{}, err
		}
		if ok && reply.Target == d.Target {
			replyTo, replyProvider = d.ReplyTo, reply.ProviderMessageID
		}
	}
	pending := DeliveryPending
	out := &Message{
		Direction: Outbound, MessageID: uuid.NewV7().String(), ThreadID: thread.ID(), ChannelSessionID: session.ID,
		Target: d.Target, Body: d.Body, Attachments: d.Attachments, MessageType: "text", TargetKind: session.TargetKind,
		DeliveryState: &pending, CreatedAtMs: &d.CreatedAtMs, AttemptedAtMs: &attemptedAtMs, ReplyToMessageID: replyTo,
		Metadata: map[string]any{},
	}
	return Materialized{Session: session, Thread: t, ReplyToProviderID: replyProvider, Outbound: out}, nil
}

func (s *Store) threadAndSession(thread actor.Thread) (ChannelSession, Thread, error) {
	t, ok, err := s.GetThread(thread)
	if err != nil {
		return ChannelSession{}, t, err
	}
	if !ok {
		return ChannelSession{}, t, codedf("SESSION_NOT_FOUND", "unknown thread: %s", thread)
	}
	session, ok, err := s.GetChannelSession(t.ChannelSessionID)
	if err != nil {
		return session, t, err
	}
	if !ok {
		return session, t, errorf("unknown channel session: %s", t.ChannelSessionID)
	}
	return session, t, nil
}
