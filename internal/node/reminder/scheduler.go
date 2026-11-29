package reminder

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

const (
	wallClockRecheck = 60 * time.Second
	cycleRetryDelay  = 5 * time.Second
	dueBatchSize     = 100
)

// WakeFunc notifies the orchestrator when a reminder fires and persists its system message.
type WakeFunc func(ctx context.Context, agentID, convID string, msg conversation.Message)

// RouteEnumerator lists active multi-tenant route metadata maps for background reminder scans.
type RouteEnumerator func(ctx context.Context) ([]map[string]string, error)

// Scheduler materializes due durable reminders using one global frontier timer on timerwheel.Wheel
// (mirroring 0.3 ReminderScheduler).
type Scheduler struct {
	store           *Store
	wheel           *timerwheel.Wheel
	wake            WakeFunc
	routeEnumerator RouteEnumerator

	mu       sync.Mutex
	running  bool
	stopping bool
	cancel   context.CancelFunc
	doneCh   chan struct{}
	pokeCh   chan struct{}
}

// NewScheduler creates a frontier Reminder Scheduler bound to store and wheel.
func NewScheduler(store *Store, wheel *timerwheel.Wheel, wake WakeFunc) *Scheduler {
	s := &Scheduler{
		store:  store,
		wheel:  wheel,
		wake:   wake,
		pokeCh: make(chan struct{}, 1),
	}
	if store != nil {
		store.SetPoke(s.Poke)
	}
	return s
}

// SetRouteEnumerator configures an optional multi-tenant route enumerator used during startup
// recovery, due materialization, and frontier computation.
func (s *Scheduler) SetRouteEnumerator(fn RouteEnumerator) {
	s.mu.Lock()
	s.routeEnumerator = fn
	s.mu.Unlock()
}

func (s *Scheduler) routeContexts(ctx context.Context) ([]context.Context, bool, error) {
	s.mu.Lock()
	enum := s.routeEnumerator
	s.mu.Unlock()
	if enum == nil {
		return []context.Context{ctx}, false, nil
	}
	routes, err := enum(ctx)
	if err != nil {
		return nil, true, err
	}
	out := make([]context.Context, 0, len(routes))
	for _, meta := range routes {
		out = append(out, storage.WithRouteMeta(ctx, meta))
	}
	return out, true, nil
}

// Poke wakes the frontier wait loop immediately after a reminder is scheduled, snoozed, updated, or canceled.
func (s *Scheduler) Poke() {
	select {
	case s.pokeCh <- struct{}{}:
	default:
	}
}

// Start runs initial overdue materialization and starts the background frontier loop.
func (s *Scheduler) Start(ctx context.Context) error {
	var (
		runCtx context.Context
		cancel context.CancelFunc
		done   chan struct{}
	)
	for {
		s.mu.Lock()
		if s.running {
			if !s.stopping {
				s.mu.Unlock()
				return nil
			}
			prevDone := s.doneCh
			s.mu.Unlock()
			if prevDone != nil {
				select {
				case <-prevDone:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			continue
		}
		runCtx, cancel = context.WithCancel(ctx)
		done = make(chan struct{})
		s.cancel = cancel
		s.doneCh = done
		s.running = true
		s.stopping = false
		s.mu.Unlock()
		break
	}

	if s.wheel != nil {
		if err := s.wheel.Start(); err != nil {
			cancel()
			s.mu.Lock()
			if s.doneCh == done {
				s.doneCh = nil
				s.cancel = nil
				s.running = false
				s.stopping = false
			}
			s.mu.Unlock()
			close(done)
			return err
		}
	}

	// Recover persisted unread notifications (e.g., reminders committed before a prior crash/restart
	// before their wake callback ran), matching 0.3 ReminderScheduler._publish_pending_recovery,
	// then materialize overdue reminders immediately before entering the background loop.
	s.recoverPendingNotifications(runCtx)
	_ = s.MaterializeDue(runCtx)

	go s.loop(runCtx, done)
	return nil
}

func (s *Scheduler) recoverPendingNotifications(ctx context.Context) {
	if s.wake == nil || s.store == nil || s.store.convStore == nil {
		return
	}
	ctxs, _, err := s.routeContexts(ctx)
	if err != nil {
		return
	}
	for _, rctx := range ctxs {
		owners, err := s.store.convStore.ListUnreadOwners(rctx, "")
		if err != nil {
			continue
		}
		for _, owner := range owners {
			if ctx.Err() != nil {
				return
			}
			s.wake(rctx, owner.AgentID, owner.ConversationID, owner.TriggerMessage)
		}
	}
}

// Stop cancels the frontier loop and waits for it to exit cleanly.
func (s *Scheduler) Stop() {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	s.stopping = true
	cancel := s.cancel
	done := s.doneCh
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	s.Poke()
	if done != nil {
		<-done
	}
}

func (s *Scheduler) loop(ctx context.Context, done chan struct{}) {
	defer func() {
		s.mu.Lock()
		if s.doneCh == done {
			s.doneCh = nil
			s.cancel = nil
			s.running = false
			s.stopping = false
		}
		s.mu.Unlock()
		close(done)
	}()

	for {
		if ctx.Err() != nil {
			return
		}
		if err := s.MaterializeDue(ctx); err != nil {
			if errors.Is(err, storage.ErrRouteRequired) {
				s.sleepOrPoke(ctx, wallClockRecheck)
				continue
			}
			s.sleepOrPoke(ctx, cycleRetryDelay)
			continue
		}
		if ctx.Err() != nil {
			return
		}
		frontierAt, hasRoutes, err := s.earliestFrontier(ctx)
		if err != nil {
			if errors.Is(err, storage.ErrRouteRequired) {
				s.sleepOrPoke(ctx, wallClockRecheck)
				continue
			}
			s.sleepOrPoke(ctx, cycleRetryDelay)
			continue
		}
		if frontierAt <= 0 {
			if hasRoutes {
				// Periodically re-enumerate dynamically added routes in addition to immediate Poke wakeups.
				s.sleepOrPoke(ctx, wallClockRecheck)
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-s.pokeCh:
				continue
			}
		}
		remainingMs := frontierAt - s.store.nowMs()
		if remainingMs <= 0 {
			continue
		}
		s.sleepOrPoke(ctx, clampWaitDelay(remainingMs))
	}
}

func (s *Scheduler) earliestFrontier(ctx context.Context) (int64, bool, error) {
	ctxs, hasEnum, err := s.routeContexts(ctx)
	if err != nil {
		return 0, hasEnum, err
	}
	var earliest int64
	var firstErr error
	for _, rctx := range ctxs {
		frontier, err := s.store.nextScheduled(rctx)
		if err != nil {
			if errors.Is(err, storage.ErrRouteRequired) && !hasEnum {
				return 0, false, err
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if frontier != nil && frontier.FireAt > 0 {
			if earliest == 0 || frontier.FireAt < earliest {
				earliest = frontier.FireAt
			}
		}
	}
	if earliest == 0 && firstErr != nil {
		return 0, hasEnum, firstErr
	}
	return earliest, hasEnum, nil
}

// clampWaitDelay applies the wall-clock recheck cap in milliseconds BEFORE converting to
// time.Duration (nanoseconds) so far-future timestamps (e.g. year 2400) never overflow int64.
func clampWaitDelay(remainingMs int64) time.Duration {
	if remainingMs <= 0 {
		return 0
	}
	const capMs = int64(wallClockRecheck / time.Millisecond)
	if remainingMs > capMs {
		remainingMs = capMs
	}
	return time.Duration(remainingMs) * time.Millisecond
}

func (s *Scheduler) sleepOrPoke(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	if s.wheel != nil {
		if tm, err := s.wheel.Create(d); err == nil {
			defer tm.Cancel()
			select {
			case <-ctx.Done():
			case <-s.pokeCh:
			case <-tm.Done():
			}
			return
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-s.pokeCh:
	case <-t.C:
	}
}

// MaterializeDue fires all reminders currently due (<= nowMs) in bounded batches and notifies wake.
func (s *Scheduler) MaterializeDue(ctx context.Context) error {
	ctxs, hasEnum, err := s.routeContexts(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	for _, rctx := range ctxs {
		if err := s.materializeDueForContext(rctx); err != nil {
			if errors.Is(err, storage.ErrRouteRequired) && !hasEnum {
				return err
			}
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (s *Scheduler) materializeDueForContext(ctx context.Context) error {
	type firedEvent struct {
		agentID string
		convID  string
		msg     conversation.Message
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		nowMs := s.store.nowMs()
		due, err := s.store.listDue(ctx, nowMs, dueBatchSize)
		if err != nil {
			return err
		}
		if len(due) == 0 {
			return nil
		}
		var fired []firedEvent
		var firstErr error
		for _, snap := range due {
			msg, ok, ferr := s.materializeOne(ctx, snap)
			if ferr != nil {
				firstErr = ferr
				break
			}
			if ok {
				fired = append(fired, firedEvent{
					agentID: snap.AgentID,
					convID:  snap.ConversationID,
					msg:     *msg,
				})
			}
		}
		// Wake every committed fire even if a later reminder failed (0.3 scheduler.py:296-304).
		slices.SortFunc(fired, func(a, b firedEvent) int {
			if c := cmp.Compare(a.agentID, b.agentID); c != 0 {
				return c
			}
			if c := cmp.Compare(a.convID, b.convID); c != 0 {
				return c
			}
			return cmp.Compare(a.msg.Seq, b.msg.Seq)
		})
		if s.wake != nil {
			for _, ev := range fired {
				s.wake(ctx, ev.agentID, ev.convID, ev.msg)
			}
		}
		if firstErr != nil {
			return firstErr
		}
		if len(due) < dueBatchSize || len(fired) == 0 {
			return nil
		}
	}
}

func (s *Scheduler) materializeOne(ctx context.Context, snap Reminder) (*conversation.Message, bool, error) {
	unlock := s.store.lockConv(snap.ConversationID)
	defer unlock()

	db, err := s.store.db(ctx)
	if err != nil {
		return nil, false, err
	}
	cur, err := s.store.getByID(ctx, db, snap.AgentID, snap.ConversationID, snap.ID)
	if err != nil || cur == nil {
		return nil, false, err
	}
	if cur.Status != StatusScheduled || cur.Revision != snap.Revision || cur.FireAt != snap.FireAt || cur.FireAt <= 0 {
		return nil, false, nil
	}
	scheduledForMs := cur.FireAt
	firedAtMs := s.store.nowMs()
	if firedAtMs < scheduledForMs {
		return nil, false, nil
	}

	var nextFireAtMs int64
	if cur.RepeatRule != "" {
		nextFireAtMs, err = NextRecurrenceMs(scheduledForMs, cur.RepeatRule, cur.Timezone)
		if err != nil {
			_ = s.cancelUnusable(ctx, db, *cur, firedAtMs)
			return nil, false, nil
		}
	}

	// Verify anchor message & conversation still exist (auto-cancel unusable reminder if missing).
	anchor, err := s.store.convStore.GetMessage(ctx, cur.AgentID, cur.AnchorMessageID)
	if err != nil {
		return nil, false, err
	}
	conv, err := s.store.convStore.GetConversation(ctx, cur.AgentID, cur.ConversationID)
	if err != nil {
		return nil, false, err
	}
	if anchor == nil || anchor.IsOutbound || conv == nil {
		_ = s.cancelUnusable(ctx, db, *cur, firedAtMs)
		return nil, false, nil
	}

	displayTarget := conv.Target
	if proj, derr := s.store.convStore.DisplayTargetFor(ctx, *conv); derr == nil && proj != "" {
		displayTarget = proj
	}

	updated := *cur
	updated.Revision = cur.Revision + 1
	updated.LastOccurrenceNo = cur.LastOccurrenceNo + 1
	updated.FiredAt = firedAtMs
	updated.UpdatedAt = max(firedAtMs, cur.UpdatedAt)
	if cur.RepeatRule == "" {
		updated.Status = StatusFired
		updated.FireAt = 0
	} else {
		updated.Status = StatusScheduled
		updated.FireAt = nextFireAtMs
	}

	// Commit the reminder state transition and its notifying system message inside ONE atomic
	// SQL transaction so an error or crash can never advance/fire a reminder without persisting
	// its notification (nor persist an orphan notification without advancing the reminder).
	body := RenderFireBody(updated, displayTarget, nextFireAtMs)
	sysMsg, err := s.store.convStore.RecordSystemMessageWithTx(
		ctx,
		cur.AgentID,
		cur.ConversationID,
		body,
		map[string]any{
			"system_message_kind": "reminder",
			"reminder_id":         cur.ID,
		},
		func(txDB *storage.DB, tx *sql.Tx) error {
			return s.store.commitTransitionTx(ctx, txDB, tx, cur.Revision, updated)
		},
	)
	if err != nil {
		var cmdErr *conversation.CommandError
		if errors.As(err, &cmdErr) && cmdErr.Code == "REMINDER_CONFLICT" {
			return nil, false, nil
		}
		return nil, false, err
	}
	sysMsg.Target = displayTarget
	s.store.publishAudit(ctx, "reminder.fired", updated)
	return sysMsg, true, nil
}

func (s *Scheduler) cancelUnusable(ctx context.Context, db *storage.DB, cur Reminder, atMs int64) error {
	canceled := cur
	canceled.Status = StatusCanceled
	canceled.FireAt = 0
	canceled.CanceledAt = atMs
	canceled.Revision = cur.Revision + 1
	canceled.UpdatedAt = max(atMs, cur.UpdatedAt)
	return s.store.commitTransition(ctx, db, cur.Revision, canceled)
}
