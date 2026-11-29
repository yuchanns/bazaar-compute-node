package reminder

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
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
	logger          *slog.Logger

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
		logger: slog.Default(),
		pokeCh: make(chan struct{}, 1),
	}
	if store != nil {
		store.SetPoke(s.Poke)
	}
	return s
}

// SetLogger overrides the logger used by Scheduler for failure diagnostics.
func (s *Scheduler) SetLogger(l *slog.Logger) {
	if l == nil {
		return
	}
	s.mu.Lock()
	s.logger = l
	s.mu.Unlock()
}

func (s *Scheduler) log() *slog.Logger {
	s.mu.Lock()
	l := s.logger
	s.mu.Unlock()
	if l != nil {
		return l
	}
	return slog.Default()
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

	failStart := func(err error) error {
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

	if s.wheel != nil {
		if err := s.wheel.Start(); err != nil {
			return failStart(err)
		}
	}

	// Recover persisted unread notifications (e.g., reminders committed before a prior crash/restart
	// before their wake callback ran), matching 0.3 ReminderScheduler._publish_pending_recovery,
	// then materialize overdue reminders immediately before entering the background loop.
	// 0.3 parity (F22 / scheduler.py:167-169,275-278): propagate startup recovery/materialization failures
	// (only ignoring ErrRouteRequired when multi-tenant mode has no RouteEnumerator yet).
	if err := s.recoverPendingNotifications(runCtx); err != nil && !errors.Is(err, storage.ErrRouteRequired) {
		return failStart(err)
	}
	if err := s.MaterializeDue(runCtx); err != nil && !errors.Is(err, storage.ErrRouteRequired) {
		return failStart(err)
	}

	go s.loop(runCtx, done)
	return nil
}

func (s *Scheduler) recoverPendingNotifications(ctx context.Context) error {
	if s.wake == nil || s.store == nil || s.store.convStore == nil {
		return nil
	}
	ctxs, hasEnum, err := s.routeContexts(ctx)
	if err != nil {
		return err
	}
	for _, rctx := range ctxs {
		owners, err := s.store.convStore.ListUnreadOwners(rctx, "")
		if err != nil {
			if errors.Is(err, storage.ErrRouteRequired) && !hasEnum {
				return err
			}
			return err
		}
		for _, owner := range owners {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.wake(rctx, owner.AgentID, owner.ConversationID, owner.TriggerMessage)
		}
	}
	return nil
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
			s.log().Error("reminder scheduler cycle failed during due materialization",
				slog.String("source", "reminder.scheduler"),
				slog.String("error", err.Error()),
			)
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
			s.log().Error("reminder scheduler cycle failed during frontier lookup",
				slog.String("source", "reminder.scheduler"),
				slog.String("error", err.Error()),
			)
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
		// Match 0.3 scheduler.py:287-305 (R5): keep draining full batches even if a batch
		// consisted solely of auto-canceled unusable reminders (len(fired) == 0).
		if len(due) < dueBatchSize {
			return nil
		}
	}
}

func (s *Scheduler) materializeOne(ctx context.Context, snap Reminder) (*conversation.Message, bool, error) {
	var (
		sysMsg         *conversation.Message
		updated        Reminder
		scheduledForMs int64
		anchor         *conversation.Message
		conv           *conversation.Conversation
		canceledItem   *Reminder
		cancelReason   string
		cancelCause    error
		firedOK        bool
	)

	err := func() error {
		unlock := s.store.lockConv(snap.ConversationID)
		defer unlock()

		db, err := s.store.db(ctx)
		if err != nil {
			return err
		}
		cur, err := s.store.getByID(ctx, db, snap.AgentID, snap.ConversationID, snap.ID)
		if err != nil || cur == nil {
			return err
		}
		if cur.Status != StatusScheduled || cur.Revision != snap.Revision || cur.FireAt != snap.FireAt || cur.FireAt <= 0 {
			return nil
		}
		scheduledForMs = cur.FireAt
		firedAtMs := s.store.nowMs()
		if firedAtMs < scheduledForMs {
			return nil
		}
		// Match 0.3 models/reminder.py:9-11 (F21): reject backwards transition time.
		if firedAtMs < cur.UpdatedAt {
			return errors.New("reminder transition time cannot move backwards")
		}

		var nextFireAtMs int64
		if cur.RepeatRule != "" {
			nextFireAtMs, err = NextRecurrenceMs(scheduledForMs, cur.RepeatRule, cur.Timezone)
			if err != nil {
				retired, cerr := s.cancelUnusableLocked(ctx, db, *cur, firedAtMs)
				if cerr != nil {
					return cerr
				}
				canceledItem = retired
				cancelReason = "reminder recurrence is invalid"
				cancelCause = err
				return nil
			}
		}

		// Verify anchor message & conversation still exist and belong to the reminder's conversation
		// (0.3 scheduler.py:366-380, R3).
		anchor, err = s.store.convStore.GetMessage(ctx, cur.AgentID, cur.AnchorMessageID)
		if err != nil {
			return err
		}
		conv, err = s.store.convStore.GetConversation(ctx, cur.AgentID, cur.ConversationID)
		if err != nil {
			return err
		}
		if anchor == nil || anchor.IsOutbound || anchor.ConversationID != cur.ConversationID || conv == nil {
			retired, cerr := s.cancelUnusableLocked(ctx, db, *cur, firedAtMs)
			if cerr != nil {
				return cerr
			}
			canceledItem = retired
			cancelReason = "reminder anchor is missing"
			return nil
		}

		displayTarget := conv.Target
		if proj, derr := s.store.convStore.DisplayTargetFor(ctx, *conv); derr == nil && proj != "" {
			displayTarget = proj
		}

		updated = *cur
		updated.Revision = cur.Revision + 1
		updated.LastOccurrenceNo = cur.LastOccurrenceNo + 1
		updated.FiredAt = firedAtMs
		updated.UpdatedAt = firedAtMs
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
		msg, err := s.store.convStore.RecordSystemMessageWithTx(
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
				return nil
			}
			return err
		}
		msg.Target = displayTarget
		sysMsg = msg
		firedOK = true
		return nil
	}()
	if err != nil {
		return nil, false, err
	}
	if canceledItem != nil {
		s.store.publishAudit(ctx, "reminder.canceled", *canceledItem, auditExtra{
			state:        "failed",
			errorKind:    "internal",
			errorMessage: cancelReason,
		})
		attrs := []any{
			slog.String("source", "reminder.scheduler"),
			slog.String("agent_id", canceledItem.AgentID),
			slog.String("owner_thread_id", canceledItem.ConversationID),
			slog.String("reminder_id", canceledItem.ID),
			slog.String("anchor_message_id", canceledItem.AnchorMessageID),
		}
		if cancelCause != nil {
			attrs = append(attrs, slog.String("error", cancelCause.Error()))
		}
		s.log().Error(cancelReason+"; reminder canceled", attrs...)
		return nil, false, nil
	}
	if !firedOK {
		return nil, false, nil
	}
	s.store.publishAudit(ctx, "reminder.fired", updated, auditExtra{
		state:          "completed",
		anchor:         anchor,
		conv:           conv,
		scheduledForMs: scheduledForMs,
		messageID:      sysMsg.ID,
	})
	return sysMsg, true, nil
}

func (s *Scheduler) cancelUnusableLocked(ctx context.Context, db *storage.DB, cur Reminder, atMs int64) (*Reminder, error) {
	if atMs < cur.UpdatedAt {
		return nil, errors.New("reminder transition time cannot move backwards")
	}
	canceled := cur
	canceled.Status = StatusCanceled
	canceled.FireAt = 0
	canceled.CanceledAt = atMs
	canceled.Revision = cur.Revision + 1
	canceled.UpdatedAt = atMs
	if err := s.store.commitTransition(ctx, db, cur.Revision, canceled); err != nil {
		var cmdErr *conversation.CommandError
		if errors.As(err, &cmdErr) && cmdErr.Code == "REMINDER_CONFLICT" {
			return nil, nil
		}
		return nil, err
	}
	return &canceled, nil
}
