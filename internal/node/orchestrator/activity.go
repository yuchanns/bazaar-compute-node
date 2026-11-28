package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// UsageSummary aggregates today's token and cost usage for an agent.
type UsageSummary struct {
	Input   int64    `json:"input"`
	Output  int64    `json:"output"`
	Cached  int64    `json:"cached"`
	CostUSD *float64 `json:"costUsd,omitempty"`
}

func (u UsageSummary) since(earlier UsageSummary) UsageSummary {
	var cost *float64
	if u.CostUSD != nil {
		prev := 0.0
		if earlier.CostUSD != nil {
			prev = *earlier.CostUSD
		}
		cost = new(max(0.0, *u.CostUSD-prev))
	}
	return UsageSummary{
		Input:   max(int64(0), u.Input-earlier.Input),
		Output:  max(int64(0), u.Output-earlier.Output),
		Cached:  max(int64(0), u.Cached-earlier.Cached),
		CostUSD: cost,
	}
}

func (u UsageSummary) plus(other UsageSummary) UsageSummary {
	var cost *float64
	if u.CostUSD != nil || other.CostUSD != nil {
		a, b := 0.0, 0.0
		if u.CostUSD != nil {
			a = *u.CostUSD
		}
		if other.CostUSD != nil {
			b = *other.CostUSD
		}
		cost = new(a + b)
	}
	return UsageSummary{
		Input:   u.Input + other.Input,
		Output:  u.Output + other.Output,
		Cached:  u.Cached + other.Cached,
		CostUSD: cost,
	}
}

// WorkingStatus reports the earliest active turn on an agent.
type WorkingStatus struct {
	SinceMs      int64  `json:"sinceMs"`
	Conversation string `json:"conversation,omitempty"`
}

// ChannelStatus summarizes a configured channel connection's live health.
type ChannelStatus struct {
	ID            string            `json:"id"`
	PluginID      string            `json:"pluginId"`
	State         string            `json:"state"` // running | reconnecting | disconnected | stopped
	Identity      *channel.Identity `json:"identity,omitempty"`
	ConnectedAtMs *int64            `json:"connectedAtMs,omitempty"`
	ReceivedAtMs  *int64            `json:"receivedAtMs,omitempty"`
	Failures      int               `json:"failures"`
	Error         string            `json:"error,omitempty"`
}

// RuntimeStatus summarizes a configured harness runtime's live state and latest quota snapshot.
type RuntimeStatus struct {
	ID            string                 `json:"id"`
	PluginID      string                 `json:"pluginId"`
	State         string                 `json:"state"` // running | banned | stopped
	InUse         bool                   `json:"inUse"`
	BannedUntilMs *int64                 `json:"bannedUntilMs,omitempty"`
	Quota         *harness.QuotaSnapshot `json:"quota,omitempty"`
	QuotaError    string                 `json:"quotaError,omitempty"`
}

// BridgeStatus summarizes a configured bridge plugin's live state.
type BridgeStatus struct {
	ID       string `json:"id"`
	PluginID string `json:"pluginId"`
	State    string `json:"state"`
	Error    string `json:"error,omitempty"`
}

// AgentActivity captures live runtime state, daily usage, channel health, and harness quotas for one agent.
type AgentActivity struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Mode        string          `json:"mode"`
	State       string          `json:"state"` // running | working | stopped
	Usage       UsageSummary    `json:"usage"`
	Event       string          `json:"event,omitempty"`
	EventAtMs   *int64          `json:"eventAtMs,omitempty"`
	StartedAtMs *int64          `json:"startedAtMs,omitempty"`
	Working     *WorkingStatus  `json:"working,omitempty"`
	Turns       []string        `json:"turns,omitempty"`
	SaidAtMs    int64           `json:"saidAtMs"`
	Channels    []ChannelStatus `json:"channels,omitempty"`
	Runtimes    []RuntimeStatus `json:"runtimes,omitempty"`
}

// AgentQuotaReport summarizes quota readings across all configured harnesses for one agent.
type AgentQuotaReport struct {
	AgentID   string          `json:"agentId"`
	AgentName string          `json:"agentName"`
	Runtimes  []RuntimeStatus `json:"runtimes"`
}

// HarnessInspectReport pairs a configured harness slot with its inspection result.
type HarnessInspectReport struct {
	AgentID   string                `json:"agentId"`
	AgentName string                `json:"agentName"`
	HarnessID string                `json:"harnessId"`
	PluginID  string                `json:"pluginId"`
	Result    harness.InspectResult `json:"result"`
}

type channelLinkKey struct {
	agentID   string
	channelID string
}

type channelLinkState struct {
	connected     bool
	identity      *channel.Identity
	connectedAtMs int64
	receivedAtMs  int64
	failures      int
	lastError     string
}

type sessionUsageEntry struct {
	agentID string
	total   UsageSummary
}

type eventStamp struct {
	name string
	atMs int64
}

// ActivityTracker maintains in-memory daily usage rollovers, channel link states, and last events.
type ActivityTracker struct {
	mu      sync.Mutex
	day     string // YYYY-MM-DD in local time
	before  map[string]UsageSummary
	totals  map[string]sessionUsageEntry
	closed  map[string]struct{}
	lastEv  map[string]eventStamp
	links   map[channelLinkKey]*channelLinkState
	nowFunc func() time.Time
}

// NewActivityTracker creates an ActivityTracker initialized to today's local date.
func NewActivityTracker() *ActivityTracker {
	now := time.Now()
	return &ActivityTracker{
		day:     now.Format("2006-01-02"),
		before:  make(map[string]UsageSummary),
		totals:  make(map[string]sessionUsageEntry),
		closed:  make(map[string]struct{}),
		lastEv:  make(map[string]eventStamp),
		links:   make(map[channelLinkKey]*channelLinkState),
		nowFunc: time.Now,
	}
}

func (a *ActivityTracker) rollLocked(t time.Time) {
	day := t.Format("2006-01-02")
	if day > a.day {
		for sid := range a.closed {
			delete(a.totals, sid)
			delete(a.before, sid)
			delete(a.closed, sid)
		}
		for sid, entry := range a.totals {
			a.before[sid] = entry.total
		}
		a.day = day
	}
}

// MarkSessionClosed marks a runtime session as ended so its lifetime baseline is reclaimed
// at the next local-midnight rollover while preserving today's usage until then.
func (a *ActivityTracker) MarkSessionClosed(sessionID string) {
	if a == nil || sessionID == "" {
		return
	}
	now := a.nowFunc()
	a.mu.Lock()
	a.rollLocked(now)
	a.closed[sessionID] = struct{}{}
	a.mu.Unlock()
}

// ObserveEvent records the latest event name and timestamp for agentID.
func (a *ActivityTracker) ObserveEvent(agentID, eventName string) {
	if a == nil || agentID == "" || eventName == "" {
		return
	}
	now := a.nowFunc()
	a.mu.Lock()
	a.rollLocked(now)
	a.lastEv[agentID] = eventStamp{name: eventName, atMs: now.UnixMilli()}
	a.mu.Unlock()
}

// ObserveChannelConnected marks a channel connection healthy and records its identity.
func (a *ActivityTracker) ObserveChannelConnected(agentID, channelID string, identity *channel.Identity) {
	if a == nil {
		return
	}
	now := a.nowFunc()
	a.mu.Lock()
	a.rollLocked(now)
	key := channelLinkKey{agentID: agentID, channelID: channelID}
	st := a.links[key]
	if st == nil {
		st = &channelLinkState{}
		a.links[key] = st
	}
	st.connected = true
	if identity != nil {
		cp := *identity
		st.identity = &cp
	}
	st.connectedAtMs = now.UnixMilli()
	st.failures = 0
	st.lastError = ""
	a.lastEv[agentID] = eventStamp{name: "channel.connected", atMs: now.UnixMilli()}
	a.mu.Unlock()
}

// ObserveChannelFailed records a channel disconnect or transport error.
func (a *ActivityTracker) ObserveChannelFailed(agentID, channelID, eventName, errMsg string) {
	if a == nil {
		return
	}
	now := a.nowFunc()
	a.mu.Lock()
	a.rollLocked(now)
	key := channelLinkKey{agentID: agentID, channelID: channelID}
	st := a.links[key]
	if st == nil {
		st = &channelLinkState{}
		a.links[key] = st
	}
	st.connected = false
	st.failures++
	if errMsg != "" {
		st.lastError = errMsg
	}
	a.lastEv[agentID] = eventStamp{name: eventName, atMs: now.UnixMilli()}
	a.mu.Unlock()
}

// ObserveChannelMessage records inbound message receipt timestamp for channel health tracking.
func (a *ActivityTracker) ObserveChannelMessage(agentID, channelID string) {
	if a == nil {
		return
	}
	now := a.nowFunc()
	a.mu.Lock()
	a.rollLocked(now)
	key := channelLinkKey{agentID: agentID, channelID: channelID}
	st := a.links[key]
	if st == nil {
		st = &channelLinkState{connected: true}
		a.links[key] = st
	}
	st.receivedAtMs = now.UnixMilli()
	a.lastEv[agentID] = eventStamp{name: "channel.message_received", atMs: now.UnixMilli()}
	a.mu.Unlock()
}

// ObserveUsage updates cumulative token/cost totals for a runtime session from a harness usage_updated payload.
func (a *ActivityTracker) ObserveUsage(agentID, sessionID string, raw map[string]any) {
	if a == nil || agentID == "" || len(raw) == 0 {
		return
	}
	parsed, ok := parseUsageMap(raw)
	if !ok {
		return
	}
	if sessionID == "" {
		sessionID = agentID + ":default"
	}
	now := a.nowFunc()
	a.mu.Lock()
	a.rollLocked(now)
	delete(a.closed, sessionID)
	prev, exists := a.totals[sessionID]
	if parsed.cumulative || !exists {
		if exists && parsed.cumulative {
			parsed.usage.Input = max(parsed.usage.Input, prev.total.Input)
			parsed.usage.Output = max(parsed.usage.Output, prev.total.Output)
			parsed.usage.Cached = max(parsed.usage.Cached, prev.total.Cached)
			if parsed.usage.CostUSD == nil && prev.total.CostUSD != nil {
				parsed.usage.CostUSD = new(*prev.total.CostUSD)
			} else if parsed.usage.CostUSD != nil && prev.total.CostUSD != nil {
				parsed.usage.CostUSD = new(max(*parsed.usage.CostUSD, *prev.total.CostUSD))
			}
		}
		a.totals[sessionID] = sessionUsageEntry{agentID: agentID, total: parsed.usage}
	} else {
		a.totals[sessionID] = sessionUsageEntry{agentID: agentID, total: prev.total.plus(parsed.usage)}
	}
	a.lastEv[agentID] = eventStamp{name: "harness.usage_updated", atMs: now.UnixMilli()}
	a.mu.Unlock()
}

type parsedUsage struct {
	usage      UsageSummary
	cumulative bool
}

func parseUsageMap(raw map[string]any) (parsedUsage, bool) {
	src := raw
	cumulative := false
	if totalObj, ok := raw["total"].(map[string]any); ok && len(totalObj) > 0 {
		src = totalObj
		cumulative = true
	} else if totalObj, ok := raw["totalTokenUsage"].(map[string]any); ok && len(totalObj) > 0 {
		src = totalObj
		cumulative = true
	}

	input := firstInt64(src, "inputTokens", "input_tokens", "input")
	cacheWrite := firstInt64(src, "cacheWriteInputTokens", "cache_write_input_tokens", "cache_creation_input_tokens")
	cached := firstInt64(src, "cachedInputTokens", "cached_input_tokens", "cache_read_input_tokens", "cached")
	output := firstInt64(src, "outputTokens", "output_tokens", "output")
	cost, hasCost := firstFloat64(raw, "costUsd", "cost_usd", "total_cost_usd", "cost")
	if !hasCost {
		cost, hasCost = firstFloat64(src, "costUsd", "cost_usd", "total_cost_usd", "cost")
	}
	if input == 0 && cacheWrite == 0 && cached == 0 && output == 0 && !hasCost {
		return parsedUsage{}, false
	}
	if b, ok := raw["cumulative"].(bool); ok {
		cumulative = b
	}
	u := UsageSummary{
		Input:  input + cacheWrite,
		Output: output,
		Cached: cached,
	}
	if hasCost {
		u.CostUSD = new(cost)
	}
	return parsedUsage{usage: u, cumulative: cumulative}, true
}

func firstInt64(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case int64:
			return n
		case int:
			return int64(n)
		case float64:
			return int64(n)
		case json.Number:
			if i, err := n.Int64(); err == nil {
				return i
			}
		}
	}
	return 0
}

func firstFloat64(m map[string]any, keys ...string) (float64, bool) {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return n, true
		case int:
			return float64(n), true
		case int64:
			return float64(n), true
		case json.Number:
			if f, err := n.Float64(); err == nil {
				return f, true
			}
		}
	}
	return 0, false
}

func (a *ActivityTracker) usageByAgentLocked() map[string]UsageSummary {
	a.rollLocked(a.nowFunc())
	out := make(map[string]UsageSummary)
	for sid, entry := range a.totals {
		delta := entry.total.since(a.before[sid])
		out[entry.agentID] = out[entry.agentID].plus(delta)
	}
	return out
}

type quotaCacheKey struct {
	agentID   string
	harnessID string
}

type quotaCacheEntry struct {
	adapter  *harness.Adapter
	gen      uint64
	snapshot *harness.QuotaSnapshot
	errMsg   string
}

const defaultSlotCallTimeout = 12 * time.Second

func slotCallTimeout(ctx context.Context, base time.Duration) time.Duration {
	if base <= 0 {
		base = defaultSlotCallTimeout
	}
	if deadline, ok := ctx.Deadline(); ok {
		const ipcHeadroom = 2 * time.Second
		rem := time.Until(deadline)
		if rem > ipcHeadroom {
			return min(base, rem-ipcHeadroom)
		}
		if rem > 0 {
			return min(base, max(rem/2, 100*time.Millisecond))
		}
	}
	return base
}

// QuotaWatcher periodically refreshes account quota snapshots for all quota-capable
// harness runtimes on the shared TimerWheel and supports bounded concurrent on-demand refreshes.
type QuotaWatcher struct {
	orch     *Orchestrator
	wheel    *timerwheel.Wheel
	interval time.Duration
	timeout  time.Duration

	mu      sync.Mutex
	nextGen uint64
	cache   map[quotaCacheKey]quotaCacheEntry
	timer   *timerwheel.Timer
	stopped bool
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewQuotaWatcher creates a QuotaWatcher bound to orch and the shared TimerWheel.
func NewQuotaWatcher(orch *Orchestrator, wheel *timerwheel.Wheel, interval time.Duration) *QuotaWatcher {
	return &QuotaWatcher{
		orch:     orch,
		wheel:    wheel,
		interval: interval,
		timeout:  defaultSlotCallTimeout,
		cache:    make(map[quotaCacheKey]quotaCacheEntry),
	}
}

// Start begins periodic background quota polling when interval > 0.
func (q *QuotaWatcher) Start(ctx context.Context) {
	if q == nil || q.interval <= 0 || q.wheel == nil {
		return
	}
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		return
	}
	q.ctx, q.cancel = context.WithCancel(ctx)
	q.mu.Unlock()

	q.wg.Go(func() {
		q.RefreshAll(q.ctx, "")
		q.scheduleNext()
	})
}

func (q *QuotaWatcher) scheduleNext() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stopped || q.ctx == nil || q.ctx.Err() != nil || q.wheel == nil {
		return
	}
	if q.timer != nil {
		q.timer.Cancel()
		q.timer = nil
	}
	tm, err := q.wheel.AfterFunc(q.interval, func() {
		q.wg.Go(func() {
			if q.ctx.Err() != nil {
				return
			}
			q.RefreshAll(q.ctx, "")
			q.scheduleNext()
		})
	})
	if err == nil {
		q.timer = tm
	}
}

// Stop halts scheduled quota refreshes and waits for any in-flight reads to finish.
func (q *QuotaWatcher) Stop() {
	if q == nil {
		return
	}
	q.mu.Lock()
	q.stopped = true
	if q.timer != nil {
		q.timer.Cancel()
		q.timer = nil
	}
	cancel := q.cancel
	q.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	q.wg.Wait()
}

// Cached returns the last observed quota snapshot and error for (agentID, harnessID)
// only when the cached entry belongs to the exact current adapter instance.
func (q *QuotaWatcher) Cached(agentID, harnessID string, adapter *harness.Adapter) (*harness.QuotaSnapshot, string) {
	if q == nil || adapter == nil {
		return nil, ""
	}
	q.mu.Lock()
	entry := q.cache[quotaCacheKey{agentID: agentID, harnessID: harnessID}]
	q.mu.Unlock()
	if entry.adapter != adapter {
		return nil, ""
	}
	return cloneQuotaSnapshot(entry.snapshot), entry.errMsg
}

// InvalidateAdapter removes any cached quota entry bound to old (or unconditionally when old == nil).
func (q *QuotaWatcher) InvalidateAdapter(agentID, harnessID string, old *harness.Adapter) {
	if q == nil {
		return
	}
	key := quotaCacheKey{agentID: agentID, harnessID: harnessID}
	q.mu.Lock()
	if cur, ok := q.cache[key]; ok && (old == nil || cur.adapter == old) {
		delete(q.cache, key)
	}
	q.mu.Unlock()
}

// InvalidateAgent removes all cached quota entries belonging to agentID.
func (q *QuotaWatcher) InvalidateAgent(agentID string) {
	if q == nil || agentID == "" {
		return
	}
	q.mu.Lock()
	for k := range q.cache {
		if k.agentID == agentID {
			delete(q.cache, k)
		}
	}
	q.mu.Unlock()
}

func (q *QuotaWatcher) nextRequestGen() uint64 {
	q.mu.Lock()
	q.nextGen++
	gen := q.nextGen
	q.mu.Unlock()
	return gen
}

func (q *QuotaWatcher) commitResult(agentID, harnessID string, adapter *harness.Adapter, reqGen uint64, snap *harness.QuotaSnapshot, errMsg string) (*harness.QuotaSnapshot, bool) {
	if q == nil || q.orch == nil || adapter == nil {
		return nil, false
	}
	q.orch.mu.RLock()
	ar := q.orch.agents[agentID]
	if ar == nil {
		q.orch.mu.RUnlock()
		return nil, false
	}
	ar.mu.Lock()
	isCurrent := false
	for _, slot := range ar.harnesses {
		if slot.cfg.ID == harnessID && slot.adapter == adapter {
			isCurrent = true
			break
		}
	}
	if !isCurrent {
		ar.mu.Unlock()
		q.orch.mu.RUnlock()
		return nil, false
	}

	key := quotaCacheKey{agentID: agentID, harnessID: harnessID}
	q.mu.Lock()
	prev := q.cache[key]
	var prevSnap *harness.QuotaSnapshot
	if prev.adapter == adapter {
		if reqGen > 0 && prev.gen > reqGen {
			q.mu.Unlock()
			ar.mu.Unlock()
			q.orch.mu.RUnlock()
			return nil, false
		}
		if snap != nil && prev.snapshot != nil && snap.ObservedAtMs > 0 && prev.snapshot.ObservedAtMs > 0 && snap.ObservedAtMs < prev.snapshot.ObservedAtMs {
			q.mu.Unlock()
			ar.mu.Unlock()
			q.orch.mu.RUnlock()
			return nil, false
		}
		prevSnap = prev.snapshot
	}
	nextSnap := snap
	if errMsg != "" && nextSnap == nil {
		nextSnap = prevSnap
	}
	changed := !quotaSnapshotsEqual(prevSnap, nextSnap)
	q.cache[key] = quotaCacheEntry{
		adapter:  adapter,
		gen:      reqGen,
		snapshot: cloneQuotaSnapshot(nextSnap),
		errMsg:   errMsg,
	}
	q.mu.Unlock()
	ar.mu.Unlock()
	q.orch.mu.RUnlock()
	return nextSnap, changed
}

// RefreshAll concurrently queries ReadQuota across all running quota-capable harness slots.
func (q *QuotaWatcher) RefreshAll(ctx context.Context, filterAgentID string) {
	if q == nil || q.orch == nil {
		return
	}
	type target struct {
		agentID   string
		harnessID string
		pluginID  string
		adapter   *harness.Adapter
	}
	var targets []target
	q.orch.mu.RLock()
	for _, ar := range q.orch.agents {
		ar.mu.Lock()
		match := filterAgentID == "" || ar.id == filterAgentID || ar.cfg.Name == filterAgentID
		if match {
			for _, slot := range ar.harnesses {
				if slot.adapter != nil && slot.adapter.HasCapability("quota") {
					targets = append(targets, target{
						agentID:   ar.id,
						harnessID: slot.cfg.ID,
						pluginID:  slot.cfg.PluginID,
						adapter:   slot.adapter,
					})
				}
			}
		}
		ar.mu.Unlock()
	}
	q.orch.mu.RUnlock()

	if len(targets) == 0 {
		return
	}

	perSlotTimeout := slotCallTimeout(ctx, q.timeout)
	var wg sync.WaitGroup
	for _, t := range targets {
		reqGen := q.nextRequestGen()
		wg.Go(func() {
			rctx, cancel := context.WithTimeout(ctx, perSlotTimeout)
			defer cancel()
			snap, err := t.adapter.ReadQuota(rctx)
			var errMsg string
			if err != nil {
				errMsg = err.Error()
			}
			nextSnap, changed := q.commitResult(t.agentID, t.harnessID, t.adapter, reqGen, snap, errMsg)
			if changed && nextSnap != nil && q.orch.events != nil {
				_, _ = q.orch.events.Publish(ctx, "harness.quota_updated", t.agentID, "", t.pluginID, map[string]any{
					"harnessId": t.harnessID,
					"quota":     nextSnap,
				})
			}
		})
	}
	wg.Wait()
}

func cloneQuotaSnapshot(in *harness.QuotaSnapshot) *harness.QuotaSnapshot {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.Windows) > 0 {
		cp.Windows = make([]harness.QuotaWindow, len(in.Windows))
		for i, w := range in.Windows {
			cw := w
			if w.DurationSeconds != nil {
				cw.DurationSeconds = new(*w.DurationSeconds)
			}
			if w.DurationMinutes != nil {
				cw.DurationMinutes = new(*w.DurationMinutes)
			}
			if w.ResetsAtMs != nil {
				cw.ResetsAtMs = new(*w.ResetsAtMs)
			}
			cp.Windows[i] = cw
		}
	}
	return &cp
}

func quotaSnapshotsEqual(a, b *harness.QuotaSnapshot) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil || len(a.Windows) != len(b.Windows) {
		return false
	}
	for i := range a.Windows {
		wa, wb := a.Windows[i], b.Windows[i]
		if wa.Key != wb.Key || wa.Label != wb.Label || wa.Group != wb.Group || wa.Name != wb.Name || wa.RemainingPercent != wb.RemainingPercent {
			return false
		}
		if (wa.DurationSeconds == nil) != (wb.DurationSeconds == nil) || (wa.DurationSeconds != nil && *wa.DurationSeconds != *wb.DurationSeconds) {
			return false
		}
		if (wa.ResetsAtMs == nil) != (wb.ResetsAtMs == nil) || (wa.ResetsAtMs != nil && *wa.ResetsAtMs != *wb.ResetsAtMs) {
			return false
		}
	}
	return true
}

// SnapshotActivity builds a live AgentActivity list matching 0.3 AgentActivity semantics.
func (o *Orchestrator) SnapshotActivity(ctx context.Context, refreshQuota bool) []AgentActivity {
	if refreshQuota {
		o.quotaWatcher.RefreshAll(ctx, "")
	}
	now := o.now()
	nowMs := now.UnixMilli()

	o.activity.mu.Lock()
	usageMap := o.activity.usageByAgentLocked()
	lastEvCopy := make(map[string]eventStamp, len(o.activity.lastEv))
	maps.Copy(lastEvCopy, o.activity.lastEv)
	linksCopy := make(map[channelLinkKey]channelLinkState, len(o.activity.links))
	for k, v := range o.activity.links {
		if v != nil {
			cp := *v
			if v.identity != nil {
				idCopy := *v.identity
				cp.identity = &idCopy
			}
			linksCopy[k] = cp
		}
	}
	o.activity.mu.Unlock()

	o.mu.RLock()
	agents := make([]*agentRuntime, 0, len(o.agents))
	for _, ar := range o.agents {
		agents = append(agents, ar)
	}
	o.mu.RUnlock()

	out := make([]AgentActivity, 0, len(agents))
	for _, ar := range agents {
		ar.mu.Lock()
		cfg := ar.cfg
		startedAt := ar.startedAtMs

		var turns []string
		var earliestWork *WorkingStatus
		inUseSlots := make(map[string]struct{})
		for _, actor := range ar.actors {
			actor.mu.Lock()
			if actor.binding != nil && actor.binding.slot != nil {
				inUseSlots[actor.binding.slot.cfg.ID] = struct{}{}
			}
			if actor.active != nil {
				if actor.active.turnID != "" {
					turns = append(turns, actor.active.turnID)
				}
				if actor.workingSinceMs > 0 && (earliestWork == nil || actor.workingSinceMs < earliestWork.SinceMs) {
					earliestWork = &WorkingStatus{
						SinceMs:      actor.workingSinceMs,
						Conversation: actor.workingOn,
					}
				}
			}
			actor.mu.Unlock()
		}

		channels := make([]ChannelStatus, 0, len(cfg.Channels))
		for _, ccfg := range cfg.Channels {
			if !ccfg.IsEnabled() {
				continue
			}
			link := linksCopy[channelLinkKey{agentID: ar.id, channelID: ccfg.ID}]
			state := "stopped"
			if cs, ok := ar.channels[ccfg.ID]; ok && cs != nil && !cs.stopping.Load() && !cs.draining.Load() {
				if link.failures > 0 && !link.connected {
					state = "reconnecting"
				} else {
					state = "running"
				}
			}
			cs := ChannelStatus{
				ID:       ccfg.ID,
				PluginID: ccfg.PluginID,
				State:    state,
				Identity: link.identity,
				Failures: link.failures,
				Error:    link.lastError,
			}
			if link.connectedAtMs > 0 {
				cs.ConnectedAtMs = new(link.connectedAtMs)
			}
			if link.receivedAtMs > 0 {
				cs.ReceivedAtMs = new(link.receivedAtMs)
			}
			channels = append(channels, cs)
		}

		runtimes := make([]RuntimeStatus, 0, len(ar.harnesses))
		for _, slot := range ar.harnesses {
			state := "running"
			var bannedPtr *int64
			if now.Before(slot.bannedUntil) {
				state = "banned"
				bannedPtr = new(slot.bannedUntil.UnixMilli())
			}
			_, inUse := inUseSlots[slot.cfg.ID]
			snap, qErr := o.quotaWatcher.Cached(ar.id, slot.cfg.ID, slot.adapter)
			runtimes = append(runtimes, RuntimeStatus{
				ID:            slot.cfg.ID,
				PluginID:      slot.cfg.PluginID,
				State:         state,
				InUse:         inUse,
				BannedUntilMs: bannedPtr,
				Quota:         snap,
				QuotaError:    qErr,
			})
		}
		ar.mu.Unlock()

		slices.Sort(turns)
		agentState := "running"
		if len(turns) > 0 {
			agentState = "working"
		}
		act := AgentActivity{
			ID:       cfg.ID,
			Name:     cfg.Name,
			Mode:     cfg.Mode,
			State:    agentState,
			Usage:    usageMap[cfg.ID],
			Working:  earliestWork,
			Turns:    turns,
			SaidAtMs: nowMs,
			Channels: channels,
			Runtimes: runtimes,
		}
		if startedAt > 0 {
			act.StartedAtMs = new(startedAt)
		}
		if ev, ok := lastEvCopy[cfg.ID]; ok {
			act.Event = ev.name
			act.EventAtMs = new(ev.atMs)
		}
		out = append(out, act)
	}
	slices.SortFunc(out, func(a, b AgentActivity) int {
		if c := strings.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// SnapshotQuotas returns quota reports for all agents (or a single agent matched by ID or name).
func (o *Orchestrator) SnapshotQuotas(ctx context.Context, agentFilter string, refresh bool) []AgentQuotaReport {
	if refresh {
		o.quotaWatcher.RefreshAll(ctx, agentFilter)
	}
	activities := o.SnapshotActivity(ctx, false)
	out := make([]AgentQuotaReport, 0, len(activities))
	for _, a := range activities {
		if agentFilter != "" && a.ID != agentFilter && a.Name != agentFilter {
			continue
		}
		out = append(out, AgentQuotaReport{
			AgentID:   a.ID,
			AgentName: a.Name,
			Runtimes:  a.Runtimes,
		})
	}
	return out
}

// InspectAgentHarnesses inspects all configured harnesses on demand (NEVER called on OpenSession hot path!).
func (o *Orchestrator) InspectAgentHarnesses(ctx context.Context, agentFilter string, refresh bool) ([]HarnessInspectReport, error) {
	type job struct {
		agentID   string
		agentName string
		ar        *agentRuntime
		slot      *harnessSlot
	}
	var jobs []job
	o.mu.RLock()
	for _, ar := range o.agents {
		ar.mu.Lock()
		agentName := ar.cfg.Name
		if agentFilter == "" || ar.id == agentFilter || agentName == agentFilter {
			for _, slot := range ar.harnesses {
				jobs = append(jobs, job{
					agentID:   ar.id,
					agentName: agentName,
					ar:        ar,
					slot:      slot,
				})
			}
		}
		ar.mu.Unlock()
	}
	o.mu.RUnlock()

	if agentFilter != "" && len(jobs) == 0 {
		return nil, fmt.Errorf("agent %q not found or has no running harnesses", agentFilter)
	}

	results := make([]HarnessInspectReport, len(jobs))
	var wg sync.WaitGroup
	for i, j := range jobs {
		wg.Go(func() {
			res := o.inspectSlot(ctx, j.ar, j.slot, refresh)
			results[i] = HarnessInspectReport{
				AgentID:   j.agentID,
				AgentName: j.agentName,
				HarnessID: j.slot.cfg.ID,
				PluginID:  j.slot.cfg.PluginID,
				Result:    res,
			}
		})
	}
	wg.Wait()
	return results, nil
}

func (o *Orchestrator) inspectSlot(ctx context.Context, ar *agentRuntime, slot *harnessSlot, forceRefresh bool) harness.InspectResult {
	ar.mu.Lock()
	if !forceRefresh && slot.inspected {
		res := slot.cachedInspect
		ar.mu.Unlock()
		return res
	}
	ad := slot.adapter
	ar.mu.Unlock()

	if ad == nil {
		return harness.InspectResult{Available: false, Error: "harness adapter not running"}
	}
	ictx, cancel := context.WithTimeout(ctx, slotCallTimeout(ctx, defaultSlotCallTimeout))
	defer cancel()
	res, err := ad.Inspect(ictx)
	if err != nil && res.Error == "" {
		res.Error = err.Error()
	}
	ar.mu.Lock()
	if slot.adapter == ad {
		if err == nil && res.Available {
			slot.cachedInspect = res
			slot.inspected = true
		} else {
			slot.cachedInspect = harness.InspectResult{}
			slot.inspected = false
		}
	}
	ar.mu.Unlock()
	return res
}
