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

	"github.com/yuchanns/bazaar-compute-node/internal/node/bridge"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
)

// UsageSummary aggregates today's token and cost usage for an agent.
type UsageSummary struct {
	Input   int64    `json:"input"`
	Output  int64    `json:"output"`
	Cached  int64    `json:"cached"`
	CostUSD *float64 `json:"costUsd,omitempty"`
}

// since computes direct subtraction against earlier baseline (0.3 parity F51, activity.py:41-47).
func (u UsageSummary) since(earlier UsageSummary) UsageSummary {
	var cost *float64
	if u.CostUSD != nil {
		prev := 0.0
		if earlier.CostUSD != nil {
			prev = *earlier.CostUSD
		}
		cost = new(*u.CostUSD - prev)
	}
	return UsageSummary{
		Input:   u.Input - earlier.Input,
		Output:  u.Output - earlier.Output,
		Cached:  u.Cached - earlier.Cached,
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
	State         string                 `json:"state"` // running | banned | failed | stopped
	InUse         bool                   `json:"inUse"`
	BannedUntilMs *int64                 `json:"bannedUntilMs,omitempty"`
	Quota         *harness.QuotaSnapshot `json:"quota,omitempty"`
	QuotaError    string                 `json:"quotaError,omitempty"`
	Error         string                 `json:"error,omitempty"`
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
	State       string          `json:"state"` // running | stopping | stopped | failed
	Reason      string          `json:"reason,omitempty"`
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
	retrying      bool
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
	day := t.In(time.Local).Format("2006-01-02")
	if day > a.day {
		for sid, entry := range a.totals {
			a.before[sid] = entry.total
		}
		for sid := range a.closed {
			delete(a.before, sid)
			delete(a.closed, sid)
		}
		a.totals = make(map[string]sessionUsageEntry)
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

// ObserveAuditEvent updates last-event tracking and channel link health from EVERY
// agent-scoped AuditEvent published on EventBus using its original OccurredAtMs (0.3 parity F52).
func (a *ActivityTracker) ObserveAuditEvent(ev bridge.AuditEvent) {
	if a == nil {
		return
	}
	agentID := ev.AgentID
	if agentID == "" {
		agentID = ev.Context.AgentID
	}
	if agentID == "" || ev.Type == "" {
		return
	}
	atMs := ev.OccurredAtMs
	if atMs <= 0 {
		atMs = ev.CreatedAt
	}
	if atMs <= 0 {
		atMs = a.nowFunc().UnixMilli()
	}
	evTime := time.UnixMilli(atMs)

	a.mu.Lock()
	a.rollLocked(evTime)
	connID := ev.Context.Connection
	if connID == "" && ev.Payload != nil {
		if cid, ok := ev.Payload["channelId"].(string); ok {
			connID = cid
		} else if cid, ok := ev.Payload["connection"].(string); ok {
			connID = cid
		}
	}
	switch ev.Type {
	case "channel.connection.connected":
		if connID != "" {
			key := channelLinkKey{agentID: agentID, channelID: connID}
			st := a.links[key]
			if st == nil {
				st = &channelLinkState{}
				a.links[key] = st
			}
			st.connected = true
			st.retrying = false
			st.connectedAtMs = atMs
			st.failures = 0
			st.lastError = ""
		}
	case "channel.connection.failed":
		if connID != "" {
			key := channelLinkKey{agentID: agentID, channelID: connID}
			st := a.links[key]
			if st == nil {
				st = &channelLinkState{}
				a.links[key] = st
			}
			st.connected = false
			st.failures++
			retrying := false
			if ev.Payload != nil {
				if v, ok := ev.Payload["retry_in_ms"]; ok && v != nil {
					retrying = true
				} else if v, ok := ev.Payload["retryInMs"]; ok && v != nil {
					retrying = true
				}
			}
			st.retrying = retrying
			if ev.Error != nil && ev.Error.Message != "" {
				st.lastError = ev.Error.Message
			} else if ev.Payload != nil {
				if msg, ok := ev.Payload["error"].(string); ok && msg != "" {
					st.lastError = msg
				}
			}
		}
	}
	a.lastEv[agentID] = eventStamp{name: ev.Type, atMs: atMs}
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
	st.retrying = false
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

// ObserveChannelFailed records a channel disconnect or transport error, preserving
// whether the channel is still retrying (retryInMs != nil => reconnecting vs disconnected, F52).
func (a *ActivityTracker) ObserveChannelFailed(agentID, channelID, eventName, errMsg string, retrying bool) {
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
	st.retrying = retrying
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
// 0.3 parity (F51, F102, activity.py:155-173): replaces session totals verbatim (no monotonic max clamping,
// allows decrease or nil cost, keeps all-zero total updates, and never double-sums cumulative costUsd).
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
		a.totals[sessionID] = sessionUsageEntry{agentID: agentID, total: parsed.usage}
	} else {
		// Non-cumulative delta update: sum token deltas, but replace cumulative costUsd
		// directly instead of summing it twice (F102).
		combined := UsageSummary{
			Input:   prev.total.Input + parsed.usage.Input,
			Output:  prev.total.Output + parsed.usage.Output,
			Cached:  prev.total.Cached + parsed.usage.Cached,
			CostUSD: parsed.usage.CostUSD,
		}
		if combined.CostUSD == nil && !parsed.costExplicitNil {
			combined.CostUSD = prev.total.CostUSD
		}
		a.totals[sessionID] = sessionUsageEntry{agentID: agentID, total: combined}
	}
	a.lastEv[agentID] = eventStamp{name: "harness.usage_updated", atMs: now.UnixMilli()}
	a.mu.Unlock()
}

type parsedUsage struct {
	usage           UsageSummary
	cumulative      bool
	costExplicitNil bool
}

func parseUsageMap(raw map[string]any) (parsedUsage, bool) {
	src := raw
	cumulative := true
	hasTotalObj := false
	if totalVal, exists := raw["total"]; exists {
		if totalVal == nil {
			// Explicit total=nil (e.g. Claude without modelUsage, F102): no session token totals,
			// only observe cumulative cost if explicitly present; do not fabricate totals from last.
			cost, hasCost := firstFloat64(raw, "costUsd", "cost_usd", "total_cost_usd", "cost")
			if !hasCost {
				return parsedUsage{}, false
			}
			return parsedUsage{
				usage:      UsageSummary{CostUSD: new(cost)},
				cumulative: false,
			}, true
		}
		if totalObj, ok := totalVal.(map[string]any); ok {
			src = totalObj
			hasTotalObj = true
		}
	} else if totalObj, ok := raw["totalTokenUsage"].(map[string]any); ok {
		src = totalObj
		hasTotalObj = true
	}

	input, hasIn := firstInt64OK(src, "inputTokens", "input_tokens", "input")
	cacheWrite, hasCW := firstInt64OK(src, "cacheWriteInputTokens", "cache_write_input_tokens", "cache_creation_input_tokens")
	cached, hasCached := firstInt64OK(src, "cachedInputTokens", "cached_input_tokens", "cache_read_input_tokens", "cached")
	output, hasOut := firstInt64OK(src, "outputTokens", "output_tokens", "output")
	cost, hasCost := firstFloat64(raw, "costUsd", "cost_usd", "total_cost_usd", "cost")
	if !hasCost {
		cost, hasCost = firstFloat64(src, "costUsd", "cost_usd", "total_cost_usd", "cost")
	}
	costExplicitNil := hasExplicitNilKey(raw, "costUsd", "cost_usd", "total_cost_usd", "cost") ||
		hasExplicitNilKey(src, "costUsd", "cost_usd", "total_cost_usd", "cost")

	if !hasTotalObj && !hasIn && !hasCW && !hasCached && !hasOut && !hasCost && !costExplicitNil {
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
	return parsedUsage{usage: u, cumulative: cumulative, costExplicitNil: costExplicitNil}, true
}

func firstInt64OK(m map[string]any, keys ...string) (int64, bool) {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case int64:
			return n, true
		case int:
			return int64(n), true
		case float64:
			return int64(n), true
		case json.Number:
			if i, err := n.Int64(); err == nil {
				return i, true
			}
		}
	}
	return 0, false
}

func hasExplicitNilKey(m map[string]any, keys ...string) bool {
	for _, k := range keys {
		if v, ok := m[k]; ok && v == nil {
			return true
		}
	}
	return false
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

type quotaReadResult struct {
	snapshot *harness.QuotaSnapshot
	errMsg   string
}

type quotaCacheEntry struct {
	adapter  *harness.Adapter
	snapshot *harness.QuotaSnapshot
}

const defaultInspectTimeout = 10 * time.Second // 0.3 parity (command/management.py INSPECT_TIMEOUT = 10, F53)

// QuotaWatcher performs live concurrent quota queries across running quota-capable harness
// runtimes without stale-cache fallback or artificial per-slot timeouts (0.3 parity F53).
type QuotaWatcher struct {
	orch *Orchestrator

	mu       sync.Mutex
	lastSeen map[quotaCacheKey]quotaCacheEntry
}

// NewQuotaWatcher creates a QuotaWatcher bound to orch.
func NewQuotaWatcher(orch *Orchestrator) *QuotaWatcher {
	return &QuotaWatcher{
		orch:     orch,
		lastSeen: make(map[quotaCacheKey]quotaCacheEntry),
	}
}

// InvalidateAdapter removes any last-seen comparison entry bound to old (or unconditionally when old == nil).
func (q *QuotaWatcher) InvalidateAdapter(agentID, harnessID string, old *harness.Adapter) {
	if q == nil {
		return
	}
	key := quotaCacheKey{agentID: agentID, harnessID: harnessID}
	q.mu.Lock()
	if cur, ok := q.lastSeen[key]; ok && (old == nil || cur.adapter == old) {
		delete(q.lastSeen, key)
	}
	q.mu.Unlock()
}

// InvalidateAgent removes all last-seen comparison entries belonging to agentID.
func (q *QuotaWatcher) InvalidateAgent(agentID string) {
	if q == nil || agentID == "" {
		return
	}
	q.mu.Lock()
	for k := range q.lastSeen {
		if k.agentID == agentID {
			delete(q.lastSeen, k)
		}
	}
	q.mu.Unlock()
}

// readLive concurrently queries ReadQuota across all running quota-capable harness slots.
// On error, it logs the failure and returns nil snapshot (never falling back to stale cache, F53).
func (q *QuotaWatcher) readLive(ctx context.Context, filterAgentID string) map[quotaCacheKey]quotaReadResult {
	if q == nil || q.orch == nil {
		return nil
	}
	type target struct {
		agentID      string
		harnessID    string
		pluginID     string
		workspaceDir string
		adapter      *harness.Adapter
	}
	var targets []target
	q.orch.mu.RLock()
	for _, ar := range q.orch.agents {
		ar.mu.Lock()
		match := filterAgentID == "" || ar.id == filterAgentID || ar.cfg.Name == filterAgentID
		if match {
			for _, slot := range ar.harnesses {
				if slot.adapter != nil && !slot.stopping.Load() && slot.adapter.HasCapability("quota") {
					targets = append(targets, target{
						agentID:      ar.id,
						harnessID:    slot.cfg.ID,
						pluginID:     slot.cfg.PluginID,
						workspaceDir: ar.workspaceDir,
						adapter:      slot.adapter,
					})
				}
			}
		}
		ar.mu.Unlock()
	}
	q.orch.mu.RUnlock()

	if len(targets) == 0 {
		return nil
	}

	results := make(map[quotaCacheKey]quotaReadResult, len(targets))
	var resMu sync.Mutex
	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Go(func() {
			snap, err := t.adapter.ReadQuota(ctx, t.workspaceDir)
			key := quotaCacheKey{agentID: t.agentID, harnessID: t.harnessID}
			if err != nil {
				if q.orch.logger != nil {
					q.orch.logger.Warn("runtime quota read failed",
						"agent_id", t.agentID,
						"harness_id", t.harnessID,
						"plugin_id", t.pluginID,
						"error", err,
					)
				}
				resMu.Lock()
				results[key] = quotaReadResult{snapshot: nil, errMsg: err.Error()}
				resMu.Unlock()
				return
			}
			resMu.Lock()
			results[key] = quotaReadResult{snapshot: cloneQuotaSnapshot(snap)}
			resMu.Unlock()

			q.mu.Lock()
			prev := q.lastSeen[key]
			changed := prev.adapter != t.adapter || !quotaSnapshotsEqual(prev.snapshot, snap)
			q.lastSeen[key] = quotaCacheEntry{
				adapter:  t.adapter,
				snapshot: cloneQuotaSnapshot(snap),
			}
			q.mu.Unlock()
			if changed && snap != nil && q.orch.events != nil {
				_, _ = q.orch.events.Publish(ctx, "harness.quota_updated", t.agentID, "", t.pluginID, map[string]any{
					"harnessId": t.harnessID,
					"quota":     snap,
				})
			}
		})
	}
	wg.Wait()
	return results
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

// SnapshotActivity builds a live AgentActivity list matching 0.3 AgentActivity semantics (F51-F53).
// When includeQuota is true, running quota-capable runtimes are queried live (no stale cache fallback).
func (o *Orchestrator) SnapshotActivity(ctx context.Context, includeQuota bool) []AgentActivity {
	var liveQuotas map[quotaCacheKey]quotaReadResult
	if includeQuota {
		liveQuotas = o.quotaWatcher.readLive(ctx, "")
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
	runningIDs := make(map[string]struct{}, len(o.agents))
	for id, ar := range o.agents {
		agents = append(agents, ar)
		runningIDs[id] = struct{}{}
	}
	failedAgents := make([]failedAgentState, 0, len(o.failedAgents))
	for id, fa := range o.failedAgents {
		if _, active := runningIDs[id]; !active {
			failedAgents = append(failedAgents, fa)
		}
	}
	o.mu.RUnlock()

	out := make([]AgentActivity, 0, len(agents)+len(failedAgents))
	for _, ar := range agents {
		actorSnap := o.snapshotAgentActors(ctx, ar.id)
		turns := actorSnap.turns
		var earliestWork *WorkingStatus
		if actorSnap.workingSinceMs > 0 {
			earliestWork = &WorkingStatus{
				SinceMs:      actorSnap.workingSinceMs,
				Conversation: actorSnap.workingOn,
			}
		}

		// 0.3 parity (F52, activity.py:323,377): runtime in_use reflects loop.select().
		selectedSlot := ar.selectHarnessSlot(nil, nil)

		ar.mu.Lock()
		cfg := ar.cfg
		startedAt := ar.startedAtMs
		agentState := ar.lifecycleState
		if agentState == "" {
			agentState = "running"
		}
		agentReason := ar.lifecycleReason

		channels := make([]ChannelStatus, 0, len(cfg.Channels))
		for _, ccfg := range cfg.Channels {
			if !ccfg.IsEnabled() {
				continue
			}
			link := linksCopy[channelLinkKey{agentID: ar.id, channelID: ccfg.ID}]
			state := "stopped"
			errText := link.lastError
			if cs, ok := ar.channels[ccfg.ID]; ok && cs != nil && !cs.stopping.Load() && !cs.draining.Load() {
				if link.failures > 0 && !link.connected {
					if link.retrying {
						state = "reconnecting"
					} else {
						state = "disconnected"
					}
				} else {
					state = "running"
				}
			} else if ferr := ar.failedChannels[ccfg.ID]; ferr != "" {
				state = "failed"
				errText = ferr
			}
			cs := ChannelStatus{
				ID:       ccfg.ID,
				PluginID: ccfg.PluginID,
				State:    state,
				Identity: link.identity,
				Failures: link.failures,
				Error:    errText,
			}
			if link.connectedAtMs > 0 {
				cs.ConnectedAtMs = new(link.connectedAtMs)
			}
			if link.receivedAtMs > 0 {
				cs.ReceivedAtMs = new(link.receivedAtMs)
			}
			channels = append(channels, cs)
		}

		activeHarnesses := make(map[string]*harnessSlot, len(ar.harnesses))
		for _, slot := range ar.harnesses {
			activeHarnesses[slot.cfg.ID] = slot
		}
		runtimes := make([]RuntimeStatus, 0, len(cfg.Harnesses))
		for _, hcfg := range cfg.Harnesses {
			if !hcfg.IsEnabled() {
				continue
			}
			slot, ok := activeHarnesses[hcfg.ID]
			if !ok {
				state := "stopped"
				errText := ""
				if ferr := ar.failedHarnesses[hcfg.ID]; ferr != "" {
					state = "failed"
					errText = ferr
				}
				runtimes = append(runtimes, RuntimeStatus{
					ID:       hcfg.ID,
					PluginID: hcfg.PluginID,
					State:    state,
					Error:    errText,
				})
				continue
			}
			state := "running"
			var bannedPtr *int64
			if now.Before(slot.bannedUntil) {
				state = "banned"
				bannedPtr = new(slot.bannedUntil.UnixMilli())
			}
			inUse := selectedSlot != nil && selectedSlot == slot
			var snap *harness.QuotaSnapshot
			var qErr string
			if includeQuota {
				qr := liveQuotas[quotaCacheKey{agentID: ar.id, harnessID: slot.cfg.ID}]
				snap = qr.snapshot
				qErr = qr.errMsg
			}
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
		act := AgentActivity{
			ID:       cfg.ID,
			Name:     cfg.Name,
			Mode:     cfg.Mode,
			State:    agentState,
			Reason:   agentReason,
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
	for _, fa := range failedAgents {
		cfg := fa.cfg
		channels := make([]ChannelStatus, 0, len(cfg.Channels))
		for _, ccfg := range cfg.Channels {
			if !ccfg.IsEnabled() {
				continue
			}
			link := linksCopy[channelLinkKey{agentID: cfg.ID, channelID: ccfg.ID}]
			errText := link.lastError
			if errText == "" {
				errText = fa.reason
			}
			cs := ChannelStatus{
				ID:       ccfg.ID,
				PluginID: ccfg.PluginID,
				State:    "failed",
				Identity: link.identity,
				Failures: link.failures,
				Error:    errText,
			}
			if link.connectedAtMs > 0 {
				cs.ConnectedAtMs = new(link.connectedAtMs)
			}
			if link.receivedAtMs > 0 {
				cs.ReceivedAtMs = new(link.receivedAtMs)
			}
			channels = append(channels, cs)
		}
		runtimes := make([]RuntimeStatus, 0, len(cfg.Harnesses))
		for _, hcfg := range cfg.Harnesses {
			if !hcfg.IsEnabled() {
				continue
			}
			runtimes = append(runtimes, RuntimeStatus{
				ID:       hcfg.ID,
				PluginID: hcfg.PluginID,
				State:    "failed",
				Error:    fa.reason,
			})
		}
		act := AgentActivity{
			ID:       cfg.ID,
			Name:     cfg.Name,
			Mode:     cfg.Mode,
			State:    "failed",
			Reason:   fa.reason,
			Usage:    usageMap[cfg.ID],
			SaidAtMs: nowMs,
			Channels: channels,
			Runtimes: runtimes,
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

// SnapshotQuotas returns live quota reports for all agents (or a single agent matched
// exactly by ID or Name, F53/F54) with no stale-cache fallback.
func (o *Orchestrator) SnapshotQuotas(ctx context.Context, agentFilter string, _ bool) []AgentQuotaReport {
	liveQuotas := o.quotaWatcher.readLive(ctx, agentFilter)
	activities := o.SnapshotActivity(ctx, false)
	out := make([]AgentQuotaReport, 0, len(activities))
	for _, a := range activities {
		if agentFilter != "" && a.ID != agentFilter && a.Name != agentFilter {
			continue
		}
		runtimes := make([]RuntimeStatus, len(a.Runtimes))
		copy(runtimes, a.Runtimes)
		for i := range runtimes {
			qr := liveQuotas[quotaCacheKey{agentID: a.ID, harnessID: runtimes[i].ID}]
			runtimes[i].Quota = qr.snapshot
			runtimes[i].QuotaError = qr.errMsg
		}
		out = append(out, AgentQuotaReport{
			AgentID:   a.ID,
			AgentName: a.Name,
			Runtimes:  runtimes,
		})
	}
	return out
}

// InspectAgentHarnesses probes all matching harnesses live with a 10s budget and no caching
// (0.3 parity F53, management.py INSPECT_TIMEOUT = 10; NEVER called on OpenSession hot path).
func (o *Orchestrator) InspectAgentHarnesses(ctx context.Context, agentFilter string, _ bool) ([]HarnessInspectReport, error) {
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
			res := o.inspectSlot(ctx, j.ar, j.slot)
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

func (o *Orchestrator) inspectSlot(ctx context.Context, ar *agentRuntime, slot *harnessSlot) harness.InspectResult {
	ar.mu.Lock()
	ad := slot.adapter
	wsDir := ar.workspaceDir
	ar.mu.Unlock()

	if ad == nil {
		return harness.InspectResult{Available: false, Error: "harness adapter not running"}
	}
	ictx, cancel := context.WithTimeout(ctx, defaultInspectTimeout)
	defer cancel()
	res, err := ad.Inspect(ictx, wsDir)
	if err != nil && res.Error == "" {
		res.Error = err.Error()
	}
	return res
}
