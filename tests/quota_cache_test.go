package tests

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

type quotaProbeHarness struct {
	name     string
	revision string
	capsFn   func(opts map[any]any) map[string]any
	readFn   func(inst bcn.Instance, opts map[any]any) any

	mu         sync.Mutex
	optsByInst map[string]map[any]any
	starts     atomic.Int64
	reads      atomic.Int64
	readsByKey map[string]int
}

func newQuotaProbeHarness(name, revision string, capsFn func(opts map[any]any) map[string]any, readFn func(inst bcn.Instance, opts map[any]any) any) *quotaProbeHarness {
	return &quotaProbeHarness{
		name:       name,
		revision:   revision,
		capsFn:     capsFn,
		readFn:     readFn,
		optsByInst: map[string]map[any]any{},
		readsByKey: map[string]int{},
	}
}

type quotaProbeHandler struct {
	h    *quotaProbeHarness
	inst bcn.Instance
}

func (p *quotaProbeHandler) Close() error { return nil }

func (p *quotaProbeHandler) Call(_ context.Context, command string, args []any) ([]any, error) {
	switch command {
	case "start":
		var opts map[any]any
		if len(args) > 1 {
			opts, _ = args[1].(map[any]any)
		}
		p.h.mu.Lock()
		p.h.optsByInst[p.inst.ID] = opts
		p.h.mu.Unlock()
		p.h.starts.Add(1)
		return []any{p.h.capsFn(opts)}, nil
	case "read_quota":
		p.h.mu.Lock()
		opts := p.h.optsByInst[p.inst.ID]
		scope, _ := opts["scope"].(string)
		p.h.readsByKey[scope]++
		p.h.mu.Unlock()
		p.h.reads.Add(1)
		return []any{p.h.readFn(p.inst, opts)}, nil
	default:
		return nil, nil
	}
}

func (h *quotaProbeHarness) plugin() bcn.Plugin {
	return &bcn.GoPlugin{
		Name:     h.name,
		Kind:     bcn.KindHarness,
		Revision: h.revision,
		New: func(_ context.Context, inst bcn.Instance, _ bcn.Peer) (bcn.Handler, error) {
			return &quotaProbeHandler{h: h, inst: inst}, nil
		},
	}
}

func (h *quotaProbeHarness) readsForScope(scope string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.readsByKey[scope]
}

func sampleQuota(label string, remaining float64) map[string]any {
	return map[string]any{
		"observed_at_ms": int64(1700000000000),
		"windows": []any{
			map[string]any{
				"name":             label,
				"duration_minutes": int64(300),
				"remaining_pct":    remaining,
			},
		},
	}
}

func runtimeQuotaLabel(t *testing.T, activity map[string]any, agentID string, runtimeIdx int) (string, bool) {
	t.Helper()
	snap, ok := activity[agentID].(map[string]any)
	if !ok {
		t.Fatalf("missing agent %s in activity: %#v", agentID, activity)
	}
	rts, ok := snap["runtimes"].([]any)
	if !ok || runtimeIdx >= len(rts) {
		t.Fatalf("agent %s runtimes = %#v, want index %d", agentID, snap["runtimes"], runtimeIdx)
	}
	rt, ok := rts[runtimeIdx].(map[string]any)
	if !ok {
		t.Fatalf("runtime[%d] = %#v", runtimeIdx, rts[runtimeIdx])
	}
	q, ok := rt["quota"].(map[string]any)
	if !ok || q == nil {
		return "", false
	}
	wins, ok := q["windows"].([]any)
	if !ok || len(wins) == 0 {
		t.Fatalf("runtime[%d].quota.windows = %#v, want non-empty array", runtimeIdx, q["windows"])
	}
	w0, ok := wins[0].(map[string]any)
	if !ok {
		t.Fatalf("window[0] = %#v", wins[0])
	}
	name, _ := w0["name"].(string)
	return name, true
}

func TestSupervisorQuotaDedupCacheAndIsolation(t *testing.T) {
	ch := &testChannel{prepared: map[string]map[any]any{}}

	alpha := newQuotaProbeHarness("alpha", "1",
		func(opts map[any]any) map[string]any {
			scope, _ := opts["scope"].(string)
			if scope == "" {
				scope = "default"
			}
			return map[string]any{"quota": true, "quota_key": scope}
		},
		func(_ bcn.Instance, opts map[any]any) any {
			scope, _ := opts["scope"].(string)
			if scope == "" {
				scope = "default"
			}
			return sampleQuota("alpha:"+scope, 80)
		},
	)
	beta := newQuotaProbeHarness("beta", "1",
		func(_ map[any]any) map[string]any {
			return map[string]any{"quota": true, "quota_key": "default"}
		},
		func(_ bcn.Instance, _ map[any]any) any {
			return sampleQuota("beta:default", 55)
		},
	)
	legacy := newQuotaProbeHarness("legacy", "1",
		func(_ map[any]any) map[string]any {
			// Omit quota_key to verify backward-compatible per-instance reads.
			return map[string]any{"quota": true}
		},
		func(inst bcn.Instance, _ map[any]any) any {
			return sampleQuota("legacy:"+inst.Agent, 40)
		},
	)
	empty := newQuotaProbeHarness("empty", "1",
		func(_ map[any]any) map[string]any {
			return map[string]any{"quota": true, "quota_key": "default"}
		},
		func(_ bcn.Instance, _ map[any]any) any {
			return nil
		},
	)
	noquota := newQuotaProbeHarness("noquota", "1",
		func(_ map[any]any) map[string]any {
			return map[string]any{"quota": false}
		},
		func(_ bcn.Instance, _ map[any]any) any {
			return sampleQuota("unexpected", 100)
		},
	)

	socket, node, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(alpha.plugin()),
		bcn.WithPlugin(beta.plugin()),
		bcn.WithPlugin(legacy.plugin()),
		bcn.WithPlugin(empty.plugin()),
		bcn.WithPlugin(noquota.plugin()),
	)

	addAgent := func(name string, harnesses []any) string {
		t.Helper()
		res, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name":    name,
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": harnesses,
		})
		if err != nil {
			t.Fatalf("add %s: %v", name, err)
		}
		m, ok := res.(map[string]any)
		if !ok {
			t.Fatalf("add %s = %#v", name, res)
		}
		id, _ := m["id"].(string)
		if id == "" {
			t.Fatalf("add %s missing id: %#v", name, m)
		}
		return id
	}

	agentA := addAgent("AgentA", []any{
		map[string]any{"kind": "alpha", "scope": "default", "tag": "m1"},
		map[string]any{"kind": "alpha", "scope": "default", "tag": "m2"},
		map[string]any{"kind": "alpha", "scope": "acct2", "tag": "m3"},
		map[string]any{"kind": "beta"},
		map[string]any{"kind": "legacy"},
		map[string]any{"kind": "empty"},
		map[string]any{"kind": "noquota"},
	})
	agentB := addAgent("AgentB", []any{
		map[string]any{"kind": "alpha", "scope": "default", "tag": "m4"},
		map[string]any{"kind": "legacy"},
		map[string]any{"kind": "empty"},
	})

	callActivity := func() map[string]any {
		t.Helper()
		raw, err := node.Call(t.Context(), bcn.Request{Service: "agent-activity", Method: "agents"})
		if err != nil {
			t.Fatalf("agent-activity.agents: %v", err)
		}
		m, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("agent-activity.agents = %#v, want map", raw)
		}
		return m
	}

	// First call: cross-agent & intra-agent dedup by (kind, quota_key).
	act1 := callActivity()
	if got := alpha.readsForScope("default"); got != 1 {
		t.Fatalf("alpha default reads = %d, want 1 (3 shared instances collapsed)", got)
	}
	if got := alpha.readsForScope("acct2"); got != 1 {
		t.Fatalf("alpha acct2 reads = %d, want 1", got)
	}
	if got := beta.reads.Load(); got != 1 {
		t.Fatalf("beta reads = %d, want 1 (isolated from alpha default)", got)
	}
	if got := legacy.reads.Load(); got != 2 {
		t.Fatalf("legacy reads = %d, want 2 (no quota_key stays per-instance)", got)
	}
	if got := empty.reads.Load(); got != 1 {
		t.Fatalf("empty reads = %d, want 1 (2 shared nil instances collapsed)", got)
	}
	if got := noquota.reads.Load(); got != 0 {
		t.Fatalf("noquota reads = %d, want 0", got)
	}

	// Verify every runtime entry received its matching quota.
	for _, tc := range []struct {
		agent string
		idx   int
		want  string
		ok    bool
	}{
		{agentA, 0, "alpha:default", true},
		{agentA, 1, "alpha:default", true},
		{agentA, 2, "alpha:acct2", true},
		{agentA, 3, "beta:default", true},
		{agentA, 4, "legacy:" + agentA, true},
		{agentA, 5, "", false},
		{agentA, 6, "", false},
		{agentB, 0, "alpha:default", true},
		{agentB, 1, "legacy:" + agentB, true},
		{agentB, 2, "", false},
	} {
		got, has := runtimeQuotaLabel(t, act1, tc.agent, tc.idx)
		if has != tc.ok || got != tc.want {
			t.Fatalf("act1[%s].runtimes[%d] quota = (%q, %v), want (%q, %v)", tc.agent, tc.idx, got, has, tc.want, tc.ok)
		}
	}

	// Second call within TTL: zero additional read_quota calls (including nil cache hit).
	act2 := callActivity()
	if alpha.reads.Load() != 2 || beta.reads.Load() != 1 || legacy.reads.Load() != 2 || empty.reads.Load() != 1 {
		t.Fatalf("expected full cache hit on second call, got reads alpha=%d beta=%d legacy=%d empty=%d",
			alpha.reads.Load(), beta.reads.Load(), legacy.reads.Load(), empty.reads.Load())
	}
	if got, has := runtimeQuotaLabel(t, act2, agentB, 0); !has || got != "alpha:default" {
		t.Fatalf("cached act2[%s].runtimes[0] = (%q, %v), want (alpha:default, true)", agentB, got, has)
	}

	// Config change invalidates cache so the next call fetches fresh quotas.
	if _, err := remote(socket, "agent-configuration", "edit", agentB, map[string]any{
		"id":      agentB,
		"name":    "AgentB-Updated",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{
			map[string]any{"kind": "alpha", "scope": "default", "tag": "m4"},
			map[string]any{"kind": "legacy"},
			map[string]any{"kind": "empty"},
		},
	}); err != nil {
		t.Fatalf("edit AgentB: %v", err)
	}
	_ = callActivity()
	if alpha.reads.Load() != 4 || beta.reads.Load() != 2 || legacy.reads.Load() != 4 || empty.reads.Load() != 2 {
		t.Fatalf("expected cache invalidation after edit, got reads alpha=%d beta=%d legacy=%d empty=%d",
			alpha.reads.Load(), beta.reads.Load(), legacy.reads.Load(), empty.reads.Load())
	}
}

func TestSupervisorQuotaSingleflightAndPluginReload(t *testing.T) {
	ch := &testChannel{prepared: map[string]map[any]any{}}

	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	alphaV1 := newQuotaProbeHarness("alpha", "1",
		func(_ map[any]any) map[string]any {
			return map[string]any{"quota": true, "quota_key": "default"}
		},
		func(_ bcn.Instance, _ map[any]any) any {
			entered <- struct{}{}
			<-release
			return sampleQuota("alpha:v1", 70)
		},
	)
	betaV1 := newQuotaProbeHarness("beta", "1",
		func(_ map[any]any) map[string]any {
			return map[string]any{"quota": true, "quota_key": "default"}
		},
		func(_ bcn.Instance, _ map[any]any) any {
			return sampleQuota("beta:v1", 90)
		},
	)

	chPlug := ch.plugin("telegram")
	betaPlug := betaV1.plugin()
	socket, node, _ := startNode(t, &memory{},
		bcn.WithPlugin(chPlug),
		bcn.WithPlugin(alphaV1.plugin()),
		bcn.WithPlugin(betaPlug),
	)

	addAgent := func(name string) string {
		t.Helper()
		res, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name":    name,
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{
				map[string]any{"kind": "alpha"},
				map[string]any{"kind": "beta"},
			},
		})
		if err != nil {
			t.Fatalf("add %s: %v", name, err)
		}
		return res.(map[string]any)["id"].(string)
	}
	id1 := addAgent("SF1")
	id2 := addAgent("SF2")

	// Fire 3 concurrent agent-activity.agents calls while alpha's single read_quota is in flight.
	const callers = 3
	results := make([]map[string]any, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			raw, err := node.Call(t.Context(), bcn.Request{Service: "agent-activity", Method: "agents"})
			if err != nil {
				errs[idx] = err
				return
			}
			results[idx] = raw.(map[string]any)
		}(i)
	}

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for alpha read_quota to start")
	}
	// Give concurrent callers time to hit supervisor and join the singleflight.
	time.Sleep(100 * time.Millisecond)
	if got := alphaV1.reads.Load(); got != 1 {
		t.Fatalf("expected 1 in-flight alpha read_quota across %d concurrent callers, got %d", callers, got)
	}
	close(release)
	wg.Wait()

	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d failed: %v", i, errs[i])
		}
		for _, id := range []string{id1, id2} {
			if got, has := runtimeQuotaLabel(t, results[i], id, 0); !has || got != "alpha:v1" {
				t.Fatalf("caller %d agent %s alpha quota = (%q, %v), want (alpha:v1, true)", i, id, got, has)
			}
			if got, has := runtimeQuotaLabel(t, results[i], id, 1); !has || got != "beta:v1" {
				t.Fatalf("caller %d agent %s beta quota = (%q, %v), want (beta:v1, true)", i, id, got, has)
			}
		}
	}
	if alphaV1.reads.Load() != 1 || betaV1.reads.Load() != 1 {
		t.Fatalf("total reads after singleflight: alpha=%d beta=%d, want 1 and 1", alphaV1.reads.Load(), betaV1.reads.Load())
	}

	// Hot-reload ONLY alpha to revision 2: alpha cache must invalidate while beta stays cached.
	alphaV2 := newQuotaProbeHarness("alpha", "2",
		func(_ map[any]any) map[string]any {
			return map[string]any{"quota": true, "quota_key": "default"}
		},
		func(_ bcn.Instance, _ map[any]any) any {
			return sampleQuota("alpha:v2", 65)
		},
	)
	if err := node.Apply(t.Context(), chPlug, alphaV2.plugin(), betaPlug); err != nil {
		t.Fatalf("node.Apply alpha v2: %v", err)
	}
	waitFor(t, func() bool {
		return alphaV2.starts.Load() == 2
	})

	raw, err := node.Call(t.Context(), bcn.Request{Service: "agent-activity", Method: "agents"})
	if err != nil {
		t.Fatalf("agent-activity.agents after reload: %v", err)
	}
	act := raw.(map[string]any)
	for _, id := range []string{id1, id2} {
		if got, has := runtimeQuotaLabel(t, act, id, 0); !has || got != "alpha:v2" {
			t.Fatalf("post-reload agent %s alpha quota = (%q, %v), want (alpha:v2, true)", id, got, has)
		}
		if got, has := runtimeQuotaLabel(t, act, id, 1); !has || got != "beta:v1" {
			t.Fatalf("post-reload agent %s beta quota = (%q, %v), want (beta:v1, true)", id, got, has)
		}
	}
	if alphaV2.reads.Load() != 1 {
		t.Fatalf("alphaV2 reads = %d, want 1", alphaV2.reads.Load())
	}
	if betaV1.reads.Load() != 1 {
		t.Fatalf("betaV1 reads = %d, want 1 (must remain cached across alpha-only reload)", betaV1.reads.Load())
	}
}
