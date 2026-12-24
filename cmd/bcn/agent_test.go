package main

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

func TestParametersFollow03(t *testing.T) {
	current := map[string]any{
		"name":    "kana",
		"channel": []any{map[string]any{"kind": "telegram", "token_env": "TG"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	got, err := parameters(current, "", []string{"lark", "telegram"}, nil,
		[]string{"channel.1.token_env=TG2", "harness.env=KEY=SRC", "harness.env=OTHER=SRC2", "agent.idle_timeout=30", "agent.mode=session"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"name":         "kana",
		"mode":         "session",
		"idle_timeout": int64(30),
		"channel":      []any{map[string]any{"kind": "lark"}, map[string]any{"kind": "telegram", "token_env": "TG2"}},
		"harness":      []any{map[string]any{"kind": "codex", "env": map[string]any{"KEY": "SRC", "OTHER": "SRC2"}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
	if current["channel"].([]any)[0].(map[string]any)["token_env"] != "TG" {
		t.Fatal("current was modified")
	}
	for _, bad := range []string{"agent.id=x", "channel.kind=x", "nope", "harness.env=x", "channel.3.x=1"} {
		if _, err := parameters(current, "", nil, nil, []string{bad}); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

func TestLocalEditChecksSnapshotRevision(t *testing.T) {
	n := node{home: t.TempDir()}
	ctx := context.Background()

	initial := config.Agent{
		Name:    "kana",
		Mode:    "session",
		Channel: []config.Provider{{"kind": "telegram"}},
		Harness: []config.Provider{{"kind": "codex", "model": "gpt-5"}},
	}
	if _, err := n.local(ctx, nil, func(cfg config.Config) (config.Config, config.Agent, error) {
		return cfg.Add(initial)
	}); err != nil {
		t.Fatal(err)
	}

	snap1, rev1, err := n.load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cur1, err := snap1.Select("kana")
	if err != nil {
		t.Fatal(err)
	}
	staleValues, err := parameters(config.AgentToLua(cur1), "", nil, nil, []string{"agent.mode=dangerous_individual"})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate an intervening edit that commits before staleValues is saved.
	if _, err := n.local(ctx, &rev1, func(cfg config.Config) (config.Config, config.Agent, error) {
		return cfg.Edit("kana", func(a *config.Agent) { a.Name = "arima" })
	}); err != nil {
		t.Fatal(err)
	}

	// Saving staleValues against rev1 must fail with ErrConflict instead of clobbering the intervening rename.
	staleAgent, err := agentFromValues(staleValues)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.local(ctx, &rev1, func(cfg config.Config) (config.Config, config.Agent, error) {
		return cfg.Edit("arima", func(a *config.Agent) { *a = staleAgent })
	}); !errors.Is(err, config.ErrConflict) {
		t.Fatalf("stale local edit err = %v, want ErrConflict", err)
	}

	after, err := n.agents(ctx)
	if err != nil || len(after) != 1 || after[0].Name != "arima" || after[0].Mode != "session" {
		t.Fatalf("intervening edit was clobbered: %+v %v", after, err)
	}

	// Non-numeric idle_timeout such as "30s" must be rejected rather than silently saved as 0.
	badValues, err := parameters(config.AgentToLua(after[0]), "", nil, nil, []string{"agent.idle_timeout=30s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := agentFromValues(badValues); err == nil {
		t.Fatal("agentFromValues accepted non-numeric idle_timeout=30s")
	}
}

func TestAgentListActivityFormatting(t *testing.T) {
	if got := compactTokens(999); got != "999" {
		t.Fatalf("compactTokens(999) = %q", got)
	}
	if got := compactTokens(1500); got != "2K" {
		t.Fatalf("compactTokens(1500) = %q", got)
	}
	if got := compactTokens(2_400_000); got != "2.4M" {
		t.Fatalf("compactTokens(2_400_000) = %q", got)
	}
	if got := formatTodayUsage(map[string]any{"input": int64(12000), "output": int64(340), "cached": int64(5000), "cost": 0.42}); got != "12K/340/5K/$0.42" {
		t.Fatalf("formatTodayUsage = %q", got)
	}
	if got := formatTodayUsage(nil); got != "0/0/0" {
		t.Fatalf("formatTodayUsage(nil) = %q", got)
	}
	now := time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC)
	sameDay := time.Date(2026, 12, 1, 9, 5, 4, 0, time.UTC).UnixMilli()
	prevDay := time.Date(2026, 11, 30, 23, 59, 59, 0, time.UTC).UnixMilli()
	if got := formatEventClock(sameDay, now); got != "09:05:04" {
		t.Fatalf("sameDay clock = %q", got)
	}
	if got := formatEventClock(prevDay, now); got != "2026-11-30 23:59:59" {
		t.Fatalf("prevDay clock = %q", got)
	}

	// Offline agent list prints all 6 columns with state "offline".
	n := node{home: t.TempDir()}
	if _, err := n.local(context.Background(), nil, func(cfg config.Config) (config.Config, config.Agent, error) {
		return cfg.Add(config.Agent{
			Name:    "kana",
			Mode:    "session",
			Channel: []config.Provider{{"kind": "telegram"}},
			Harness: []config.Provider{{"kind": "codex"}},
		})
	}); err != nil {
		t.Fatal(err)
	}
	cmd := agentCommand(&n)
	var outBuf bytes.Buffer
	cmd.SetOut(&outBuf)
	cmd.SetArgs([]string{"list"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	out := outBuf.String()
	for _, want := range []string{"Name", "Channels", "Harnesses", "State", "Today", "Last event", "kana", "telegram", "codex", "offline"} {
		if !strings.Contains(out, want) {
			t.Fatalf("agent list output missing %q:\n%s", want, out)
		}
	}
}
