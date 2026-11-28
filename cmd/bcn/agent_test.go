package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func TestAgentCommandsHonorBootstrapConfigSource(t *testing.T) {
	home := t.TempDir()
	customCfgPath := filepath.Join(t.TempDir(), "custom-business-config.toml")

	bootContent := "[config_source]\ntype = \"file\"\npath = \"" + filepath.ToSlash(customCfgPath) + "\"\n"
	if err := os.WriteFile(filepath.Join(home, "bootstrap.toml"), []byte(bootContent), 0o600); err != nil {
		t.Fatal(err)
	}

	out, _, err := runCLI(home, "", false, "agent", "add",
		"--name", "CustomSourceBot",
		"--channel", "mock-ch",
		"--harness", "mock-h",
	)
	if err != nil {
		t.Fatalf("agent add failed: %v", err)
	}
	if !strings.Contains(out, "Created agent CustomSourceBot") {
		t.Fatalf("unexpected add output: %s", out)
	}

	if _, err := os.Stat(filepath.Join(home, "config.toml")); !os.IsNotExist(err) {
		t.Fatalf("expected default config.toml not to be written when bootstrap.toml overrides path")
	}
	loadedCfg, err := (&config.FileStore{Path: customCfgPath}).Load()
	if err != nil {
		t.Fatalf("expected custom config path %s to be readable: %v", customCfgPath, err)
	}
	if len(loadedCfg.Agents) != 1 || loadedCfg.Agents[0].IdleTimeoutSeconds != 0 {
		t.Fatalf("expected default --idle-timeout 0 (0.3 parity), got %+v", loadedCfg.Agents)
	}

	listOut, _, err := runCLI(home, "", false, "agent", "list")
	if err != nil || !strings.Contains(listOut, "CustomSourceBot") {
		t.Fatalf("agent list did not read custom bootstrap source: out=%q err=%v", listOut, err)
	}

	if _, _, err := runCLI(home, "", false, "agent", "edit", "CustomSourceBot", "--name", "RenamedBot"); err != nil {
		t.Fatalf("agent edit failed: %v", err)
	}
	listOut, _, err = runCLI(home, "", false, "agent", "list")
	if err != nil || !strings.Contains(listOut, "RenamedBot") {
		t.Fatalf("agent list missing renamed agent: out=%q err=%v", listOut, err)
	}

	if _, _, err := runCLI(home, "", false, "agent", "remove", "RenamedBot"); err != nil {
		t.Fatalf("agent remove failed: %v", err)
	}
	listOut, _, err = runCLI(home, "", false, "agent", "list")
	if err != nil || !strings.Contains(listOut, "No agents configured.") {
		t.Fatalf("expected empty agent list after remove, got out=%q err=%v", listOut, err)
	}
}

func TestAgentQuotaAndInspectCLIOffline(t *testing.T) {
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)

	z, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(`
id = "h-cli-q"
name = "CLIQuota"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["inspect", "quota"]
`),
		"index.lua": []byte(`
			local json = require("bazaar.json")
			local time = require("bazaar.time")
			local M = {}
			function M.inspect()
				return { available = true, version = "3.1.0", models = { { id = "m1", name = "Model 1" } }, skills = { { name = "s1" } }, mcpServers = json.array() }
			end
			function M.readQuota()
				return { observedAtMs = time.nowMs(), windows = { { key = "5h", label = "Core", remainingPercent = 87, durationSeconds = 18000 } } }
			end
			function M.openSession() return { sessionId = "s" } end
			function M.startTurn() end
			function M.cancelTurn() end
			function M.closeSession() end
			return M
		`),
	})
	if err != nil {
		t.Fatal(err)
	}
	zp := filepath.Join(zips, "h-cli-q.zip")
	if err := os.WriteFile(zp, z, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(t.Context(), plugin.InstallOptions{ArchivePath: zp, Source: "local:" + zp}); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default()
	cfg.Agents = []config.AgentConfig{{
		ID:        "ag-cli",
		Name:      "QuotaCLI",
		Mode:      config.ModeSession,
		Sandbox:   config.SandboxWorkspaceWrite,
		Channels:  []config.PluginConfig{{ID: "c1", PluginID: "mock-ch"}},
		Harnesses: []config.PluginConfig{{ID: "h1", PluginID: "h-cli-q"}},
	}}
	if _, err := config.NewFileStore(home).Save(cfg, 0); err != nil {
		t.Fatal(err)
	}

	qOut, _, err := runCLI(home, "", false, "agent", "quota", "QuotaCLI")
	if err != nil {
		t.Fatalf("agent quota failed: %v", err)
	}
	if !strings.Contains(qOut, "Core 5h") || !strings.Contains(qOut, "87%") {
		t.Fatalf("unexpected agent quota output:\n%s", qOut)
	}

	iOut, _, err := runCLI(home, "", false, "agent", "inspect", "QuotaCLI")
	if err != nil {
		t.Fatalf("agent inspect failed: %v", err)
	}
	if !strings.Contains(iOut, "3.1.0") || !strings.Contains(iOut, "true") {
		t.Fatalf("unexpected agent inspect output:\n%s", iOut)
	}
}

func TestRenderQuotaReportsDisplaysStaleRefreshErrors(t *testing.T) {
	observedMs := time.Now().Add(-10 * time.Minute).UnixMilli()
	reports := []orchestrator.AgentQuotaReport{{
		AgentID:   "ag-1",
		AgentName: "StaleBot",
		Runtimes: []orchestrator.RuntimeStatus{{
			ID:       "h1",
			PluginID: "h-mock",
			State:    "running",
			Quota: &harness.QuotaSnapshot{
				ObservedAtMs: observedMs,
				Windows: []harness.QuotaWindow{{
					Label:            "Primary",
					RemainingPercent: 72,
					DurationMinutes:  new(300),
				}},
			},
			QuotaError: "context deadline exceeded",
		}},
	}}

	var buf bytes.Buffer
	if err := renderQuotaReports(&buf, reports); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "running (stale)") || !strings.Contains(out, "error: context deadline exceeded") || !strings.Contains(out, "cached ") || !strings.Contains(out, "72%") {
		t.Fatalf("expected stale warning, error message, cached timestamp, and retained window in output:\n%s", out)
	}
	summary := summarizeRuntimesQuota(reports[0].Runtimes)
	if !strings.Contains(summary, "stale") || !strings.Contains(summary, "72%") {
		t.Fatalf("expected inline quota summary to indicate stale cached snapshot, got %q", summary)
	}
}

func TestAgentAddEdit03ParityAndLipglossRendering(t *testing.T) {
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)

	installStub := func(id, kind string) {
		t.Helper()
		var code string
		if kind == "channel" {
			code = `return { connect = function() end, send = function() end, disconnect = function() end }`
		} else {
			code = `return { openSession = function() return { sessionId = "s" } end, startTurn = function() end, cancelTurn = function() end, closeSession = function() end }`
		}
		zp := makeCLIPluginZip(t, zips, id+".zip",
			`id = "` + id + `"
name = "` + id + `"
kind = "` + kind + `"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`,
			code,
		)
		if _, err := store.Install(t.Context(), plugin.InstallOptions{ArchivePath: zp, Source: "local:" + zp}); err != nil {
			t.Fatalf("install %s: %v", id, err)
		}
	}
	installStub("channel-telegram", "channel")
	installStub("channel-lark", "channel")
	installStub("harness-antigravity", "harness")
	installStub("harness-codex", "harness")

	out, _, err := runCLI(home, "", false, "agent", "add",
		"--name", "有马佳奈",
		"--channel", "telegram",
		"--harness", "antigravity",
		"--harness", "codex",
		"--set", "agent.mode=dangerous_individual",
		"--set", "agent.idle_timeout=600",
		"--set", "channel.botToken=123456:ABC#secret",
		"--set", "harness.0.model=gemini-4-neon",
		"--set", "harness.0.startupTimeoutSec=120",
		"--set", "harness.0.env=FOO=bar",
		"--set", "harness.0.env=BAZ=qux",
		"--set", "harness.0.extra.flag=true",
		"--set", "harness.0.meta={k = 1}",
		"--set", "harness.1.model=gpt-5.4",
	)
	if err != nil {
		t.Fatalf("agent add failed: %v", err)
	}
	if !strings.Contains(out, "Created agent 有马佳奈") {
		t.Fatalf("unexpected add output: %s", out)
	}

	cfg, err := config.NewFileStore(home).Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Agents) != 1 {
		t.Fatalf("expected 1 agent, got %d", len(cfg.Agents))
	}
	ag := cfg.Agents[0]
	if ag.Mode != config.ModeDangerousIndividual || ag.Sandbox != config.SandboxDangerFullAccess || ag.IdleTimeoutSeconds != 600 {
		t.Fatalf("unexpected agent settings: %+v", ag)
	}
	if len(ag.Channels) != 1 || ag.Channels[0].PluginID != "channel-telegram" || ag.Channels[0].Options["botToken"] != "123456:ABC#secret" {
		t.Fatalf("unexpected channels: %+v", ag.Channels)
	}
	if len(ag.Harnesses) != 2 || ag.Harnesses[0].PluginID != "harness-antigravity" || ag.Harnesses[1].PluginID != "harness-codex" {
		t.Fatalf("unexpected harnesses: %+v", ag.Harnesses)
	}
	if ag.Harnesses[0].Options["startupTimeoutSec"] != int64(120) {
		t.Fatalf("expected integer startupTimeoutSec=120, got %T %v", ag.Harnesses[0].Options["startupTimeoutSec"], ag.Harnesses[0].Options["startupTimeoutSec"])
	}
	envMap, _ := ag.Harnesses[0].Options["env"].(map[string]any)
	if envMap["FOO"] != "bar" || envMap["BAZ"] != "qux" {
		t.Fatalf("expected merged harness env map, got %+v", envMap)
	}
	metaMap, _ := ag.Harnesses[0].Options["meta"].(map[string]any)
	if metaMap["k"] != int64(1) {
		t.Fatalf("expected inline table meta.k=1, got %+v", metaMap)
	}

	_, _, err = runCLI(home, "", false, "agent", "edit", "有马佳奈",
		"--channel", "telegram",
		"--channel", "lark",
		"--harness", "codex",
		"--harness", "antigravity",
		"--set", "channel.1.appId=cli_demo",
		"--unset", "harness.1.extra.flag",
	)
	if err != nil {
		t.Fatalf("agent edit reorder failed: %v", err)
	}
	cfg, err = config.NewFileStore(home).Load()
	if err != nil {
		t.Fatal(err)
	}
	ag = cfg.Agents[0]
	if len(ag.Channels) != 2 || ag.Channels[0].Options["botToken"] != "123456:ABC#secret" || ag.Channels[1].PluginID != "channel-lark" || ag.Channels[1].Options["appId"] != "cli_demo" {
		t.Fatalf("expected preserved telegram token and new lark appId, got %+v", ag.Channels)
	}
	if len(ag.Harnesses) != 2 || ag.Harnesses[0].PluginID != "harness-codex" || ag.Harnesses[0].Options["model"] != "gpt-5.4" {
		t.Fatalf("expected codex moved to index 0 preserving model, got %+v", ag.Harnesses)
	}
	if ag.Harnesses[1].PluginID != "harness-antigravity" || ag.Harnesses[1].Options["model"] != "gemini-4-neon" {
		t.Fatalf("expected antigravity moved to index 1 preserving model, got %+v", ag.Harnesses)
	}
	if extra, _ := ag.Harnesses[1].Options["extra"].(map[string]any); extra != nil {
		if _, exists := extra["flag"]; exists {
			t.Fatalf("expected harness.1.extra.flag to be unset, got %+v", extra)
		}
	}

	if _, _, err := runCLI(home, "", false, "agent", "edit", "有马佳奈",
		"--set", "harness.0.enabled=false",
		"--set", "lark.enabled=false",
	); err != nil {
		t.Fatalf("agent edit disable failed: %v", err)
	}
	cfg, err = config.NewFileStore(home).Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agents[0].Harnesses[0].IsEnabled() || cfg.Agents[0].Channels[1].IsEnabled() {
		t.Fatalf("expected harness[0] and lark disabled, got harnesses=%+v channels=%+v", cfg.Agents[0].Harnesses, cfg.Agents[0].Channels)
	}
	if _, _, err := runCLI(home, "", false, "agent", "edit", "有马佳奈",
		"--unset", "harness.0.enabled",
		"--unset", "lark.enabled",
	); err != nil {
		t.Fatalf("agent edit unset enabled failed: %v", err)
	}
	cfg, err = config.NewFileStore(home).Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agents[0].Harnesses[0].Enabled != nil || !cfg.Agents[0].Harnesses[0].IsEnabled() || cfg.Agents[0].Channels[1].Enabled != nil || !cfg.Agents[0].Channels[1].IsEnabled() {
		t.Fatalf("expected unset enabled to restore nil/true default, got harnesses=%+v channels=%+v", cfg.Agents[0].Harnesses, cfg.Agents[0].Channels)
	}

	for _, badSet := range []string{"agent.id=foo", "harness.kind=codex", "harness.9.model=x"} {
		if _, _, err := runCLI(home, "", false, "agent", "edit", "有马佳奈", "--set", badSet); err == nil {
			t.Fatalf("expected error for --set %s", badSet)
		}
	}
	if _, _, err := runCLI(home, "", false, "agent", "edit", "有马佳奈", "--set", "harness.0.model=a", "--set", "harness.0.model=b"); err == nil {
		t.Fatal("expected duplicate --set error")
	}

	plainList, _, err := runCLI(home, "", false, "agent", "list")
	if err != nil {
		t.Fatalf("agent list (plain) failed: %v", err)
	}
	if strings.Contains(plainList, "\x1b[") {
		t.Fatalf("expected zero ANSI escapes in non-TTY output:\n%q", plainList)
	}
	for _, want := range []string{"有马佳奈", "channel-telegram, channel-lark", "harness-codex, harness-antigravity", "offline"} {
		if !strings.Contains(plainList, want) {
			t.Fatalf("expected %q in plain list:\n%s", want, plainList)
		}
	}

	styledList, _, err := runCLI(home, "", true, "agent", "list")
	if err != nil {
		t.Fatalf("agent list (styled) failed: %v", err)
	}
	if !strings.Contains(styledList, "\x1b[") || !strings.Contains(styledList, "╭") {
		t.Fatalf("expected lipgloss styled rounded table in TTY mode:\n%q", styledList)
	}

	rmOut, _, err := runCLI(home, "", false, "agent", "remove", "有马佳奈")
	if err != nil {
		t.Fatalf("agent remove failed: %v", err)
	}
	if !strings.Contains(rmOut, "Workspace and data preserved.") {
		t.Fatalf("expected workspace preservation notice, got:\n%s", rmOut)
	}
}

func TestAgentReviewOneAndTwoArgParity(t *testing.T) {
	home := t.TempDir()
	cfg := config.Default()
	cfg.Agents = []config.AgentConfig{{
		ID:        "ag-rev",
		Name:      "ReviewBot",
		Mode:      config.ModeSession,
		Sandbox:   config.SandboxWorkspaceWrite,
		Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "channel-telegram"}},
		Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "harness-codex"}},
	}}
	if _, err := config.NewFileStore(home).Save(cfg, 0); err != nil {
		t.Fatal(err)
	}

	db, err := storage.Open(t.Context(), storage.Target{
		Driver: storage.DialectSQLite,
		DSN:    filepath.Join(home, "node.sqlite3"),
	})
	if err != nil {
		t.Fatal(err)
	}
	store := conversation.NewStore(db)
	r1, err := store.RecordInbound(t.Context(), "ag-rev", "ch-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:100:0",
		Target:          "telegram:1:100:0",
		Kind:            "dm",
		DisplayName:     "Alice",
		ProviderMsgID:   "m1",
		SenderID:        "u1",
		SenderHandle:    "alice",
		SenderName:      "Alice",
		SenderType:      conversation.SenderHuman,
		Body:            "hello",
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := store.RecordInbound(t.Context(), "ag-rev", "ch-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:200:0",
		Target:          "telegram:1:200:0",
		Kind:            "dm",
		DisplayName:     "Bob",
		ProviderMsgID:   "m2",
		SenderID:        "u2",
		SenderHandle:    "bob",
		SenderName:      "Bob",
		SenderType:      conversation.SenderHuman,
		Body:            "hi",
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	c1, c2 := r1.Conversation, r2.Conversation
	_ = db.Close()

	listOut, _, err := runCLI(home, "", false, "agent", "review", "list", "ReviewBot")
	if err != nil {
		t.Fatalf("review list failed: %v", err)
	}
	if !strings.Contains(listOut, c1.ID) || !strings.Contains(listOut, c2.ID) {
		t.Fatalf("expected both conversations in review list:\n%s", listOut)
	}

	out1, _, err := runCLI(home, "", false, "agent", "review", "approve", c1.ID)
	if err != nil {
		t.Fatalf("1-arg review approve failed: %v", err)
	}
	if !strings.Contains(out1, "approved") {
		t.Fatalf("unexpected 1-arg approve output: %s", out1)
	}

	out2, _, err := runCLI(home, "", false, "agent", "review", "deny", "ReviewBot", c2.ID)
	if err != nil {
		t.Fatalf("2-arg review deny failed: %v", err)
	}
	if !strings.Contains(out2, "denied") {
		t.Fatalf("unexpected 2-arg deny output: %s", out2)
	}
}
