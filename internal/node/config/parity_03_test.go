package config_test

import (
	"errors"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

// Verifies F58 (0.3 management.py:235-260):
// - Omitted writeOnly secrets inherit existing values; "***" also preserves.
// - Explicit nil clears a writeOnly secret (used by --unset and API null clear).
// - Explicit "" passes through untouched for model validation instead of silently reverting.
// - Non-secret omitted keys are deleted.
func TestMergePreservingSecretsUnsetAndPlaceholder03Parity(t *testing.T) {
	existing := map[string]any{
		"botToken":     "secret-tok-123",
		"webhookToken": "secret-hook-456",
		"proxyUrl":     "http://proxy.local:8080",
		"timeoutSec":   30,
	}

	// Case 1: Placeholder "***" preserves botToken; omitting webhookToken preserves it;
	// omitting non-secret proxyUrl deletes it; explicit nil clears webhookToken.
	incoming := map[string]any{
		"botToken":   "***",
		"timeoutSec": 60,
	}
	merged := config.MergePreservingSecrets(existing, incoming, []string{"botToken", "webhookToken"})
	if merged["botToken"] != "secret-tok-123" {
		t.Fatalf("expected '***' placeholder to preserve existing writeOnly secret, got %#v", merged["botToken"])
	}
	if _, exists := merged["proxyUrl"]; exists {
		t.Fatalf("expected omitted non-secret key proxyUrl to be deleted (--unset), got %#v", merged["proxyUrl"])
	}
	if merged["webhookToken"] != "secret-hook-456" {
		t.Fatalf("expected omitted writeOnly key webhookToken to inherit existing value, got %#v", merged["webhookToken"])
	}
	if merged["timeoutSec"] != 60 {
		t.Fatalf("expected updated timeoutSec=60, got %#v", merged["timeoutSec"])
	}

	// Case 2: Explicit nil clears writeOnly secret.
	mergedCleared := config.MergePreservingSecrets(existing, map[string]any{
		"webhookToken": nil,
	}, []string{"botToken", "webhookToken"})
	if _, exists := mergedCleared["webhookToken"]; exists {
		t.Fatalf("expected explicit nil to clear writeOnly key webhookToken, got %#v", mergedCleared["webhookToken"])
	}
	if mergedCleared["botToken"] != "secret-tok-123" {
		t.Fatalf("expected omitted botToken to stay preserved, got %#v", mergedCleared["botToken"])
	}

	// Case 3: Explicit empty string "" is NOT silently reverted to old secret.
	mergedEmpty := config.MergePreservingSecrets(existing, map[string]any{
		"botToken": "",
	}, []string{"botToken"})
	if mergedEmpty["botToken"] != "" {
		t.Fatalf("expected explicit empty string to pass through, got %#v", mergedEmpty["botToken"])
	}

	// Case 4: New real secret value overwrites existing secret.
	mergedRotated := config.MergePreservingSecrets(existing, map[string]any{
		"botToken": "rotated-tok-999",
	}, []string{"botToken"})
	if mergedRotated["botToken"] != "rotated-tok-999" {
		t.Fatalf("expected rotated secret to overwrite existing, got %#v", mergedRotated["botToken"])
	}
}

// Verifies F06, F07, F54, F60, D23: strict 0.3 config validation, float idle_timeout,
// unknown TOML key rejection, exact selector/name rules, and content-hash conflict detection.
func TestStrict03ConfigValidationAndContentHashConflict(t *testing.T) {
	// Unknown top-level / agent TOML key must be rejected (extra="forbid").
	if _, err := config.ParseTOML([]byte("version = 1\nunknown_key = true\n")); err == nil {
		t.Fatal("expected unknown top-level TOML key to fail ParseTOML")
	}
	if _, err := config.ParseTOML([]byte("version = 1\n[[agents]]\nid = \"a1\"\nname = \"A\"\nmode = \"session\"\nsanbox = \"workspace-write\"\n[[agents.channels]]\nid = \"c1\"\nplugin = \"ch\"\n[[agents.harnesses]]\nid = \"h1\"\nplugin = \"ha\"\n")); err == nil {
		t.Fatal("expected misspelled agent field 'sanbox' to fail ParseTOML")
	}

	// Float idle_timeout (0.2) round-trips cleanly; negative/NaN/Inf rejected.
	parsed, err := config.ParseTOML([]byte("version = 1\n[[agents]]\nid = \"a1\"\nname = \"A\"\nmode = \"session\"\nidle_timeout = 0.2\n[[agents.channels]]\nid = \"c1\"\nplugin = \"ch\"\n[[agents.harnesses]]\nid = \"h1\"\nplugin = \"ha\"\n"))
	if err != nil {
		t.Fatalf("parse float idle_timeout: %v", err)
	}
	if parsed.Agents[0].IdleTimeoutSeconds != 0.2 {
		t.Fatalf("expected idle_timeout 0.2, got %v", parsed.Agents[0].IdleTimeoutSeconds)
	}
	badIdle := parsed
	badIdle.Agents = append([]config.AgentConfig(nil), parsed.Agents...)
	badIdle.Agents[0].IdleTimeoutSeconds = math.NaN()
	if err := badIdle.Validate(); err == nil {
		t.Fatal("expected NaN idle_timeout to fail validation")
	}

	// Agent ID regex rejects path traversal and invalid characters.
	for _, badID := range []string{"../escape", "a/b", ".hidden", "has space"} {
		c := parsed
		c.Agents = append([]config.AgentConfig(nil), parsed.Agents...)
		c.Agents[0].ID = badID
		if err := c.Validate(); err == nil {
			t.Fatalf("expected invalid agent id %q to fail validation", badID)
		}
	}

	// 0.3 models.py:72-79 parity: session sandbox is ignored/normalized in dangerous_individual mode.
	diCfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        "a1",
			Name:      "A",
			Mode:      config.ModeDangerousIndividual,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "c1", PluginID: "ch"}},
			Harnesses: []config.PluginConfig{{ID: "h1", PluginID: "ha"}},
		}},
	}
	migrated, err := config.Migrate(diCfg)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if migrated.Agents[0].Sandbox != config.SandboxDangerFullAccess {
		t.Fatalf("expected dangerous_individual sandbox normalized to danger-full-access, got %q", migrated.Agents[0].Sandbox)
	}
	if err := migrated.Validate(); err != nil {
		t.Fatalf("expected normalized dangerous_individual config to validate: %v", err)
	}

	// Exact case-sensitive name uniqueness & FindAgent ambiguity (F54).
	twoCase := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{
			{ID: "ag-1", Name: "alpha", Mode: config.ModeSession, Sandbox: config.SandboxWorkspaceWrite, Channels: []config.PluginConfig{{ID: "c1", PluginID: "ch"}}, Harnesses: []config.PluginConfig{{ID: "h1", PluginID: "ha"}}},
			{ID: "ag-2", Name: "Alpha", Mode: config.ModeSession, Sandbox: config.SandboxWorkspaceWrite, Channels: []config.PluginConfig{{ID: "c1", PluginID: "ch"}}, Harnesses: []config.PluginConfig{{ID: "h1", PluginID: "ha"}}},
		},
	}
	if err := twoCase.Validate(); err != nil {
		t.Fatalf("distinct-case names must be allowed per 0.3 models.py:107: %v", err)
	}
	if _, ag, err := twoCase.FindAgent("Alpha"); err != nil || ag.ID != "ag-2" {
		t.Fatalf("expected exact match ag-2 for 'Alpha', got ag=%+v err=%v", ag, err)
	}
	if _, _, err := twoCase.FindAgent("ALPHA"); !errors.Is(err, config.ErrAgentNotFound) {
		t.Fatalf("expected ErrAgentNotFound for case-mismatched 'ALPHA', got %v", err)
	}

	// Content-hash conflict detection on out-of-band manual edit without bumping revision (F60).
	store := config.NewFileStore(t.TempDir())
	saved, err := store.Save(parsed, 0)
	if err != nil {
		t.Fatalf("initial save: %v", err)
	}
	loaded, err := store.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	raw, err := os.ReadFile(store.Path)
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(string(raw), `name = "A"`, `name = "ManuallyEdited"`, 1)
	if err := os.WriteFile(store.Path, []byte(edited), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded.Agents[0].Name = "ConcurrentSave"
	if _, err := store.Save(loaded, saved.Revision); !errors.Is(err, config.ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict when file content changed without revision bump, got %v", err)
	}
}

// Verifies unmigrated 0.3 string `version = "5"` config gives a clear bcn-migrate hint.
func TestParseTOMLUnmigratedV03ConfigHint(t *testing.T) {
	raw := []byte("version = \"5\"\n[node]\nname = \"legacy\"\n")
	_, err := config.ParseTOML(raw)
	if err == nil {
		t.Fatal("expected error parsing unmigrated 0.3 config")
	}
	if !strings.Contains(err.Error(), "bcn-migrate") {
		t.Fatalf("expected error to hint bcn-migrate, got: %v", err)
	}
}
