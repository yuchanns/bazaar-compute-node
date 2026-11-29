package config_test

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

func TestFileStoreOptimisticConcurrencyAndSecretMasking(t *testing.T) {
	store := config.NewFileStore(t.TempDir())

	cfg, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Revision != 0 || cfg.Version != config.CurrentVersion {
		t.Fatalf("unexpected default config: %+v", cfg)
	}

	cfg.Agents = []config.AgentConfig{
		{
			ID:                 config.NewAgentID(),
			Name:               "Alpha",
			Mode:               config.ModeDangerousIndividual,
			IdleTimeoutSeconds: 600,
			Channels:           []config.PluginConfig{{ID: "ch-1", PluginID: "mock-channel", Options: map[string]any{"token": "secret-123"}}},
			Harnesses:          []config.PluginConfig{{ID: "h-1", PluginID: "mock-harness"}},
		},
	}

	saved, err := store.Save(cfg, 0)
	if err != nil {
		t.Fatalf("save rev 0: %v", err)
	}
	if saved.Revision != 1 {
		t.Fatalf("expected revision 1, got %d", saved.Revision)
	}
	// dangerous_individual auto-normalizes sandbox to danger-full-access.
	if saved.Agents[0].Sandbox != config.SandboxDangerFullAccess {
		t.Fatalf("expected danger-full-access, got %s", saved.Agents[0].Sandbox)
	}

	// Stale revision must fail with ErrRevisionConflict.
	if _, err := store.Save(saved, 0); !errors.Is(err, config.ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict, got %v", err)
	}

	// Secret masking & preservation (0.3 F58 parity: omitted or "***" preserves; nil clears; "" passes through).
	masked := config.MaskSecrets(saved.Agents[0].Channels[0].Options, []string{"token"})
	if masked["token"] != "***" {
		t.Fatalf("expected masked token, got %v", masked["token"])
	}
	merged := config.MergePreservingSecrets(
		saved.Agents[0].Channels[0].Options,
		map[string]any{"region": "global"},
		[]string{"token"},
	)
	if merged["token"] != "secret-123" || merged["region"] != "global" {
		t.Fatalf("secret merge failed: %+v", merged)
	}
	cleared := config.MergePreservingSecrets(
		saved.Agents[0].Channels[0].Options,
		map[string]any{"token": nil, "region": "global"},
		[]string{"token"},
	)
	if _, exists := cleared["token"]; exists || cleared["region"] != "global" {
		t.Fatalf("explicit nil must clear secret: %+v", cleared)
	}
}

func TestFileStoreConcurrentSaveSerializesRevisionCheck(t *testing.T) {
	store := config.NewFileStore(t.TempDir())

	makeCfg := func(name string) config.Config {
		return config.Config{
			Version: config.CurrentVersion,
			Agents: []config.AgentConfig{{
				ID:        config.NewAgentID(),
				Name:      name,
				Mode:      config.ModeSession,
				Sandbox:   config.SandboxWorkspaceWrite,
				Channels:  []config.PluginConfig{{ID: "c1", PluginID: "mock-ch"}},
				Harnesses: []config.PluginConfig{{ID: "h1", PluginID: "mock-h"}},
			}},
		}
	}

	// Seed revision 1.
	if _, err := store.Save(makeCfg("Seed"), 0); err != nil {
		t.Fatalf("seed save: %v", err)
	}

	const writers = 8
	var okCount, conflictCount atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			<-start
			_, err := store.Save(makeCfg(fmt.Sprintf("Writer-%d", i)), 1)
			switch {
			case err == nil:
				okCount.Add(1)
			case errors.Is(err, config.ErrRevisionConflict):
				conflictCount.Add(1)
			default:
				t.Errorf("writer %d unexpected error: %v", i, err)
			}
		})
	}
	close(start)
	wg.Wait()

	if okCount.Load() != 1 || conflictCount.Load() != writers-1 {
		t.Fatalf("expected exactly 1 success and %d revision conflicts, got ok=%d conflicts=%d", writers-1, okCount.Load(), conflictCount.Load())
	}
	finalCfg, err := store.Load()
	if err != nil {
		t.Fatalf("load final config: %v", err)
	}
	if finalCfg.Revision != 2 {
		t.Fatalf("expected final revision 2, got %d", finalCfg.Revision)
	}
}
