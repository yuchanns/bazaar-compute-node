package config_test

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/BurntSushi/toml"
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

	// Secret masking & preservation.
	masked := config.MaskSecrets(saved.Agents[0].Channels[0].Options, []string{"token"})
	if masked["token"] != "***" {
		t.Fatalf("expected masked token, got %v", masked["token"])
	}
	merged := config.MergePreservingSecrets(
		saved.Agents[0].Channels[0].Options,
		map[string]any{"token": "", "region": "global"},
		[]string{"token"},
	)
	if merged["token"] != "secret-123" || merged["region"] != "global" {
		t.Fatalf("secret merge failed: %+v", merged)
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

func TestFileStoreSavePreservesExtraHostSections(t *testing.T) {
	store := config.NewFileStore(t.TempDir())
	seed := `version = 1
revision = 1
log_level = "debug"

[logging]
dir = "/var/log/bcn"
level = "debug"
format = "text"
retention_days = 14
`
	if err := os.WriteFile(store.Path, []byte(seed), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := store.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg.Agents = []config.AgentConfig{{
		ID:        config.NewAgentID(),
		Name:      "KeepLog",
		Mode:      config.ModeSession,
		Sandbox:   config.SandboxWorkspaceWrite,
		Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "mock-ch"}},
		Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "mock-h"}},
	}}
	saved, err := store.Save(cfg, 1)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if saved.Revision != 2 {
		t.Fatalf("expected revision 2, got %d", saved.Revision)
	}

	raw, err := os.ReadFile(store.Path)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		config.Config
		LogLevel string `toml:"log_level"`
		Logging  struct {
			Dir           string `toml:"dir"`
			Level         string `toml:"level"`
			Format        string `toml:"format"`
			RetentionDays int    `toml:"retention_days"`
		} `toml:"logging"`
	}
	if _, err := toml.Decode(string(raw), &doc); err != nil {
		t.Fatalf("re-decode saved config.toml: %v\n%s", err, string(raw))
	}
	if doc.LogLevel != "debug" || doc.Logging.Dir != "/var/log/bcn" || doc.Logging.Format != "text" || doc.Logging.RetentionDays != 14 {
		t.Fatalf("extra host sections were lost on Save: %+v\nraw:\n%s", doc, string(raw))
	}
	if len(doc.Agents) != 1 || doc.Agents[0].Name != "KeepLog" || !strings.Contains(string(raw), "KeepLog") {
		t.Fatalf("saved agent missing: %+v", doc.Agents)
	}
}
