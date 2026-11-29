package v03_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn-migrate/internal/v03"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

// Verifies I21 + Opus 5.5 migration parity:
// 1) Official 0.3 short names (telegram/lark/wecom/antigravity/codex/claudecode/starlink)
//    resolve to canonical 0.4 plugin IDs WITHOUT InstalledPlugins populated!
// 2) Windows PowerShell (.ps1) `--env-file` syntax (`$env:FOO = 'bar''baz'`) resolves cleanly.
// 3) Legacy v0.2 config fallbacks (`[node.server]`, `sandbox_mode`, `runtime.idle_timeout`) convert cleanly.
func TestMigrateOfficialShortNamesWithoutInstalledPluginsAndPS1EnvAndV02Fallbacks(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	ps1Env := filepath.Join(t.TempDir(), "bcn.env.ps1")
	if err := os.WriteFile(ps1Env, []byte("$env:TG_TOK = 'tg''secret' # inline credential comment\n$env:WC_TOK = \"wc-secret\" # double-quoted comment\n$env:SL_TOK = 'sl#secret' # hash inside quotes\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	legacyCfg := `
version = "5"

[node.server]
url = "https://starlink.example.com"
token_env = "SL_TOK"

[[agents]]
id = "ag-short"
name = "Aqua"
mode = "dangerous_individual"
sandbox_mode = "full-access"

  [agents.runtime]
  idle_timeout = 1800

  [[agents.channels]]
  id = "tg-1"
  kind = "telegram"
  token_env = "TG_TOK"

  [[agents.channels]]
  id = "wc-1"
  kind = "wecom"
  token_env = "WC_TOK"

  [[agents.channels]]
  id = "lk-1"
  kind = "lark"
  app_id = "cli_123"

  [[agents.harnesses]]
  id = "agy-1"
  kind = "antigravity"

  [[agents.harnesses]]
  id = "cdx-1"
  kind = "codex"

  [[agents.harnesses]]
  id = "cc-1"
  kind = "claudecode"
`
	if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	// Intentionally pass NO InstalledPlugins to prove I21 built-in fallback map works cleanly.
	report, err := v03.Run(ctx, v03.Options{
		FromDir: srcDir,
		ToDir:   dstDir,
		EnvFile: ps1Env,
	})
	if err != nil {
		t.Fatalf("v03.Run: %v", err)
	}
	if report == nil {
		t.Fatal("expected non-nil migration report")
	}

	migrated, err := config.NewFileStore(dstDir).Load()
	if err != nil {
		t.Fatalf("load migrated config: %v", err)
	}

	if len(migrated.Bridges) != 1 || migrated.Bridges[0].PluginID != "bridge-starlink" {
		t.Fatalf("expected bridge-starlink from [node.server], got %+v", migrated.Bridges)
	}
	if migrated.Bridges[0].Options["token"] != "sl#secret" {
		t.Fatalf("expected PS1 env SL_TOK resolved to sl#secret, got %#v", migrated.Bridges[0].Options)
	}

	if len(migrated.Agents) != 1 {
		t.Fatalf("expected 1 migrated agent, got %d", len(migrated.Agents))
	}
	ag := migrated.Agents[0]
	if ag.Sandbox != config.SandboxDangerFullAccess {
		t.Fatalf("expected sandbox_mode=full-access -> danger-full-access, got %q", ag.Sandbox)
	}
	if ag.IdleTimeoutSeconds != 1800 {
		t.Fatalf("expected runtime.idle_timeout=1800, got %d", ag.IdleTimeoutSeconds)
	}

	wantChanPlugins := map[string]string{
		"tg-1": "channel-telegram",
		"wc-1": "channel-wecom",
		"lk-1": "channel-lark",
	}
	for _, ch := range ag.Channels {
		if want := wantChanPlugins[ch.ID]; ch.PluginID != want {
			t.Fatalf("channel %q: got plugin_id=%q, want %q", ch.ID, ch.PluginID, want)
		}
		if ch.ID == "tg-1" && ch.Options["token"] != "tg'secret" {
			t.Fatalf("expected PS1 doubled single quote resolved to tg'secret, got %#v", ch.Options["token"])
		}
		if ch.ID == "wc-1" && ch.Options["token"] != "wc-secret" {
			t.Fatalf("expected PS1 WC_TOK resolved to wc-secret, got %#v", ch.Options["token"])
		}
	}

	wantHarnPlugins := map[string]string{
		"agy-1": "harness-antigravity",
		"cdx-1": "harness-codex",
		"cc-1":  "harness-claudecode",
	}
	for _, h := range ag.Harnesses {
		if want := wantHarnPlugins[h.ID]; h.PluginID != want {
			t.Fatalf("harness %q: got plugin_id=%q, want %q", h.ID, h.PluginID, want)
		}
	}
}

// Independent audit verification test from @gobugobot (R05a / I20):
// Escaped space before '#' in POSIX .env must NOT start an inline comment.
func TestMigratePOSIXEscapedSpaceBeforeHashAndLiterals(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ name, line, want string }{
		{"literal_n", `TOK="alpha\nbeta"`, `alpha\nbeta`},
		{"quoted_space", `TOK='alpha ' # comment`, "alpha "},
		{"escaped_space", `TOK=alpha\ `, "alpha "},
		{"escaped_space_before_hash", `TOK=alpha\ #suffix`, "alpha #suffix"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcDir := t.TempDir()
			dstDir := t.TempDir()
			envFile := filepath.Join(t.TempDir(), "audit.env")
			if err := os.WriteFile(envFile, []byte(tc.line+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			legacyCfg := `
version = "5"

[[agents]]
id = "ag"
name = "Ag"
mode = "session"

  [[agents.channels]]
  id = "tg"
  kind = "telegram"
  token_env = "TOK"

  [[agents.harnesses]]
  id = "agy"
  kind = "antigravity"
`
			if err := os.WriteFile(filepath.Join(srcDir, "config.toml"), []byte(legacyCfg), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := v03.Run(ctx, v03.Options{FromDir: srcDir, ToDir: dstDir, EnvFile: envFile}); err != nil {
				t.Fatalf("v03.Run: %v", err)
			}
			cfg, err := config.NewFileStore(dstDir).Load()
			if err != nil {
				t.Fatalf("load migrated config: %v", err)
			}
			if len(cfg.Agents) != 1 || len(cfg.Agents[0].Channels) != 1 {
				t.Fatalf("unexpected migrated config: %+v", cfg)
			}
			got := cfg.Agents[0].Channels[0].Options["token"]
			if got != tc.want {
				t.Fatalf("migrated POSIX env token got %q want %q", got, tc.want)
			}
		})
	}
}
