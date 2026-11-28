package bootstrap_test

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

func TestBootstrapFileAndSQLiteCompatAndPluginRejection(t *testing.T) {
	home := t.TempDir()
	bootPath := filepath.Join(home, "bootstrap.toml")

	// Existing local file + sqlite bootstrap.toml (e.g. written by bcn-migrate) continues to load cleanly.
	cfgPath := filepath.Join(home, "config.04.toml")
	dbPath := filepath.Join(home, "custom.sqlite3")
	if err := os.WriteFile(bootPath, []byte(`
[config_source]
type = "file"
path = "`+filepath.ToSlash(cfgPath)+`"

[db_resolver]
type = "sqlite"
dsn = "`+filepath.ToSlash(dbPath)+`"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := bootstrap.Load(home, "")
	if err != nil {
		t.Fatalf("Load file+sqlite bootstrap: %v", err)
	}
	if loaded.ConfigSource.Type != "file" || loaded.ConfigSource.Path != filepath.ToSlash(cfgPath) {
		t.Fatalf("unexpected config_source: %+v", loaded.ConfigSource)
	}
	if loaded.DBResolver.Type != "sqlite" || loaded.DBResolver.DSN != filepath.ToSlash(dbPath) {
		t.Fatalf("unexpected db_resolver: %+v", loaded.DBResolver)
	}

	// Removed plugin config_source / db_resolver and non-SQLite CLI drivers must fail fast with Go SDK guidance.
	for _, tc := range []struct {
		name    string
		doc     string
		wantSub string
	}{
		{
			name:    "plugin_config_source",
			doc:     "[config_source]\ntype = \"plugin\"\nplugin = \"my-cfg\"\n",
			wantSub: "bcn.WithConfigSource",
		},
		{
			name:    "plugin_db_resolver",
			doc:     "[db_resolver]\ntype = \"plugin\"\nplugin = \"my-db\"\n",
			wantSub: "bcn.WithDBSource",
		},
		{
			name:    "postgres_cli_rejected",
			doc:     "[db_resolver]\ntype = \"postgres\"\ndsn = \"postgres://localhost/bcn\"\n",
			wantSub: "bcn.WithDBSource",
		},
		{
			name:    "mysql_cli_rejected",
			doc:     "[db_resolver]\ntype = \"mysql\"\ndsn = \"user:pass@tcp(localhost)/bcn\"\n",
			wantSub: "bcn.WithDBSource",
		},
	} {
		if err := os.WriteFile(bootPath, []byte(tc.doc), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := bootstrap.Load(home, "")
		if err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
		if !strings.Contains(err.Error(), tc.wantSub) {
			t.Fatalf("%s: expected error mentioning %q, got %v", tc.name, tc.wantSub, err)
		}
	}
}

func TestFileConfigSourceLoadWatchAndSave(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	store := config.NewFileStore(home)
	src := &bootstrap.FileConfigSource{
		Store:        store,
		PollInterval: 20 * time.Millisecond,
	}
	defer src.Close()

	cfg, err := src.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg.DiscoveryTopic = "initial-topic"
	saved, err := src.Save(ctx, cfg, cfg.Revision)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}

	changed := make(chan config.Config, 1)
	if err := src.Watch(ctx, func(updated config.Config) {
		select {
		case changed <- updated:
		default:
		}
	}); err != nil {
		t.Fatalf("Watch: %v", err)
	}

	saved.DiscoveryTopic = "updated-topic"
	raw, err := config.EncodeTOML(saved)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.Path, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-changed:
		if got.DiscoveryTopic != "updated-topic" {
			t.Fatalf("expected updated-topic, got %q", got.DiscoveryTopic)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for FileConfigSource watch update")
	}
}

func TestBootstrapLoggingConfigDefaultsCustomAndValidation(t *testing.T) {
	home := t.TempDir()

	// Missing bootstrap.toml returns defaults.
	def, err := bootstrap.Load(home, "")
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if def.Logging.Dir != filepath.Join(home, "logs") {
		t.Fatalf("expected default log dir %s, got %s", filepath.Join(home, "logs"), def.Logging.Dir)
	}
	if def.Logging.Level != "info" || def.LogLevel != "info" || def.Logging.Format != "json" || def.Logging.RetentionDays != 7 {
		t.Fatalf("unexpected default logging config: %+v", def.Logging)
	}
	if maxB, err := def.Logging.MaxSizeBytes(); err != nil || maxB != 20*1024*1024 {
		t.Fatalf("expected default 20MiB, got %d (err=%v)", maxB, err)
	}

	// Custom [logging] with relative dir, size unit, retention, text format, and level precedence over legacy log_level.
	bootPath := filepath.Join(home, "bootstrap.toml")
	if err := os.WriteFile(bootPath, []byte(`
log_level = "error"

[logging]
dir = "custom-logs"
level = "debug"
format = "text"
max_size = "50MB"
retention_days = 14
`), 0o600); err != nil {
		t.Fatal(err)
	}
	custom, err := bootstrap.Load(home, "")
	if err != nil {
		t.Fatalf("Load custom: %v", err)
	}
	if custom.Logging.Dir != filepath.Join(home, "custom-logs") {
		t.Fatalf("expected relative dir resolved against homeDir, got %q", custom.Logging.Dir)
	}
	if custom.Logging.Level != "debug" || custom.LogLevel != "debug" {
		t.Fatalf("expected [logging].level to take precedence over log_level, got %+v", custom)
	}
	if lvl, err := custom.Logging.SlogLevel(); err != nil || lvl != slog.LevelDebug {
		t.Fatalf("expected slog.LevelDebug, got %v (err=%v)", lvl, err)
	}
	if custom.Logging.Format != "text" || custom.Logging.RetentionDays != 14 {
		t.Fatalf("unexpected custom logging fields: %+v", custom.Logging)
	}
	if maxB, err := custom.Logging.MaxSizeBytes(); err != nil || maxB != 50*1000*1000 {
		t.Fatalf("expected 50MB = 50000000, got %d (err=%v)", maxB, err)
	}

	// Legacy top-level log_level still works when [logging].level is omitted.
	if err := os.WriteFile(bootPath, []byte("log_level = \"warn\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	legacy, err := bootstrap.Load(home, "")
	if err != nil {
		t.Fatalf("Load legacy log_level: %v", err)
	}
	if legacy.Logging.Level != "warn" || legacy.LogLevel != "warn" {
		t.Fatalf("expected legacy log_level inherited, got %+v", legacy)
	}

	// Invalid values fail fast.
	for _, tc := range []struct {
		name string
		doc  string
	}{
		{"bad_level", "[logging]\nlevel = \"verbose\"\n"},
		{"bad_format", "[logging]\nformat = \"xml\"\n"},
		{"bad_max_size", "[logging]\nmax_size = \"-5MB\"\n"},
		{"zero_retention", "[logging]\nretention_days = 0\n"},
	} {
		if err := os.WriteFile(bootPath, []byte(tc.doc), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := bootstrap.Load(home, ""); err == nil {
			t.Fatalf("%s: expected validation error, got nil", tc.name)
		}
	}
}
