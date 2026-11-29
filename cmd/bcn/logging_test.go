package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

func readRotatedLogContent(t *testing.T, dir, prefix string) ([]string, string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var files []string
	var combined strings.Builder
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !isRotatedArchiveName(name, prefix+".", ".log") {
			continue
		}
		p := filepath.Join(dir, name)
		raw, err := os.ReadFile(p)
		if errors.Is(err, os.ErrNotExist) {
			continue // removed concurrently by async retention cleaner
		}
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", p, err)
		}
		if len(raw) > 0 {
			files = append(files, p)
			combined.Write(raw)
		}
	}
	return files, combined.String()
}

func waitForCondition(t *testing.T, timeout time.Duration, check func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func waitForRotateBackground(t *testing.T, dir, baseName string) {
	t.Helper()
	if runtime.GOOS != "windows" {
		waitForCondition(t, time.Second, func() bool {
			_, err := os.Lstat(filepath.Join(dir, baseName))
			return err == nil
		}, baseName+" symlink")
	}
	// Let phuslu/log's detached rotation symlink/cleaner goroutines settle before TempDir RemoveAll.
	time.Sleep(150 * time.Millisecond)
}

func TestOpenNodeLoggerJSONAndTextWithSlogFiltering(t *testing.T) {
	jsonDir := t.TempDir()
	logger, closer, err := openNodeLogger(LoggingConfig{
		Dir:           jsonDir,
		Level:         "warn",
		Format:        "json",
		MaxSize:       "1MiB",
		RetentionDays: 7,
	})
	if err != nil {
		t.Fatalf("openNodeLogger(json): %v", err)
	}
	logger.Info("filtered-out", "k", "v")
	logger.Warn("kept-warn", "source", "plugin", "plugin_id", "channel-telegram", "fields", map[string]any{"step": "boot"})
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	waitForRotateBackground(t, jsonDir, nodeLogFilename)

	files, rawJSON := readRotatedLogContent(t, jsonDir, "bcn")
	if len(files) < 1 {
		t.Fatalf("expected at least 1 non-empty bcn.*.log file in %s", jsonDir)
	}
	lines := strings.Split(strings.TrimSpace(rawJSON), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 JSON log line after warn filter, got %d: %q", len(lines), rawJSON)
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("unmarshal slog JSON line: %v (%s)", err, lines[0])
	}
	if rec["msg"] != "kept-warn" || rec["level"] != "WARN" || rec["plugin_id"] != "channel-telegram" {
		t.Fatalf("unexpected JSON slog record: %+v", rec)
	}
	fields, _ := rec["fields"].(map[string]any)
	if fields["step"] != "boot" {
		t.Fatalf("expected nested fields map preserved in JSON slog record, got %+v", rec)
	}

	textDir := t.TempDir()
	textLogger, textCloser, err := openNodeLogger(LoggingConfig{
		Dir:           textDir,
		Level:         "debug",
		Format:        "text",
		MaxSize:       "1MiB",
		RetentionDays: 7,
	})
	if err != nil {
		t.Fatalf("openNodeLogger(text): %v", err)
	}
	textLogger.Debug("hello-text", "agent", "kana")
	if err := textCloser.Close(); err != nil {
		t.Fatal(err)
	}
	waitForRotateBackground(t, textDir, nodeLogFilename)

	textFiles, rawText := readRotatedLogContent(t, textDir, "bcn")
	if len(textFiles) < 1 {
		t.Fatalf("expected at least 1 non-empty text bcn.*.log file in %s", textDir)
	}
	if !strings.Contains(rawText, "level=DEBUG") || !strings.Contains(rawText, "msg=hello-text") || !strings.Contains(rawText, "agent=kana") {
		t.Fatalf("unexpected text slog line: %q", rawText)
	}
}

func TestOpenRotatingFileWriterRotatesSameSecondAndPreservesLaunchdOutputs(t *testing.T) {
	dir := t.TempDir()
	oldTime := time.Now().AddDate(0, 0, -10)

	// Seed an expired timestamped archive (must be pruned) plus old launchd stdout/stderr files
	// and an unrelated file (all must be preserved regardless of age).
	expired := filepath.Join(dir, "service.2020-01-01T00-00-00.000000000.log")
	launchdOut := filepath.Join(dir, "service.out.log")
	launchdErr := filepath.Join(dir, "service.err.log")
	unrelated := filepath.Join(dir, "keep.txt")
	for _, p := range []string{expired, launchdOut, launchdErr, unrelated} {
		if err := os.WriteFile(p, []byte("old\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}

	w, err := openRotatingFileWriter(LoggingConfig{
		Dir:           dir,
		MaxSize:       "32B",
		RetentionDays: 3,
	}, "service.log")
	if err != nil {
		t.Fatalf("openRotatingFileWriter: %v", err)
	}

	// Write back-to-back size-exceeding payloads within the SAME second (no sleep) to verify
	// successive rotations produce distinct size-capped archive files.
	if _, err := w.Write([]byte("012345678901234567890123456789012345\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("abcdefghijklmnopqrstuvwxyz0123456789\n")); err != nil {
		t.Fatal(err)
	}

	// Simulate local midnight rollover to exercise the atomic CAS daily rotation path.
	w.nextMidnight.Store(time.Now().Add(-time.Second).UnixNano())
	if _, err := w.Write([]byte("next-day-rotated-payload\n")); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				_, _ = w.Write([]byte("concurrent-line\n"))
			}
		})
	}
	wg.Wait()

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitForRotateBackground(t, dir, "service.log")

	waitForCondition(t, 2*time.Second, func() bool {
		_, err := os.Stat(expired)
		return os.IsNotExist(err)
	}, "expired service log archive to be pruned")

	for _, mustKeep := range []string{launchdOut, launchdErr, unrelated} {
		if _, err := os.Stat(mustKeep); err != nil {
			t.Fatalf("companion file %s must NOT be pruned: %v", mustKeep, err)
		}
	}
	files, _ := readRotatedLogContent(t, dir, "service")
	if len(files) < 3 {
		t.Fatalf("expected same-second size rotations + daily rotation to produce at least 3 distinct archives, got %d: %v", len(files), files)
	}
}

func TestOpenNodeLoggerFailsFastWhenDestinationUnwritable(t *testing.T) {
	// Point Dir at a regular file so eager initialization fails across all OSes.
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openNodeLogger(LoggingConfig{Dir: notADir}); err == nil {
		t.Fatal("expected openNodeLogger to fail fast when log dir is not writable/directory")
	}
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		roDir := filepath.Join(t.TempDir(), "readonly-logs")
		if err := os.MkdirAll(roDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o700) })
		if _, _, err := openNodeLogger(LoggingConfig{Dir: roDir}); err == nil {
			t.Fatal("expected openNodeLogger to fail fast when existing log dir is read-only")
		}
	}
}

func TestLoadCLILoggingConfigFromConfigToml(t *testing.T) {
	home := t.TempDir()

	// Missing config.toml falls back to defaults.
	def, err := loadCLILoggingConfig(home, "")
	if err != nil {
		t.Fatalf("loadCLILoggingConfig default: %v", err)
	}
	if def.Dir != filepath.Join(home, "logs") || def.Level != "info" || def.Format != "json" || def.RetentionDays != 7 {
		t.Fatalf("unexpected default logging config: %+v", def)
	}

	// Custom [logging] table inside config.toml overrides defaults and resolves relative dir against home.
	cfgPath := filepath.Join(home, "config.toml")
	raw := `version = 1
[logging]
dir = "var/logs"
level = "debug"
format = "text"
max_size = "10MB"
retention_days = 14
`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	custom, err := loadCLILoggingConfig(home, "")
	if err != nil {
		t.Fatalf("loadCLILoggingConfig custom: %v", err)
	}
	if custom.Dir != filepath.Join(home, "var", "logs") || custom.Level != "debug" || custom.Format != "text" || custom.RetentionDays != 14 {
		t.Fatalf("unexpected custom logging config: %+v", custom)
	}

	// Invalid values fail fast.
	for _, bad := range []string{
		"[logging]\nlevel = \"verbose\"\n",
		"[logging]\nformat = \"xml\"\n",
		"[logging]\nmax_size = \"nope\"\n",
		"[logging]\nretention_days = 0\n",
	} {
		if err := os.WriteFile(cfgPath, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadCLILoggingConfig(home, ""); err == nil {
			t.Fatalf("expected invalid logging config %q to fail", bad)
		}
	}
}

func TestCLIConfigSourcePreservesLoggingSectionOnSave(t *testing.T) {
	home := t.TempDir()
	cfgPath := filepath.Join(home, "config.toml")
	seed := `version = 1
revision = 1

[logging]
dir = "var/logs"
level = "debug"
format = "text"
max_size = "10MB"
retention_days = 14
`
	if err := os.WriteFile(cfgPath, []byte(seed), 0o600); err != nil {
		t.Fatal(err)
	}

	src := newCLIConfigSource(cfgPath)
	cfg, err := src.Load(t.Context())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg.Agents = []bcn.AgentConfig{{
		ID:        bcn.NewAgentID(),
		Name:      "KeepLogging",
		Mode:      bcn.ModeSession,
		Sandbox:   bcn.SandboxWorkspaceWrite,
		Channels:  []bcn.PluginConfig{{ID: "ch-1", PluginID: "mock-ch"}},
		Harnesses: []bcn.PluginConfig{{ID: "h-1", PluginID: "mock-h"}},
	}}
	saved, err := src.Save(t.Context(), cfg, 1)
	if err != nil {
		t.Fatalf("Save add agent: %v", err)
	}
	if saved.Revision != 2 {
		t.Fatalf("expected revision 2, got %d", saved.Revision)
	}

	// [logging] must survive Save intact via cliConfigDoc composition.
	logCfg, err := loadCLILoggingConfig(home, "")
	if err != nil {
		t.Fatalf("loadCLILoggingConfig after add: %v", err)
	}
	if logCfg.Dir != filepath.Join(home, "var", "logs") || logCfg.Level != "debug" || logCfg.Format != "text" || logCfg.MaxSize != "10MB" || logCfg.RetentionDays != 14 {
		t.Fatalf("logging section lost or altered on Save: %+v", logCfg)
	}

	// Clearing all agents must remove [[agents]] while still preserving [logging].
	saved.Agents = nil
	saved2, err := src.Save(t.Context(), saved, 2)
	if err != nil {
		t.Fatalf("Save clear agents: %v", err)
	}
	if saved2.Revision != 3 || len(saved2.Agents) != 0 {
		t.Fatalf("expected revision 3 with 0 agents, got %+v", saved2)
	}
	reloaded, err := src.Load(t.Context())
	if err != nil || len(reloaded.Agents) != 0 {
		t.Fatalf("expected 0 agents on reload, got %+v err=%v", reloaded.Agents, err)
	}
	logCfg2, err := loadCLILoggingConfig(home, "")
	if err != nil || logCfg2.Level != "debug" || logCfg2.RetentionDays != 14 {
		t.Fatalf("logging section lost after clearing agents: %+v err=%v", logCfg2, err)
	}

	// When config.toml has no [logging], Save must NOT synthesize an empty [logging] table.
	plainPath := filepath.Join(t.TempDir(), "config.toml")
	plainSrc := newCLIConfigSource(plainPath)
	if _, err := plainSrc.Save(t.Context(), bcn.DefaultConfig(), 0); err != nil {
		t.Fatalf("Save plain config: %v", err)
	}
	plainRaw, err := os.ReadFile(plainPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plainRaw), "[logging]") {
		t.Fatalf("unexpected [logging] synthesized in plain config:\n%s", string(plainRaw))
	}
}
