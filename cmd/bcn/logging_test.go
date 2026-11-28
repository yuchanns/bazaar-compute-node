package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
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
		if name == prefix+".log" {
			continue // skip symlink on Unix
		}
		if strings.HasPrefix(name, prefix+".") && strings.HasSuffix(name, ".log") {
			p := filepath.Join(dir, name)
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", p, err)
			}
			if len(raw) > 0 {
				files = append(files, p)
				combined.Write(raw)
			}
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
		return
	}
	time.Sleep(50 * time.Millisecond)
}

func TestOpenNodeLoggerJSONAndTextWithSlogFiltering(t *testing.T) {
	jsonDir := t.TempDir()
	logger, closer, err := openNodeLogger(bootstrap.LoggingConfig{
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
	textLogger, textCloser, err := openNodeLogger(bootstrap.LoggingConfig{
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

func TestOpenServiceLogWriterRotatesBySizeDayAndPrunesExpired(t *testing.T) {
	dir := t.TempDir()

	// Seed an old rotated file (older than 3-day retention) and an unrelated file that must survive.
	expired := filepath.Join(dir, "service.2020-01-01T00-00-00.log")
	if err := os.WriteFile(expired, []byte("old\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().AddDate(0, 0, -10)
	if err := os.Chtimes(expired, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(dir, "keep.txt")
	if err := os.WriteFile(unrelated, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	w, err := openRotatingFileWriter(bootstrap.LoggingConfig{
		Dir:           dir,
		MaxSize:       "32B",
		RetentionDays: 3,
	}, serviceLogFilename)
	if err != nil {
		t.Fatalf("openRotatingFileWriter: %v", err)
	}

	if _, err := w.Write([]byte("012345678901234567890123456789012345\n")); err != nil {
		t.Fatal(err)
	}
	// Cross a 1s timestamp boundary AND simulate day rollover to exercise both size and daily rotation.
	time.Sleep(1100 * time.Millisecond)
	w.mu.Lock()
	w.curDay = "2020-01-01"
	w.mu.Unlock()

	if _, err := w.Write([]byte("second-file-after-rotation\n")); err != nil {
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

	waitForCondition(t, 2*time.Second, func() bool {
		_, err := os.Stat(expired)
		return os.IsNotExist(err)
	}, "expired service log archive to be pruned")

	if _, err := os.Stat(unrelated); err != nil {
		t.Fatalf("unrelated file should not be pruned: %v", err)
	}
	files, _ := readRotatedLogContent(t, dir, "service")
	if len(files) < 2 {
		t.Fatalf("expected rotation to produce at least 2 service.*.log files, got %v", files)
	}
}
