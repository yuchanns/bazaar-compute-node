package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
)

func TestRotatingFileWriterDailySizeAndRetention(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 11, 29, 23, 59, 0, 0, time.Local)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	setNow := func(next time.Time) {
		mu.Lock()
		now = next
		mu.Unlock()
	}

	// Seed an expired archive (older than 3-day retention) and an unrelated file that must survive pruning.
	expired := filepath.Join(dir, "bcn.log.2026-11-20")
	if err := os.WriteFile(expired, []byte("old\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(dir, "keep.txt")
	if err := os.WriteFile(unrelated, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	w, err := openRotatingFileWriter(dir, "bcn.log", 32, 3, clock)
	if err != nil {
		t.Fatalf("openRotatingFileWriter: %v", err)
	}
	defer w.Close()

	if _, err := os.Stat(expired); !os.IsNotExist(err) {
		t.Fatalf("expected expired archive to be pruned on open, stat err=%v", err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Fatalf("unrelated file should not be pruned: %v", err)
	}

	// First write fits under 32 bytes; second write triggers size rollover on same day (.2026-11-29.1).
	if _, err := w.Write([]byte("12345678901234567890\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("abcdefghijklmnopqrst\n")); err != nil {
		t.Fatal(err)
	}
	sizeArchive := filepath.Join(dir, "bcn.log.2026-11-29.1")
	if raw, err := os.ReadFile(sizeArchive); err != nil || string(raw) != "12345678901234567890\n" {
		t.Fatalf("expected size-rotated archive %s with first payload, got %q (err=%v)", sizeArchive, string(raw), err)
	}

	// Advance past midnight -> daily rollover (.2026-11-29) and write to fresh active file.
	setNow(time.Date(2026, 11, 30, 0, 1, 0, 0, time.Local))
	if _, err := w.Write([]byte("next-day-entry\n")); err != nil {
		t.Fatal(err)
	}
	dayArchive := filepath.Join(dir, "bcn.log.2026-11-29")
	if raw, err := os.ReadFile(dayArchive); err != nil || string(raw) != "abcdefghijklmnopqrst\n" {
		t.Fatalf("expected daily archive %s with previous active payload, got %q (err=%v)", dayArchive, string(raw), err)
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "bcn.log")); err != nil || string(raw) != "next-day-entry\n" {
		t.Fatalf("expected active log to contain next-day payload, got %q (err=%v)", string(raw), err)
	}

	// Advance 5 days later -> 2026-11-29 archives must be pruned under 3-day retention.
	setNow(time.Date(2026, 12, 5, 1, 0, 0, 0, time.Local))
	if _, err := w.Write([]byte("dec-5-entry\n")); err != nil {
		t.Fatal(err)
	}
	for _, old := range []string{sizeArchive, dayArchive, filepath.Join(dir, "bcn.log.2026-11-30")} {
		if _, err := os.Stat(old); !os.IsNotExist(err) {
			t.Fatalf("expected old archive %s to be pruned, stat err=%v", old, err)
		}
	}
}

func TestRotatingFileWriterStartupRotatesStaleDayAndSupportsConcurrency(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "service.log")
	if err := os.WriteFile(active, []byte("yesterday-output\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	yesterday := time.Date(2026, 11, 28, 12, 0, 0, 0, time.Local)
	if err := os.Chtimes(active, yesterday, yesterday); err != nil {
		t.Fatal(err)
	}

	today := time.Date(2026, 11, 29, 9, 0, 0, 0, time.Local)
	w, err := openRotatingFileWriter(dir, "service.log", 256, 7, func() time.Time { return today })
	if err != nil {
		t.Fatalf("openRotatingFileWriter: %v", err)
	}
	defer w.Close()

	if raw, err := os.ReadFile(filepath.Join(dir, "service.log.2026-11-28")); err != nil || string(raw) != "yesterday-output\n" {
		t.Fatalf("expected stale previous-day file rotated on startup, got %q (err=%v)", string(raw), err)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 20 {
				_, _ = w.Write([]byte("concurrent-line-0123456789\n"))
			}
		})
	}
	wg.Wait()

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := w.Write([]byte("after-close\n")); !os.IsTimeout(err) && err != os.ErrClosed {
		t.Fatalf("expected os.ErrClosed after Close, got %v", err)
	}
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
	logger.Warn("kept-warn", "source", "plugin", "plugin_id", "channel-telegram")
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}

	rawJSON, err := os.ReadFile(filepath.Join(jsonDir, nodeLogFilename))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawJSON)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 JSON log line after warn filter, got %d: %q", len(lines), string(rawJSON))
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("unmarshal slog JSON line: %v (%s)", err, lines[0])
	}
	if rec["msg"] != "kept-warn" || rec["level"] != "WARN" || rec["plugin_id"] != "channel-telegram" {
		t.Fatalf("unexpected JSON slog record: %+v", rec)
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
	rawText, err := os.ReadFile(filepath.Join(textDir, nodeLogFilename))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawText), "level=DEBUG") || !strings.Contains(string(rawText), "msg=hello-text") || !strings.Contains(string(rawText), "agent=kana") {
		t.Fatalf("unexpected text slog line: %q", string(rawText))
	}
}
