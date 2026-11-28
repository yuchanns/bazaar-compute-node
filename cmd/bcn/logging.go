package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
)

const (
	nodeLogFilename    = "bcn.log"
	serviceLogFilename = "service.log"
)

var rotatedSuffixRe = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})(?:\.(\d+))?$`)

// rotatingFileWriter appends to <dir>/<filename>, rotating automatically on local midnight
// rollover and whenever the active file would exceed maxSizeBytes, and pruning rotated
// archives older than retentionDays local calendar days.
type rotatingFileWriter struct {
	dir           string
	filename      string
	activePath    string
	maxSizeBytes  int64
	retentionDays int
	now           func() time.Time

	mu      sync.Mutex
	file    *os.File
	curDay  string
	curSize int64
	closed  bool
}

func openRotatingFileWriter(dir, filename string, maxSizeBytes int64, retentionDays int, nowFn func() time.Time) (*rotatingFileWriter, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil, errors.New("logging: dir is required")
	}
	filename = strings.TrimSpace(filename)
	if filename == "" {
		filename = nodeLogFilename
	}
	if filepath.Base(filename) != filename || filename == "." || filename == ".." || strings.ContainsAny(filename, `/\`) {
		return nil, fmt.Errorf("logging: invalid filename %q", filename)
	}
	if maxSizeBytes <= 0 {
		maxSizeBytes = bootstrap.DefaultLogMaxSizeBytes
	}
	if retentionDays <= 0 {
		retentionDays = bootstrap.DefaultLogRetentionDays
	}
	if nowFn == nil {
		nowFn = time.Now
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("logging: create log dir %s: %w", dir, err)
	}

	w := &rotatingFileWriter{
		dir:           dir,
		filename:      filename,
		activePath:    filepath.Join(dir, filename),
		maxSizeBytes:  maxSizeBytes,
		retentionDays: retentionDays,
		now:           nowFn,
	}
	if err := w.openInitial(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *rotatingFileWriter) openInitial() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := w.now().Local()
	today := now.Format("2006-01-02")

	if info, err := os.Stat(w.activePath); err == nil {
		if info.IsDir() {
			return fmt.Errorf("logging: log path %s is a directory", w.activePath)
		}
		fileDay := info.ModTime().Local().Format("2006-01-02")
		if fileDay != today && info.Size() > 0 {
			target := w.nextArchivePathLocked(fileDay, false)
			_ = os.Rename(w.activePath, target)
		}
	}

	if err := w.openActiveLocked(today); err != nil {
		return err
	}
	w.pruneExpiredLocked(now)
	return nil
}

func (w *rotatingFileWriter) openActiveLocked(day string) error {
	f, err := os.OpenFile(w.activePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("logging: open %s: %w", w.activePath, err)
	}
	var size int64
	if info, err := f.Stat(); err == nil {
		size = info.Size()
	}
	w.file = f
	w.curDay = day
	w.curSize = size
	return nil
}

func (w *rotatingFileWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, os.ErrClosed
	}

	now := w.now().Local()
	today := now.Format("2006-01-02")

	if w.file == nil {
		if err := w.openActiveLocked(today); err != nil {
			return 0, err
		}
	}

	if today != w.curDay {
		if err := w.rotateLocked(w.curDay, today, false, now); err != nil {
			return 0, err
		}
	} else if w.maxSizeBytes > 0 && w.curSize > 0 && w.curSize+int64(len(p)) > w.maxSizeBytes {
		if err := w.rotateLocked(w.curDay, today, true, now); err != nil {
			return 0, err
		}
	}

	n, err := w.file.Write(p)
	w.curSize += int64(n)
	return n, err
}

func (w *rotatingFileWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closed = true
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func (w *rotatingFileWriter) rotateLocked(archiveDay, nextDay string, sizeRollover bool, now time.Time) error {
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	if info, err := os.Stat(w.activePath); err == nil && info.Size() > 0 {
		target := w.nextArchivePathLocked(archiveDay, sizeRollover)
		if err := os.Rename(w.activePath, target); err != nil && !errors.Is(err, os.ErrNotExist) {
			_ = w.openActiveLocked(nextDay)
			return fmt.Errorf("logging: rotate %s -> %s: %w", w.activePath, target, err)
		}
	}
	if err := w.openActiveLocked(nextDay); err != nil {
		return err
	}
	w.pruneExpiredLocked(now)
	return nil
}

func (w *rotatingFileWriter) nextArchivePathLocked(day string, numbered bool) string {
	base := filepath.Join(w.dir, w.filename+"."+day)
	if !numbered {
		if _, err := os.Stat(base); errors.Is(err, os.ErrNotExist) {
			return base
		}
	}
	for idx := 1; ; idx++ {
		cand := fmt.Sprintf("%s.%d", base, idx)
		if _, err := os.Stat(cand); errors.Is(err, os.ErrNotExist) {
			return cand
		}
	}
}

func (w *rotatingFileWriter) pruneExpiredLocked(now time.Time) {
	if w.retentionDays <= 0 {
		return
	}
	localDay := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	oldest := localDay.AddDate(0, 0, -(w.retentionDays - 1)).Format("2006-01-02")
	prefix := w.filename + "."

	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		suffix := name[len(prefix):]
		m := rotatedSuffixRe.FindStringSubmatch(suffix)
		if m == nil {
			continue
		}
		if m[1] < oldest {
			_ = os.Remove(filepath.Join(w.dir, name))
		}
	}
}

// openNodeLogger constructs a standard *slog.Logger backed by a daily + size-rotating bcn.log writer.
func openNodeLogger(cfg bootstrap.LoggingConfig) (*slog.Logger, io.Closer, error) {
	lvl, err := cfg.SlogLevel()
	if err != nil {
		return nil, nil, err
	}
	format, err := bootstrap.ParseLogFormat(cfg.Format)
	if err != nil {
		return nil, nil, err
	}
	maxBytes, err := cfg.MaxSizeBytes()
	if err != nil {
		return nil, nil, err
	}
	w, err := openRotatingFileWriter(cfg.Dir, nodeLogFilename, maxBytes, cfg.RetentionDays, nil)
	if err != nil {
		return nil, nil, err
	}
	opts := &slog.HandlerOptions{Level: lvl}
	var handler slog.Handler
	if format == "text" {
		handler = slog.NewTextHandler(w, opts)
	} else {
		handler = slog.NewJSONHandler(w, opts)
	}
	return slog.New(handler), w, nil
}

// openServiceLogWriter opens a daily + size-rotating service.log writer for `bcn service supervise`.
func openServiceLogWriter(cfg bootstrap.LoggingConfig) (io.WriteCloser, error) {
	maxBytes, err := cfg.MaxSizeBytes()
	if err != nil {
		return nil, err
	}
	return openRotatingFileWriter(cfg.Dir, serviceLogFilename, maxBytes, cfg.RetentionDays, nil)
}

var _ io.WriteCloser = (*rotatingFileWriter)(nil)
