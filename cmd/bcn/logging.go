package main

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	phuslog "github.com/phuslu/log"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
)

const (
	nodeLogFilename    = "bcn.log"
	serviceLogFilename = "service.log"
	rotatedTimeFormat  = "2006-01-02T15-04-05.000000000"
)

var rotatedTimestampRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}(?:\.\d+)?$`)

// dailyFileWriter wraps phuslu/log's FileWriter (which handles size rotation, symlinks,
// and backup cleanup) and calls FileWriter.Rotate() lock-free via atomic CAS on local midnight rollover.
type dailyFileWriter struct {
	fw           *phuslog.FileWriter
	nextMidnight atomic.Int64 // UnixNano of the next local calendar midnight
}

func nextLocalMidnightNano(now time.Time) int64 {
	loc := now.Local()
	return time.Date(loc.Year(), loc.Month(), loc.Day()+1, 0, 0, 0, 0, loc.Location()).UnixNano()
}

func (d *dailyFileWriter) Write(p []byte) (int, error) {
	now := time.Now()
	if next := d.nextMidnight.Load(); now.UnixNano() >= next {
		if d.nextMidnight.CompareAndSwap(next, nextLocalMidnightNano(now)) {
			_ = d.fw.Rotate()
		}
	}
	return d.fw.Write(p)
}

func (d *dailyFileWriter) Close() error {
	return d.fw.Close()
}

func openRotatingFileWriter(cfg bootstrap.LoggingConfig, filename string) (*dailyFileWriter, error) {
	dir := strings.TrimSpace(cfg.Dir)
	if dir == "" {
		return nil, fmt.Errorf("logging: dir is required")
	}
	maxBytes, err := cfg.MaxSizeBytes()
	if err != nil {
		return nil, err
	}
	retentionDays := cfg.RetentionDays
	if retentionDays <= 0 {
		retentionDays = bootstrap.DefaultLogRetentionDays
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("logging: create log dir %s: %w", dir, err)
	}
	fw := &phuslog.FileWriter{
		Filename:     filepath.Join(dir, filename),
		FileMode:     0o600,
		MaxSize:      maxBytes,
		MaxBackups:   retentionDays,
		TimeFormat:   rotatedTimeFormat,
		LocalTime:    true,
		EnsureFolder: true,
		Cleaner:      newRetentionCleaner(retentionDays),
	}
	// Eagerly open the initial log file so unwritable directories fail fast instead of
	// silently dropping records on the first lazy write.
	if err := fw.Rotate(); err != nil {
		return nil, fmt.Errorf("logging: open %s: %w", fw.Filename, err)
	}
	d := &dailyFileWriter{fw: fw}
	d.nextMidnight.Store(nextLocalMidnightNano(time.Now()))
	return d, nil
}

func isRotatedArchiveName(name, prefix, ext string) bool {
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	rest := strings.TrimPrefix(name, prefix)
	switch {
	case strings.HasSuffix(rest, ext+".gz"):
		rest = strings.TrimSuffix(rest, ext+".gz")
	case strings.HasSuffix(rest, ext):
		rest = strings.TrimSuffix(rest, ext)
	default:
		return false
	}
	return rotatedTimestampRe.MatchString(rest)
}

func newRetentionCleaner(retentionDays int) func(filename string, maxBackups int, matches []os.FileInfo) {
	return func(filename string, _ int, matches []os.FileInfo) {
		if retentionDays <= 0 || len(matches) == 0 {
			return
		}
		dir := filepath.Dir(filename)
		base := filepath.Base(filename)
		ext := filepath.Ext(base)
		prefix := strings.TrimSuffix(base, ext) + "."

		// Filter to strictly timestamped archives so companion files such as
		// launchd's service.out.log / service.err.log are never touched.
		archives := make([]os.FileInfo, 0, len(matches))
		for _, info := range matches {
			if isRotatedArchiveName(info.Name(), prefix, ext) {
				archives = append(archives, info)
			}
		}
		if len(archives) <= 1 {
			return
		}

		now := time.Now().Local()
		localDay := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
		cutoff := localDay.AddDate(0, 0, -(retentionDays - 1))

		// archives preserves phuslu/log's oldest-first order; never prune the newest active archive.
		for _, info := range archives[:len(archives)-1] {
			if info.ModTime().Before(cutoff) {
				_ = os.Remove(filepath.Join(dir, info.Name()))
			}
		}
	}
}

// openNodeLogger constructs a standard *slog.Logger backed by phuslu/log's rotating FileWriter.
func openNodeLogger(cfg bootstrap.LoggingConfig) (*slog.Logger, io.Closer, error) {
	lvl, err := cfg.SlogLevel()
	if err != nil {
		return nil, nil, err
	}
	format, err := bootstrap.ParseLogFormat(cfg.Format)
	if err != nil {
		return nil, nil, err
	}
	w, err := openRotatingFileWriter(cfg, nodeLogFilename)
	if err != nil {
		return nil, nil, err
	}
	opts := &slog.HandlerOptions{Level: lvl}
	var handler slog.Handler
	if format == "text" {
		handler = slog.NewTextHandler(w, opts)
	} else {
		handler = phuslog.SlogNewJSONHandler(w, opts)
	}
	return slog.New(handler), w, nil
}

// openServiceLogWriter opens a rotating service.log writer for `bcn service supervise`.
func openServiceLogWriter(cfg bootstrap.LoggingConfig) (io.WriteCloser, error) {
	return openRotatingFileWriter(cfg, serviceLogFilename)
}
