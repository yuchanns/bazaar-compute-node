package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/BurntSushi/toml"
	phuslog "github.com/phuslu/log"
)

const (
	nodeLogFilename         = "bcn.log"
	rotatedTimeFormat       = "2006-01-02T15-04-05.000000000"
	defaultLogMaxSizeBytes  = int64(20 * 1024 * 1024) // 20 MiB
	defaultLogRetentionDays = 7
)

var (
	rotatedTimestampRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}(?:\.\d+)?$`)
	byteSizeRe         = regexp.MustCompile(`(?i)^\s*([0-9]+(?:\.[0-9]+)?)\s*(b|kb|kib|k|mb|mib|m|gb|gib|g)?\s*$`)
)

// LoggingConfig configures CLI rotating local log files (daily + size-capped),
// optionally declared under [logging] in config.toml.
type LoggingConfig struct {
	Dir           string `toml:"dir,omitempty"`
	Level         string `toml:"level,omitempty"`
	Format        string `toml:"format,omitempty"`
	MaxSize       string `toml:"max_size,omitempty"`
	RetentionDays int    `toml:"retention_days,omitempty"`
}

func defaultLoggingConfig(homeDir string) LoggingConfig {
	return LoggingConfig{
		Dir:           filepath.Join(homeDir, "logs"),
		Level:         "info",
		Format:        "json",
		MaxSize:       "20MiB",
		RetentionDays: defaultLogRetentionDays,
	}
}

func (c LoggingConfig) slogLevel() (slog.Level, error) {
	return parseLogLevel(c.Level)
}

func (c LoggingConfig) maxSizeBytes() (int64, error) {
	return parseByteSize(c.MaxSize)
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid log level %q (expected debug, info, warn, or error)", raw)
	}
}

func parseLogFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "json":
		return "json", nil
	case "text":
		return "text", nil
	default:
		return "", fmt.Errorf("invalid log format %q (expected json or text)", raw)
	}
}

func parseByteSize(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return defaultLogMaxSizeBytes, nil
	}
	m := byteSizeRe.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("invalid max_size %q (expected e.g. 20MB, 20MiB, 512KB, or bytes)", raw)
	}
	val, err := strconv.ParseFloat(m[1], 64)
	if err != nil || val <= 0 {
		return 0, fmt.Errorf("max_size %q must be positive", raw)
	}
	var mult float64
	switch strings.ToLower(m[2]) {
	case "", "b":
		mult = 1
	case "k", "kb":
		mult = 1000
	case "kib":
		mult = 1024
	case "m", "mb":
		mult = 1000 * 1000
	case "mib":
		mult = 1024 * 1024
	case "g", "gb":
		mult = 1000 * 1000 * 1000
	case "gib":
		mult = 1024 * 1024 * 1024
	default:
		return 0, fmt.Errorf("unsupported size unit in %q", raw)
	}
	bytes := val * mult
	if !(bytes >= 1 && bytes <= float64(1<<50)) {
		return 0, fmt.Errorf("max_size %q out of range", raw)
	}
	return int64(bytes), nil
}

func expandHomeDir(p string) string {
	if p == "~" {
		if uHome, err := os.UserHomeDir(); err == nil {
			return uHome
		}
		return p
	}
	if strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		if uHome, err := os.UserHomeDir(); err == nil {
			return filepath.Join(uHome, p[2:])
		}
	}
	return p
}

// loadCLILoggingConfig reads optional [logging] from config.toml via cliConfigDoc,
// falling back to zero-config local defaults under <home>/logs.
func loadCLILoggingConfig(homeDir, configPath string) (LoggingConfig, error) {
	def := defaultLoggingConfig(homeDir)
	p := resolveConfigPath(homeDir, configPath)
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return def, nil
	}
	if err != nil {
		return LoggingConfig{}, fmt.Errorf("logging: read %s: %w", p, err)
	}
	var doc cliConfigDoc
	md, err := toml.Decode(string(raw), &doc)
	if err != nil {
		return LoggingConfig{}, fmt.Errorf("logging: decode %s: %w", p, err)
	}
	if err := checkCLIConfigUndecoded(md); err != nil {
		return LoggingConfig{}, fmt.Errorf("logging: %w", err)
	}
	cfg := def
	if doc.Logging != nil {
		cfg = *doc.Logging
	}
	if strings.TrimSpace(cfg.Level) == "" {
		cfg.Level = def.Level
	} else {
		cfg.Level = strings.ToLower(strings.TrimSpace(cfg.Level))
	}
	if _, err := parseLogLevel(cfg.Level); err != nil {
		return LoggingConfig{}, fmt.Errorf("logging: %w", err)
	}
	if strings.TrimSpace(cfg.Format) == "" {
		cfg.Format = def.Format
	}
	format, err := parseLogFormat(cfg.Format)
	if err != nil {
		return LoggingConfig{}, fmt.Errorf("logging: %w", err)
	}
	cfg.Format = format
	if strings.TrimSpace(cfg.MaxSize) == "" {
		cfg.MaxSize = def.MaxSize
	}
	if _, err := parseByteSize(cfg.MaxSize); err != nil {
		return LoggingConfig{}, fmt.Errorf("logging: %w", err)
	}
	if md.IsDefined("logging", "retention_days") {
		if cfg.RetentionDays < 1 {
			return LoggingConfig{}, fmt.Errorf("logging: retention_days must be >= 1 (got %d)", cfg.RetentionDays)
		}
	} else if cfg.RetentionDays <= 0 {
		cfg.RetentionDays = def.RetentionDays
	}
	cfg.Dir = strings.TrimSpace(cfg.Dir)
	if cfg.Dir == "" {
		cfg.Dir = def.Dir
	} else {
		cfg.Dir = expandHomeDir(cfg.Dir)
		if !filepath.IsAbs(cfg.Dir) {
			cfg.Dir = filepath.Join(homeDir, cfg.Dir)
		}
		cfg.Dir = filepath.Clean(cfg.Dir)
	}
	return cfg, nil
}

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

func openRotatingFileWriter(cfg LoggingConfig, filename string) (*dailyFileWriter, error) {
	dir := strings.TrimSpace(cfg.Dir)
	if dir == "" {
		return nil, fmt.Errorf("logging: dir is required")
	}
	maxBytes, err := cfg.maxSizeBytes()
	if err != nil {
		return nil, err
	}
	retentionDays := cfg.RetentionDays
	if retentionDays <= 0 {
		retentionDays = defaultLogRetentionDays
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
	return func(filename string, maxBackups int, matches []os.FileInfo) {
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
		// Prune by retentionDays age cutoff first, then enforce maxBackups count cap so
		// high-volume same-day log bursts cannot fill disk unboundedly.
		var kept []os.FileInfo
		for _, info := range archives[:len(archives)-1] {
			if info.ModTime().Before(cutoff) {
				_ = os.Remove(filepath.Join(dir, info.Name()))
				continue
			}
			kept = append(kept, info)
		}
		if maxBackups > 0 && len(kept) > maxBackups {
			for _, info := range kept[:len(kept)-maxBackups] {
				_ = os.Remove(filepath.Join(dir, info.Name()))
			}
		}
	}
}

// openNodeLogger constructs a standard *slog.Logger backed by phuslu/log's rotating FileWriter.
func openNodeLogger(cfg LoggingConfig) (*slog.Logger, io.Closer, error) {
	lvl, err := cfg.slogLevel()
	if err != nil {
		return nil, nil, err
	}
	format, err := parseLogFormat(cfg.Format)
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
