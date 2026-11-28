package bootstrap

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

const (
	// DefaultLogMaxSizeBytes is the default per-file rotation threshold (20 MiB, matching 0.3).
	DefaultLogMaxSizeBytes int64 = 20 * 1024 * 1024
	// DefaultLogRetentionDays is the default daily retention window (7 days, matching 0.3).
	DefaultLogRetentionDays = 7
)

// Bootstrap holds the minimal startup settings read from ~/.bcn/bootstrap.toml.
// Ordinary single-node CLI users need not create bootstrap.toml at all.
type Bootstrap struct {
	LogLevel     string          `toml:"log_level"`
	Logging      LoggingConfig   `toml:"logging"`
	ConfigSource ComponentConfig `toml:"config_source"`
	DBResolver   ComponentConfig `toml:"db_resolver"`
}

// LoggingConfig configures CLI rotating local log files (daily + size-capped).
type LoggingConfig struct {
	Dir           string `toml:"dir,omitempty"`
	Level         string `toml:"level,omitempty"`
	Format        string `toml:"format,omitempty"`
	MaxSize       string `toml:"max_size,omitempty"`
	RetentionDays int    `toml:"retention_days,omitempty"`
}

// SlogLevel parses c.Level into a standard log/slog Level.
func (c LoggingConfig) SlogLevel() (slog.Level, error) {
	return ParseLogLevel(c.Level)
}

// MaxSizeBytes parses c.MaxSize into bytes (defaulting to DefaultLogMaxSizeBytes).
func (c LoggingConfig) MaxSizeBytes() (int64, error) {
	return ParseByteSize(c.MaxSize)
}

// ParseLogLevel parses a case-insensitive log level string ("debug", "info", "warn", "warning", "error").
func ParseLogLevel(raw string) (slog.Level, error) {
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

// ParseLogFormat validates a log output format ("json" or "text").
func ParseLogFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "json":
		return "json", nil
	case "text":
		return "text", nil
	default:
		return "", fmt.Errorf("invalid log format %q (expected json or text)", raw)
	}
}

var byteSizeRe = regexp.MustCompile(`(?i)^\s*([0-9]+(?:\.[0-9]+)?)\s*(b|kb|kib|k|mb|mib|m|gb|gib|g)?\s*$`)

// ParseByteSize parses human-readable byte sizes such as "20MB", "20MiB", "512KB", "1GB",
// or plain byte counts such as "20971520". Empty input returns DefaultLogMaxSizeBytes.
func ParseByteSize(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return DefaultLogMaxSizeBytes, nil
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

// ComponentConfig configures local file config.toml or SQLite database path in bootstrap.toml.
type ComponentConfig struct {
	Type    string         `toml:"type"`
	Plugin  string         `toml:"plugin,omitempty"`
	DSN     string         `toml:"dsn,omitempty"`
	Path    string         `toml:"path,omitempty"`
	Options map[string]any `toml:"options,omitempty"`
}

// Default returns zero-config local defaults (file config.toml + sqlite node.sqlite3 + rotating logs under <home>/logs).
func Default(homeDir string) Bootstrap {
	return Bootstrap{
		LogLevel: "info",
		Logging: LoggingConfig{
			Dir:           filepath.Join(homeDir, "logs"),
			Level:         "info",
			Format:        "json",
			MaxSize:       "20MiB",
			RetentionDays: DefaultLogRetentionDays,
		},
		ConfigSource: ComponentConfig{
			Type: "file",
			Path: filepath.Join(homeDir, "config.toml"),
		},
		DBResolver: ComponentConfig{
			Type: "sqlite",
			DSN:  filepath.Join(homeDir, "node.sqlite3"),
		},
	}
}

// Load reads <home>/bootstrap.toml if present, falling back to zero-config local defaults.
// Standalone CLI bootstrap supports local file config.toml and SQLite only; custom config
// sources, external databases, and dynamic routing are configured via the Go SDK (package bcn).
func Load(homeDir, overridePath string) (Bootstrap, error) {
	def := Default(homeDir)
	p := strings.TrimSpace(overridePath)
	if p == "" {
		p = filepath.Join(homeDir, "bootstrap.toml")
	}
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return def, nil
	}
	if err != nil {
		return Bootstrap{}, fmt.Errorf("bootstrap: read %s: %w", p, err)
	}
	cfg := def
	cfg.LogLevel = ""
	cfg.Logging.Level = ""
	md, err := toml.Decode(string(raw), &cfg)
	if err != nil {
		return Bootstrap{}, fmt.Errorf("bootstrap: decode %s: %w", p, err)
	}
	// Resolve effective log level: [logging].level overrides top-level log_level, defaulting to "info".
	switch {
	case strings.TrimSpace(cfg.Logging.Level) != "":
		lvl := strings.ToLower(strings.TrimSpace(cfg.Logging.Level))
		cfg.Logging.Level = lvl
		cfg.LogLevel = lvl
	case strings.TrimSpace(cfg.LogLevel) != "":
		lvl := strings.ToLower(strings.TrimSpace(cfg.LogLevel))
		cfg.LogLevel = lvl
		cfg.Logging.Level = lvl
	default:
		cfg.LogLevel = "info"
		cfg.Logging.Level = "info"
	}
	if _, err := ParseLogLevel(cfg.Logging.Level); err != nil {
		return Bootstrap{}, fmt.Errorf("bootstrap: %w", err)
	}
	if strings.TrimSpace(cfg.Logging.Format) == "" {
		cfg.Logging.Format = def.Logging.Format
	}
	format, err := ParseLogFormat(cfg.Logging.Format)
	if err != nil {
		return Bootstrap{}, fmt.Errorf("bootstrap: %w", err)
	}
	cfg.Logging.Format = format
	if strings.TrimSpace(cfg.Logging.MaxSize) == "" {
		cfg.Logging.MaxSize = def.Logging.MaxSize
	}
	if _, err := ParseByteSize(cfg.Logging.MaxSize); err != nil {
		return Bootstrap{}, fmt.Errorf("bootstrap: %w", err)
	}
	if md.IsDefined("logging", "retention_days") {
		if cfg.Logging.RetentionDays < 1 {
			return Bootstrap{}, fmt.Errorf("bootstrap: logging.retention_days must be >= 1 (got %d)", cfg.Logging.RetentionDays)
		}
	} else if cfg.Logging.RetentionDays <= 0 {
		cfg.Logging.RetentionDays = def.Logging.RetentionDays
	}
	cfg.Logging.Dir = strings.TrimSpace(cfg.Logging.Dir)
	if cfg.Logging.Dir == "" {
		cfg.Logging.Dir = def.Logging.Dir
	} else {
		cfg.Logging.Dir = expandHomeDir(cfg.Logging.Dir)
		if !filepath.IsAbs(cfg.Logging.Dir) {
			cfg.Logging.Dir = filepath.Join(homeDir, cfg.Logging.Dir)
		}
		cfg.Logging.Dir = filepath.Clean(cfg.Logging.Dir)
	}

	cfg.ConfigSource.Type = strings.ToLower(strings.TrimSpace(cfg.ConfigSource.Type))
	if cfg.ConfigSource.Type == "" {
		cfg.ConfigSource.Type = "file"
	}
	switch cfg.ConfigSource.Type {
	case "file":
		if strings.TrimSpace(cfg.ConfigSource.Path) == "" {
			cfg.ConfigSource.Path = def.ConfigSource.Path
		}
	case "plugin":
		return Bootstrap{}, errors.New(`bootstrap: config_source type "plugin" is no longer supported; embed bazaar-compute-node as a Go SDK via bcn.WithConfigSource instead`)
	default:
		return Bootstrap{}, fmt.Errorf("bootstrap: unsupported config_source type %q (standalone CLI supports \"file\"; use Go SDK bcn.WithConfigSource for custom sources)", cfg.ConfigSource.Type)
	}

	cfg.DBResolver.Type = strings.ToLower(strings.TrimSpace(cfg.DBResolver.Type))
	if cfg.DBResolver.Type == "" {
		cfg.DBResolver.Type = "sqlite"
	}
	switch cfg.DBResolver.Type {
	case "sqlite", "sqlite3":
		cfg.DBResolver.Type = "sqlite"
		if strings.TrimSpace(cfg.DBResolver.DSN) == "" {
			cfg.DBResolver.DSN = def.DBResolver.DSN
		}
	case "plugin":
		return Bootstrap{}, errors.New(`bootstrap: db_resolver type "plugin" is no longer supported; embed bazaar-compute-node as a Go SDK via bcn.WithDBSource instead`)
	default:
		return Bootstrap{}, fmt.Errorf("bootstrap: unsupported db_resolver type %q (standalone CLI supports \"sqlite\"; use Go SDK bcn.WithDBSource for custom databases or dynamic routing)", cfg.DBResolver.Type)
	}

	return cfg, nil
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

// ConfigSource abstracts Node business configuration loading, live change watching, and saving.
type ConfigSource interface {
	Load(ctx context.Context) (config.Config, error)
	Watch(ctx context.Context, onChange func(config.Config)) error
	Save(ctx context.Context, cfg config.Config, expectedRevision int64) (config.Config, error)
	Close() error
}

// FileConfigSource implements ConfigSource using local ~/.bcn/config.toml with live change polling.
type FileConfigSource struct {
	Store        *config.FileStore
	PollInterval time.Duration
	Wheel        *timerwheel.Wheel

	mu          sync.Mutex
	watchCancel context.CancelFunc
	lastHash    [32]byte
	hasHash     bool
}

func (f *FileConfigSource) Load(_ context.Context) (config.Config, error) {
	if raw, err := os.ReadFile(f.Store.Path); err == nil {
		sum := sha256.Sum256(raw)
		f.mu.Lock()
		f.lastHash = sum
		f.hasHash = true
		f.mu.Unlock()
	}
	return f.Store.Load()
}

func (f *FileConfigSource) Watch(ctx context.Context, onChange func(config.Config)) error {
	f.mu.Lock()
	if f.watchCancel != nil {
		f.watchCancel()
	}
	interval := f.PollInterval
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	if !f.hasHash {
		if raw, err := os.ReadFile(f.Store.Path); err == nil {
			f.lastHash = sha256.Sum256(raw)
			f.hasHash = true
		}
	}
	initHash := f.lastHash
	initHasHash := f.hasHash
	wheel := f.Wheel
	watchCtx, cancel := context.WithCancel(ctx)
	f.watchCancel = cancel
	f.mu.Unlock()

	go func(lastHash [32]byte, hasHash bool) {
		if wheel == nil {
			wheel = timerwheel.StartNew()
			defer wheel.Close()
		} else if err := wheel.Start(); err != nil {
			return
		}
		for {
			if err := wheel.Sleep(watchCtx, interval); err != nil {
				return
			}
			raw, err := os.ReadFile(f.Store.Path)
			if err != nil {
				continue
			}
			sum := sha256.Sum256(raw)
			if hasHash && sum == lastHash {
				continue
			}
			cfg, err := config.ParseTOML(raw)
			if err != nil {
				continue
			}
			lastHash = sum
			hasHash = true
			f.mu.Lock()
			f.lastHash = sum
			f.hasHash = true
			f.mu.Unlock()
			if onChange != nil {
				onChange(cfg)
			}
		}
	}(initHash, initHasHash)
	return nil
}

func (f *FileConfigSource) Save(_ context.Context, cfg config.Config, expectedRevision int64) (config.Config, error) {
	saved, err := f.Store.Save(cfg, expectedRevision)
	if err == nil {
		if raw, rerr := os.ReadFile(f.Store.Path); rerr == nil {
			sum := sha256.Sum256(raw)
			f.mu.Lock()
			f.lastHash = sum
			f.hasHash = true
			f.mu.Unlock()
		}
	}
	return saved, err
}

func (f *FileConfigSource) Close() error {
	f.mu.Lock()
	cancel := f.watchCancel
	f.watchCancel = nil
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}
