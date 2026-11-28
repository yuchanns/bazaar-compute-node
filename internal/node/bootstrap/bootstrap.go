package bootstrap

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

const (
	// DefaultLogMaxSizeBytes is the default per-file rotation threshold (20 MiB, matching 0.3).
	DefaultLogMaxSizeBytes int64 = 20 * 1024 * 1024
	// DefaultLogRetentionDays is the default daily retention window (7 days, matching 0.3).
	DefaultLogRetentionDays = 7
)

// Bootstrap holds the minimal startup settings read from ~/.bcn/bootstrap.toml.
// Ordinary single-node users need not create bootstrap.toml at all.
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

// ComponentConfig selects a built-in implementation or an installed infra plugin.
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
	if cfg.ConfigSource.Type == "" {
		cfg.ConfigSource.Type = "file"
	}
	if cfg.ConfigSource.Type == "file" && cfg.ConfigSource.Path == "" {
		cfg.ConfigSource.Path = def.ConfigSource.Path
	}
	if cfg.DBResolver.Type == "" {
		cfg.DBResolver.Type = "sqlite"
	}
	if cfg.DBResolver.Type == "sqlite" && cfg.DBResolver.DSN == "" {
		cfg.DBResolver.DSN = def.DBResolver.DSN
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

// ConfigSource abstracts built-in file config.toml and plugin-provided config-source implementations.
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

// PluginConfigSource wraps a moelua config-source plugin with local encrypted cache fallback.
type PluginConfigSource struct {
	inst           *plugin.Instance
	options        map[string]any
	cache          *EncryptedCache
	cacheMu        sync.Mutex
	cachedRevision int64
	watchCancel    context.CancelFunc
}

// NewPluginConfigSource launches a config-source plugin instance.
func NewPluginConfigSource(ctx context.Context, store *plugin.PackageStore, pluginID string, options map[string]any, cache *EncryptedCache) (*PluginConfigSource, error) {
	return NewPluginConfigSourceWithWheel(ctx, store, pluginID, options, cache, nil)
}

// NewPluginConfigSourceWithWheel launches a config-source plugin instance sharing the host TimerWheel.
func NewPluginConfigSourceWithWheel(ctx context.Context, store *plugin.PackageStore, pluginID string, options map[string]any, cache *EncryptedCache, wheel *timerwheel.Wheel) (*PluginConfigSource, error) {
	inst, err := plugin.StartInstance(ctx, store, pluginID, plugin.InstanceConfig{
		InstanceID: "bootstrap-config-source-" + pluginID,
		Secrets:    plugin.ExtractWriteOnlySecrets(store, pluginID, options),
		TimerWheel: wheel,
	})
	if err != nil {
		return nil, err
	}
	return &PluginConfigSource{inst: inst, options: options, cache: cache}, nil
}

// acceptAndCache updates the revision high-water mark and fallback cache atomically under cacheMu.
// Returns false if rev is strictly older than an already-accepted revision.
func (p *PluginConfigSource) acceptAndCache(rev int64, raw []byte) bool {
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	if rev > 0 && p.cachedRevision > 0 && rev < p.cachedRevision {
		return false
	}
	if rev > p.cachedRevision {
		p.cachedRevision = rev
	}
	if p.cache != nil && len(raw) > 0 {
		_ = p.cache.Write("config-source", raw)
	}
	return true
}

func (p *PluginConfigSource) Load(ctx context.Context) (config.Config, error) {
	raw, err := p.inst.Call(ctx, "load", map[string]any{}, p.options)
	if err != nil {
		if p.cache != nil {
			if cached, cacheErr := p.cache.Read("config-source"); cacheErr == nil {
				cfg, parseErr := config.ParseTOML(cached)
				if parseErr == nil {
					p.cacheMu.Lock()
					if cfg.Revision > p.cachedRevision {
						p.cachedRevision = cfg.Revision
					}
					p.cacheMu.Unlock()
				}
				return cfg, parseErr
			}
		}
		return config.Config{}, fmt.Errorf("bootstrap: config-source load: %w", err)
	}
	cfg, rawBytes, err := decodeConfigResult(raw)
	if err != nil {
		return config.Config{}, err
	}
	p.acceptAndCache(cfg.Revision, rawBytes)
	return cfg, nil
}

func (p *PluginConfigSource) Watch(ctx context.Context, onChange func(config.Config)) error {
	if p.watchCancel != nil {
		p.watchCancel()
	}
	dispatchCtx, cancel := context.WithCancel(ctx)
	p.watchCancel = cancel

	var qMu sync.Mutex
	qCond := sync.NewCond(&qMu)
	var queue []config.Config
	closed := false

	stopWake := context.AfterFunc(dispatchCtx, func() {
		qMu.Lock()
		closed = true
		qCond.Broadcast()
		qMu.Unlock()
	})

	go func() {
		defer stopWake()
		for {
			qMu.Lock()
			for len(queue) == 0 && !closed {
				qCond.Wait()
			}
			if closed {
				qMu.Unlock()
				return
			}
			cfg := queue[0]
			queue[0] = config.Config{}
			queue = queue[1:]
			if len(queue) == 0 {
				queue = nil
			}
			qMu.Unlock()
			if onChange != nil {
				onChange(cfg)
			}
		}
	}()

	_, err := p.inst.CallWithCallback(ctx, "watch", func(ev any) {
		cfg, rawBytes, decErr := decodeConfigResult(ev)
		if decErr != nil {
			return
		}
		if !p.acceptAndCache(cfg.Revision, rawBytes) {
			return
		}
		qMu.Lock()
		if !closed {
			queue = append(queue, cfg)
			qCond.Signal()
		}
		qMu.Unlock()
	}, map[string]any{}, p.options)
	if err != nil {
		cancel()
		return err
	}
	return nil
}

func (p *PluginConfigSource) Save(ctx context.Context, cfg config.Config, expectedRevision int64) (config.Config, error) {
	migrated, err := config.Migrate(cfg)
	if err != nil {
		return config.Config{}, err
	}
	if err := migrated.Validate(); err != nil {
		return config.Config{}, err
	}
	doc, err := config.EncodeTOML(migrated)
	if err != nil {
		return config.Config{}, err
	}
	res, err := p.inst.Call(ctx, "save", map[string]any{}, p.options, map[string]any{
		"expectedRevision": expectedRevision,
		"document":         string(doc),
	})
	if err != nil {
		return config.Config{}, err
	}
	saved, encoded, err := decodeConfigResult(res)
	if err != nil {
		migrated.Revision = expectedRevision + 1
		saved = migrated
		encoded, _ = config.EncodeTOML(saved)
	}
	p.acceptAndCache(saved.Revision, encoded)
	return saved, nil
}

func (p *PluginConfigSource) Close() error {
	if p.watchCancel != nil {
		p.watchCancel()
	}
	return p.inst.Stop()
}

func decodeConfigResult(raw any) (config.Config, []byte, error) {
	m, ok := raw.(map[string]any)
	if !ok {
		return config.Config{}, nil, errors.New("bootstrap: config-source returned non-object result")
	}
	docStr, ok := m["document"].(string)
	if !ok {
		return config.Config{}, nil, errors.New("bootstrap: config-source result missing document string")
	}
	cfg, err := config.ParseTOML([]byte(docStr))
	if err != nil {
		return config.Config{}, nil, err
	}
	switch rev := m["revision"].(type) {
	case int64:
		if rev > 0 {
			cfg.Revision = rev
		}
	case float64:
		if rev > 0 {
			cfg.Revision = int64(rev)
		}
	}
	encoded, err := config.EncodeTOML(cfg)
	if err != nil {
		return config.Config{}, nil, err
	}
	return cfg, encoded, nil
}

// PluginDBResolver wraps a moelua db-resolver plugin and forwards invalidation notifications to PoolManager.
type PluginDBResolver struct {
	inst        *plugin.Instance
	options     map[string]any
	watchCancel context.CancelFunc
}

// NewPluginDBResolver starts a db-resolver plugin and runs its init hook with watchEmit.
func NewPluginDBResolver(ctx context.Context, store *plugin.PackageStore, pluginID string, options map[string]any, onInvalidate func(keys []string)) (*PluginDBResolver, error) {
	return NewPluginDBResolverWithWheel(ctx, store, pluginID, options, nil, onInvalidate)
}

// NewPluginDBResolverWithWheel starts a db-resolver plugin sharing the host TimerWheel.
func NewPluginDBResolverWithWheel(ctx context.Context, store *plugin.PackageStore, pluginID string, options map[string]any, wheel *timerwheel.Wheel, onInvalidate func(keys []string)) (*PluginDBResolver, error) {
	inst, err := plugin.StartInstance(ctx, store, pluginID, plugin.InstanceConfig{
		InstanceID: "bootstrap-db-resolver-" + pluginID,
		Secrets:    plugin.ExtractWriteOnlySecrets(store, pluginID, options),
		TimerWheel: wheel,
	})
	if err != nil {
		return nil, err
	}
	dispatchCtx, cancel := context.WithCancel(context.Background())

	var qMu sync.Mutex
	qCond := sync.NewCond(&qMu)
	var queue [][]string
	closed := false

	stopWake := context.AfterFunc(dispatchCtx, func() {
		qMu.Lock()
		closed = true
		qCond.Broadcast()
		qMu.Unlock()
	})

	go func() {
		defer stopWake()
		for {
			qMu.Lock()
			for len(queue) == 0 && !closed {
				qCond.Wait()
			}
			if closed {
				qMu.Unlock()
				return
			}
			keys := queue[0]
			queue[0] = nil
			queue = queue[1:]
			if len(queue) == 0 {
				queue = nil
			}
			qMu.Unlock()
			if onInvalidate != nil {
				onInvalidate(keys)
			}
		}
	}()

	r := &PluginDBResolver{inst: inst, options: options, watchCancel: cancel}
	if _, err := inst.CallWithCallback(ctx, "init", func(ev any) {
		if onInvalidate == nil {
			return
		}
		m, ok := ev.(map[string]any)
		if !ok {
			return
		}
		var keys []string
		switch inv := m["invalidate"].(type) {
		case string:
			if inv != "" {
				keys = []string{inv}
			}
		case []any:
			for _, item := range inv {
				if s, ok := item.(string); ok && s != "" {
					keys = append(keys, s)
				}
			}
		}
		if len(keys) > 0 {
			qMu.Lock()
			if !closed {
				queue = append(queue, keys)
				qCond.Signal()
			}
			qMu.Unlock()
		}
	}, map[string]any{}, options); err != nil {
		cancel()
		_ = inst.Stop()
		return nil, fmt.Errorf("bootstrap: db-resolver init: %w", err)
	}
	return r, nil
}

func (r *PluginDBResolver) Resolve(ctx context.Context, req storage.ResolveRequest) (storage.Target, error) {
	raw, err := r.inst.Call(ctx, "resolve", map[string]any{}, map[string]any{
		"scope": req.Scope,
		"role":  req.Role,
		"meta":  req.Meta,
	})
	if err != nil {
		return storage.Target{}, err
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return storage.Target{}, err
	}
	var wire struct {
		Driver   string `json:"driver"`
		DSN      string `json:"dsn"`
		CacheKey string `json:"cacheKey"`
		Pool     struct {
			MaxOpenConns       int `json:"maxOpenConns"`
			MaxIdleConns       int `json:"maxIdleConns"`
			ConnMaxLifetimeSec int `json:"connMaxLifetimeSec"`
		} `json:"pool"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return storage.Target{}, err
	}
	return storage.Target{
		Driver:          storage.Dialect(strings.ToLower(wire.Driver)),
		DSN:             wire.DSN,
		CacheKey:        wire.CacheKey,
		MaxOpenConns:    wire.Pool.MaxOpenConns,
		MaxIdleConns:    wire.Pool.MaxIdleConns,
		ConnMaxLifetime: time.Duration(wire.Pool.ConnMaxLifetimeSec) * time.Second,
	}, nil
}

func (r *PluginDBResolver) Close() error {
	if r.watchCancel != nil {
		r.watchCancel()
	}
	return r.inst.Stop()
}

// BuildStaticResolver builds a storage.StaticResolver for built-in sqlite / postgres / mysql bootstrap configs.
func BuildStaticResolver(cfg ComponentConfig) (storage.Resolver, error) {
	switch strings.ToLower(cfg.Type) {
	case "sqlite", "":
		return storage.StaticResolver{Target: storage.Target{Driver: storage.DialectSQLite, DSN: cfg.DSN, CacheKey: "default"}}, nil
	case "postgres", "postgresql":
		return storage.StaticResolver{Target: storage.Target{Driver: storage.DialectPostgres, DSN: cfg.DSN, CacheKey: "default"}}, nil
	case "mysql":
		return storage.StaticResolver{Target: storage.Target{Driver: storage.DialectMySQL, DSN: cfg.DSN, CacheKey: "default"}}, nil
	default:
		return nil, fmt.Errorf("bootstrap: unsupported static db_resolver type %q", cfg.Type)
	}
}

// EncryptedCache stores encrypted fallback blobs under ~/.bcn/cache/ using AES-256-GCM.
type EncryptedCache struct {
	mu  sync.RWMutex
	dir string
	key [32]byte
}

// NewEncryptedCache initializes an EncryptedCache under <home>/cache.
func NewEncryptedCache(homeDir string) (*EncryptedCache, error) {
	dir := filepath.Join(homeDir, "cache")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	keyPath := filepath.Join(dir, ".key")
	rawKey, err := os.ReadFile(keyPath)
	if errors.Is(err, os.ErrNotExist) {
		rawKey = make([]byte, 32)
		if _, err := io.ReadFull(rand.Reader, rawKey); err != nil {
			return nil, err
		}
		if err := os.WriteFile(keyPath, rawKey, 0o600); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(rawKey)
	return &EncryptedCache{dir: dir, key: sum}, nil
}

func (c *EncryptedCache) Write(name string, plaintext []byte) error {
	block, err := aes.NewCipher(c.key[:])
	if err != nil {
		return err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return err
	}
	sealed := gcm.Seal(nonce, nonce, plaintext, nil)

	c.mu.Lock()
	defer c.mu.Unlock()

	safe := sanitizeCacheName(name)
	dst := filepath.Join(c.dir, safe+".enc")
	tmp, err := os.CreateTemp(c.dir, "."+safe+"-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(sealed); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (c *EncryptedCache) Read(name string) ([]byte, error) {
	c.mu.RLock()
	raw, err := os.ReadFile(filepath.Join(c.dir, sanitizeCacheName(name)+".enc"))
	c.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(c.key[:])
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(raw) < gcm.NonceSize() {
		return nil, errors.New("bootstrap: corrupt encrypted cache")
	}
	nonce, ct := raw[:gcm.NonceSize()], raw[gcm.NonceSize():]
	return gcm.Open(nil, nonce, ct, nil)
}

func sanitizeCacheName(name string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, name)
}
