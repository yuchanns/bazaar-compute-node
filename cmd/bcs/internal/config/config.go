package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

const (
	DefaultListen         = "127.0.0.1:8080"
	DefaultSessionTTLDays = 7
	DefaultAuditDays      = 30
)

// Config holds the persistent server configuration loaded from <home>/.bcs/config.toml.
type Config struct {
	Server   ServerConfig   `toml:"server"`
	Database DatabaseConfig `toml:"database"`
	Logging  LoggingConfig  `toml:"logging"`
}

type ServerConfig struct {
	Listen         string `toml:"listen"`
	PublicURL      string `toml:"public_url"`
	TLSCert        string `toml:"tls_cert"`
	TLSKey         string `toml:"tls_key"`
	TrustProxy     bool   `toml:"trust_proxy"`
	SessionTTLDays int    `toml:"session_ttl_days"`
	AuditKeepDays  int    `toml:"audit_keep_days"`
}

type DatabaseConfig struct {
	Driver string `toml:"driver"`
	DSN    string `toml:"dsn"`
}

type LoggingConfig struct {
	Level string `toml:"level"`
}

// ResolveDataDir resolves the BCS data directory (<home>/.bcs) from explicit --home,
// $BCS_HOME, or os.UserHomeDir(). Strictly isolated from BCN's ~/.bcn directory.
func ResolveDataDir(rawHome string) (string, error) {
	home := strings.TrimSpace(rawHome)
	if home == "" {
		home = strings.TrimSpace(os.Getenv("BCS_HOME"))
	}
	if home == "" {
		var err error
		home, err = os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve home path %q: %w", home, err)
	}
	return filepath.Join(abs, ".bcs"), nil
}

// Load reads <dataDir>/config.toml if present and applies safe defaults.
func Load(dataDir string) (Config, error) {
	cfg := Config{
		Server: ServerConfig{
			Listen:         DefaultListen,
			SessionTTLDays: DefaultSessionTTLDays,
			AuditKeepDays:  DefaultAuditDays,
		},
		Database: DatabaseConfig{
			Driver: "sqlite",
			DSN:    filepath.Join(dataDir, "bcs.sqlite3"),
		},
		Logging: LoggingConfig{
			Level: "info",
		},
	}

	path := filepath.Join(dataDir, "config.toml")
	raw, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return cfg, fmt.Errorf("read %s: %w", path, err)
		}
	} else {
		if _, err := toml.Decode(string(raw), &cfg); err != nil {
			return cfg, fmt.Errorf("parse %s: %w", path, err)
		}
	}

	if strings.TrimSpace(cfg.Server.Listen) == "" {
		cfg.Server.Listen = DefaultListen
	}
	if cfg.Server.SessionTTLDays <= 0 {
		cfg.Server.SessionTTLDays = DefaultSessionTTLDays
	}
	if cfg.Server.AuditKeepDays <= 0 {
		cfg.Server.AuditKeepDays = DefaultAuditDays
	}
	cfg.Server.PublicURL = strings.TrimRight(strings.TrimSpace(cfg.Server.PublicURL), "/")
	cfg.Database.Driver = strings.ToLower(strings.TrimSpace(cfg.Database.Driver))
	if cfg.Database.Driver == "" {
		cfg.Database.Driver = "sqlite"
	}
	if cfg.Database.Driver == "sqlite" && strings.TrimSpace(cfg.Database.DSN) == "" {
		cfg.Database.DSN = filepath.Join(dataDir, "bcs.sqlite3")
	}
	if (cfg.Server.TLSCert == "") != (cfg.Server.TLSKey == "") {
		return cfg, errors.New("server.tls_cert and server.tls_key must both be set")
	}
	return cfg, nil
}

func (s ServerConfig) SessionTTL() time.Duration {
	days := s.SessionTTLDays
	if days <= 0 {
		days = DefaultSessionTTLDays
	}
	return time.Duration(days) * 24 * time.Hour
}
