package main

import (
	"fmt"
	"maps"
	"math"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/dustin/go-humanize"
)

type configV5 struct {
	// Preserve the former node.lang preference across the historical transition.
	Lang     string      `toml:"lang,omitempty"`
	Contribs []contribV5 `toml:"contribs"`
}
type contribV5 struct {
	Package string    `toml:"package"`
	Enabled []entryV5 `toml:"enabled"`
}
type entryV5 struct {
	Entry  string         `toml:"entry"`
	Config map[string]any `toml:"config"`
}
type agentV5 struct {
	ID          string     `toml:"id"`
	Name        string     `toml:"name"`
	Mode        string     `toml:"mode"`
	IdleTimeout float64    `toml:"idle_timeout"`
	Channel     []provider `toml:"channel"`
	Harness     []provider `toml:"harness"`
	Session     struct {
		Config struct {
			Sandbox struct {
				Policy string `toml:"policy,omitempty"`
			} `toml:"sandbox,omitempty"`
		} `toml:"config,omitempty"`
	} `toml:"session,omitempty"`
}

func v5ToV6(m *configMigration, data []byte) ([]byte, error) {
	var old configV5
	if _, err := toml.Decode(string(data), &old); err != nil {
		return nil, err
	}
	out := configV6{Lang: old.Lang}
	m.databaseName = "bcn.sqlite3"
	for _, pkg := range old.Contribs {
		// Dependency declarations are irrelevant to the new host.
		for _, entry := range pkg.Enabled {
			switch entry.Entry {
			case "agent":
				raw, err := encodeConfig(entry.Config)
				if err != nil {
					return nil, err
				}
				var cfg struct{ Agents []agentV5 }
				if _, err := toml.Decode(string(raw), &cfg); err != nil {
					return nil, err
				}
				for _, a := range cfg.Agents {
					dst := agentV6{ID: a.ID, Name: a.Name, Mode: a.Mode, IdleTimeout: a.IdleTimeout, Harness: supportedProviders(a.Harness, true), Channel: supportedProviders(a.Channel, false)}
					if dst.Mode == "" {
						dst.Mode = "session"
					}
					if dst.Mode == "session" {
						dst.Sandbox = a.Session.Config.Sandbox.Policy
						if dst.Sandbox == "" {
							dst.Sandbox = "workspace-write"
						}
					}
					out.Agents = append(out.Agents, dst)
				}
			case "sqlite":
				if name, ok := entry.Config["name"].(string); ok && name != "" {
					m.databaseName = name
				}
			case "logging":
				out.Logging = entry.Config
			case "starlink":
				if len(entry.Config) > 0 {
					cfg := maps.Clone(entry.Config)
					cfg["kind"] = "starlink-legacy"
					out.Starlink = append(out.Starlink, cfg)
				}
			}
		}
	}
	if size, ok := out.Logging["max_size"].(string); ok {
		n, err := humanize.ParseBytes(strings.TrimSpace(size))
		if err != nil {
			return nil, fmt.Errorf("logging.max_size: %w", err)
		}
		if n > math.MaxInt64 {
			return nil, fmt.Errorf("logging.max_size exceeds int64")
		}
		out.Logging["max_size"] = int64(n)
	}
	return encodeConfig(out)
}
