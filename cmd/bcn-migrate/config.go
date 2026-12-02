package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"uuid"

	"github.com/BurntSushi/toml"
	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

type configMigration struct {
	context.Context
	home         string
	databaseName string
}

type configVersion struct {
	number       string
	fromPrevious func(*configMigration, []byte) ([]byte, error)
}

// configRegistry advances through the registered versions in order. The last
// registration finishes the chain; adding a version only appends its transition.
type configRegistry struct{ versions []configVersion }

func (r *configRegistry) Register(number string, fromPrevious func(*configMigration, []byte) ([]byte, error)) {
	r.versions = append(r.versions, configVersion{number, fromPrevious})
}

func configurationVersions() configRegistry {
	var r configRegistry
	r.Register("1", nil)
	r.Register("2", v1ToV2)
	r.Register("3", v2ToV3)
	r.Register("4", v3ToV4)
	r.Register("5", v4ToV5)
	r.Register("6", v5ToV6)
	return r
}

func (r configRegistry) convert(m *configMigration, raw []byte) ([]byte, error) {
	var doc map[string]any
	if _, err := toml.Decode(string(raw), &doc); err != nil {
		return nil, err
	}
	version := doc["version"]
	if version == nil {
		version = "1"
	}
	start := -1
	for i, v := range r.versions {
		if version == v.number {
			start = i
			break
		}
	}
	if start < 0 {
		return nil, fmt.Errorf("unsupported configuration version %v", version)
	}
	delete(doc, "version")
	data, err := encodeConfig(doc)
	if err != nil {
		return nil, err
	}
	for _, v := range r.versions[start+1:] {
		data, err = v.fromPrevious(m, data)
		if err != nil {
			return nil, fmt.Errorf("configuration v%s: %w", v.number, err)
		}
	}
	// The core consumes the current structure, without the command-owned version.
	if _, err := config.Parse(data); err != nil {
		return nil, err
	}
	if start == len(r.versions)-1 {
		return raw, nil
	}
	return append([]byte(fmt.Sprintf("version = %q\n\n", r.versions[len(r.versions)-1].number)), data...), nil
}

func convertConfig(ctx context.Context, raw []byte, home string) ([]byte, string, error) {
	m := configMigration{Context: ctx, home: home, databaseName: "node.sqlite3"}
	data, err := configurationVersions().convert(&m, raw)
	return data, m.databaseName, err
}

func encodeConfig(value any) ([]byte, error) {
	var buf bytes.Buffer
	err := toml.NewEncoder(&buf).Encode(value)
	return buf.Bytes(), err
}

type provider map[string]any

func supportedProviders(providers []provider, harness bool) []provider {
	out := make([]provider, 0, len(providers))
	for _, p := range providers {
		switch p["kind"] {
		case "codex", "claudecode", "antigravity":
			if harness {
				out = append(out, p)
			}
		case "telegram", "lark", "wecom":
			if !harness {
				out = append(out, p)
			}
		}
	}
	return out
}

func workspaceID(ctx context.Context, home, name string) (string, error) {
	path := filepath.Join(home, name)
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		path = filepath.Join(home, "node.sqlite3")
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return uuid.NewV7().String(), nil
	} else if err != nil {
		return "", err
	}
	db, err := sql.Open("sqlite", sqliteURI(path, "ro"))
	if err != nil {
		return "", err
	}
	defer db.Close()
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='node_state')`).Scan(&exists); err != nil {
		return "", err
	}
	if !exists {
		return uuid.NewV7().String(), nil
	}
	var id string
	err = db.QueryRowContext(ctx, `SELECT workspace_id FROM node_state WHERE singleton_key=1`).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.NewV7().String(), nil
	}
	return id, err
}
