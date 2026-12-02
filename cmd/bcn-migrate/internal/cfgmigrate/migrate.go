// Package cfgmigrate converts BCN configuration documents from any legacy
// version (v1 through v5) to the current 0.4 format (v6), faithfully translating
// 0.3's bazaar-contrib-config-versions v1->v5 chain and adding v5->v6.
package cfgmigrate

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"uuid"

	"github.com/BurntSushi/toml"
	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

const (
	// TargetVersion is the current 0.4 configuration version.
	TargetVersion = "6"
	// DefaultDatabaseName is 0.1–0.3's default SQLite filename.
	DefaultDatabaseName = "bcn.sqlite3"
)

var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Options controls configuration migration inputs.
type Options struct {
	// HomeDir is the node home directory used to locate the legacy SQLite database
	// when a v1 config needs to read node_state.workspace_id.
	HomeDir string
	// DBPath overrides the legacy database path for v1 node_state.workspace_id lookup.
	DBPath string
	// GOOS and GOARCH override the platform used to evaluate PEP 508 environment
	// markers on v5 [[contribs]] package requirements (defaults to runtime.GOOS/GOARCH).
	GOOS   string
	GOARCH string
}

// Result describes a completed configuration migration.
type Result struct {
	FromVersion  string
	ToVersion    string
	Changed      bool
	Data         []byte
	Steps        []string
	SourceDBName string
	Plugins      []string
}

// Migrate converts raw TOML bytes from v1..v6 to TargetVersion ("6").
func Migrate(ctx context.Context, raw []byte, opts Options) (Result, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return Result{
			FromVersion: TargetVersion,
			ToVersion:   TargetVersion,
			Changed:     false,
			Data:        raw,
		}, nil
	}

	doc := map[string]any{}
	if _, err := toml.Decode(string(raw), &doc); err != nil {
		return Result{}, fmt.Errorf("config: %w", err)
	}

	fromVersion, err := detectVersion(doc)
	if err != nil {
		return Result{}, err
	}
	if fromVersion == TargetVersion {
		if _, err := config.Parse(raw); err != nil {
			return Result{}, err
		}
		return Result{
			FromVersion: TargetVersion,
			ToVersion:   TargetVersion,
			Changed:     false,
			Data:        raw,
		}, nil
	}

	payload := doc
	var steps []string
	ver := fromVersion

	if ver == "1" {
		payload, err = v1ToV2(ctx, payload, opts)
		if err != nil {
			return Result{}, fmt.Errorf("config v1->v2: %w", err)
		}
		steps = append(steps, "v1->v2")
		ver = "2"
	}
	if ver == "2" {
		payload, err = v2ToV3(payload)
		if err != nil {
			return Result{}, fmt.Errorf("config v2->v3: %w", err)
		}
		steps = append(steps, "v2->v3")
		ver = "3"
	}
	if ver == "3" {
		payload, err = v3ToV4(payload)
		if err != nil {
			return Result{}, fmt.Errorf("config v3->v4: %w", err)
		}
		steps = append(steps, "v3->v4")
		ver = "4"
	}
	if ver == "4" {
		payload, err = v4ToV5(payload)
		if err != nil {
			return Result{}, fmt.Errorf("config v4->v5: %w", err)
		}
		steps = append(steps, "v4->v5")
		ver = "5"
	}
	if ver != "5" {
		return Result{}, fmt.Errorf("config: unsupported version %q", fromVersion)
	}

	v6Doc, dbName, plugins, err := v5ToV6(payload, resolveMarkerEnv(opts.GOOS, opts.GOARCH))
	if err != nil {
		return Result{}, fmt.Errorf("config v5->v6: %w", err)
	}
	steps = append(steps, "v5->v6")

	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(v6Doc); err != nil {
		return Result{}, fmt.Errorf("config: encode v6: %w", err)
	}
	encoded := buf.Bytes()
	if _, err := config.Parse(encoded); err != nil {
		return Result{}, fmt.Errorf("config: validate v6: %w", err)
	}

	return Result{
		FromVersion:  fromVersion,
		ToVersion:    TargetVersion,
		Changed:      true,
		Data:         encoded,
		Steps:        steps,
		SourceDBName: dbName,
		Plugins:      plugins,
	}, nil
}

func detectVersion(doc map[string]any) (string, error) {
	raw, exists := doc["version"]
	if !exists || raw == nil {
		if len(doc) == 0 {
			return TargetVersion, nil
		}
		var hasV1, hasV6, hasOtherLegacy, hasUnknown bool
		for k := range doc {
			switch k {
			case "node", "runtime", "channel":
				hasV1 = true
			case "agents", "starlink", "logging":
				hasV6 = true
			case "agent", "contribs", "contrib_indexes":
				hasOtherLegacy = true
			default:
				hasUnknown = true
			}
		}
		switch {
		case hasV1 && !hasV6 && !hasOtherLegacy && !hasUnknown:
			// Unambiguous 0.1/v1 document (which omitted version and only allowed node/runtime/channel).
			return "1", nil
		case !hasV1 && !hasOtherLegacy && hasV6:
			// Versionless 0.4/v6 document (explicitly accepted by cmd/bcn/internal/configfile).
			return TargetVersion, nil
		default:
			return "", errors.New("config: missing version; cannot determine whether this is a legacy or v6 configuration (specify version explicitly)")
		}
	}
	v, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("config: version must be a string, got %T", raw)
	}
	switch v {
	case "1", "2", "3", "4", "5", "6":
		return v, nil
	default:
		return "", fmt.Errorf("config: unsupported version %q", v)
	}
}

func v1ToV2(ctx context.Context, payload map[string]any, opts Options) (map[string]any, error) {
	nodeTbl, err := optionalTable(payload, "node", "[node]")
	if err != nil {
		return nil, err
	}
	runtimeTbl, err := optionalTable(payload, "runtime", "[runtime]")
	if err != nil {
		return nil, err
	}
	runtimeEnvTbl, err := optionalTable(runtimeTbl, "env", "[runtime.env]")
	if err != nil {
		return nil, err
	}
	channelsTbl, err := optionalTable(payload, "channel", "[channel]")
	if err != nil {
		return nil, err
	}

	channelKind, err := optionalNonEmptyString(nodeTbl, "channel", "node.channel")
	if err != nil {
		return nil, err
	}
	runtimeKind, err := optionalNonEmptyString(nodeTbl, "runtime", "node.runtime")
	if err != nil {
		return nil, err
	}
	if (channelKind == "") != (runtimeKind == "") {
		return nil, errors.New("legacy channel and runtime must be configured together")
	}

	storage, err := optionalNonEmptyString(nodeTbl, "storage", "node.storage")
	if err != nil {
		return nil, err
	}
	if storage == "" {
		storage = "sqlite"
	}
	audit, err := optionalNonEmptyString(nodeTbl, "audit", "node.audit")
	if err != nil {
		return nil, err
	}
	if audit == "" {
		audit = "logging"
	}
	endpoint, err := optionalNonEmptyString(nodeTbl, "endpoint", "node.endpoint")
	if err != nil {
		return nil, err
	}
	dbName, err := optionalNonEmptyString(nodeTbl, "database_name", "node.database_name")
	if err != nil {
		return nil, err
	}
	if err := validateDatabaseName(dbName); err != nil {
		return nil, err
	}

	migratedNode := map[string]any{
		"storage": storage,
		"audit":   audit,
	}
	if dbName != "" {
		migratedNode["database_name"] = dbName
	}
	if endpoint != "" {
		migratedNode["endpoint"] = endpoint
	}

	var agents []map[string]any
	if channelKind != "" && runtimeKind != "" {
		chOpts, err := optionalTable(channelsTbl, channelKind, "[channel."+channelKind+"]")
		if err != nil {
			return nil, err
		}
		migratedChannel := cloneMap(chOpts)
		migratedChannel["kind"] = channelKind
		switch channelKind {
		case "telegram":
			if _, ok := migratedChannel["token_env"]; !ok {
				migratedChannel["token_env"] = "BCN_TELEGRAM_BOT_TOKEN"
			}
		case "wecom":
			if _, ok := migratedChannel["secret_env"]; !ok {
				migratedChannel["secret_env"] = "BCN_WECOM_BOT_SECRET"
			}
		}

		sandboxMode := "workspace-write"
		if rawSandbox, ok := runtimeTbl["sandbox_mode"]; ok && rawSandbox != nil {
			s, ok := rawSandbox.(string)
			if !ok {
				return nil, errors.New("runtime.sandbox_mode must be text")
			}
			if s != "workspace-write" && s != "danger-full-access" {
				return nil, errors.New("runtime.sandbox_mode must be one of: workspace-write, danger-full-access")
			}
			sandboxMode = s
		}

		networkAccess := true
		if rawNet, ok := runtimeTbl["network_access"]; ok && rawNet != nil {
			b, ok := rawNet.(bool)
			if !ok {
				return nil, errors.New("runtime.network_access must be a boolean")
			}
			networkAccess = b
		}

		idleTimeout, err := optionalNonNegativeFloat(runtimeTbl, "idle_timeout", "runtime.idle_timeout")
		if err != nil {
			return nil, err
		}

		envInclude, err := stringList(runtimeEnvTbl["include"], "runtime.env.include")
		if err != nil {
			return nil, err
		}
		if err := validateEnvNames(envInclude, "runtime.env.include"); err != nil {
			return nil, err
		}

		migratedRuntime := map[string]any{
			"kind":           runtimeKind,
			"sandbox_mode":   sandboxMode,
			"network_access": networkAccess,
			"idle_timeout":   idleTimeout,
		}
		model, err := optionalNonEmptyString(runtimeTbl, "model", "runtime.model")
		if err != nil {
			return nil, err
		}
		if model != "" {
			migratedRuntime["model"] = model
		}
		effort, err := optionalNonEmptyString(runtimeTbl, "effort", "runtime.effort")
		if err != nil {
			return nil, err
		}
		if effort != "" {
			migratedRuntime["effort"] = effort
		}
		if len(envInclude) > 0 {
			migratedRuntime["env_include"] = envInclude
		}

		var agentID string
		if storage == "sqlite" {
			agentID, err = readLegacyWorkspaceID(ctx, opts, dbName)
			if err != nil {
				return nil, err
			}
		}
		if agentID == "" {
			agentID = uuid.NewV7().String()
		}
		agents = append(agents, map[string]any{
			"id":      agentID,
			"name":    "default",
			"channel": migratedChannel,
			"runtime": migratedRuntime,
		})
	}

	return map[string]any{
		"version": "2",
		"node":    migratedNode,
		"agent":   agents,
	}, nil
}

func readLegacyWorkspaceID(ctx context.Context, opts Options, dbName string) (string, error) {
	var candidates []string
	if opts.DBPath != "" {
		candidates = []string{opts.DBPath}
	} else if opts.HomeDir != "" {
		name := dbName
		if name == "" {
			name = DefaultDatabaseName
		}
		candidates = append(candidates, filepath.Join(opts.HomeDir, name))
		if name != "node.sqlite3" {
			candidates = append(candidates, filepath.Join(opts.HomeDir, "node.sqlite3"))
		}
	} else {
		return "", nil
	}

	var dbPath string
	for _, cand := range candidates {
		info, err := os.Stat(cand)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return "", fmt.Errorf("cannot inspect legacy SQLite identity at %s: %w", cand, err)
		}
		if info.IsDir() {
			return "", fmt.Errorf("legacy SQLite path %s is a directory", cand)
		}
		dbPath = cand
		break
	}
	if dbPath == "" {
		return "", nil
	}

	u := url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     filepath.ToSlash(dbPath),
		RawQuery: "mode=ro&_pragma=busy_timeout(5000)",
	}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return "", fmt.Errorf("cannot inspect legacy SQLite identity at %s: %w", dbPath, err)
	}
	defer db.Close()

	var exists int
	err = db.QueryRowContext(ctx, "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'node_state'").Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("cannot inspect legacy SQLite identity at %s: %w", dbPath, err)
	}

	var workspaceID sql.NullString
	err = db.QueryRowContext(ctx, "SELECT workspace_id FROM node_state WHERE singleton_key = 1").Scan(&workspaceID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("cannot inspect legacy SQLite identity at %s: %w", dbPath, err)
	}
	if !workspaceID.Valid || workspaceID.String == "" {
		return "", errors.New("legacy node_state.workspace_id is missing")
	}
	return workspaceID.String, nil
}

func v2ToV3(payload map[string]any) (map[string]any, error) {
	rawAgents, err := optionalTableSlice(payload, "agent", "[[agent]]")
	if err != nil {
		return nil, err
	}

	agents := make([]map[string]any, 0, len(rawAgents))
	for i, item := range rawAgents {
		idx := i + 1
		agent := cloneMap(item)
		rt, err := requiredTable(agent["runtime"], fmt.Sprintf("agent #%d.runtime", idx))
		if err != nil {
			return nil, err
		}
		rt = cloneMap(rt)

		idleTimeout, err := optionalNonNegativeFloat(rt, "idle_timeout", fmt.Sprintf("agent #%d.runtime.idle_timeout", idx))
		if err != nil {
			return nil, err
		}
		delete(rt, "idle_timeout")
		agent["idle_timeout"] = idleTimeout

		envInclude, err := stringList(rt["env_include"], fmt.Sprintf("agent #%d.runtime.env_include", idx))
		if err != nil {
			return nil, err
		}
		delete(rt, "env_include")
		if err := validateEnvNames(envInclude, fmt.Sprintf("agent #%d.runtime.env_include", idx)); err != nil {
			return nil, err
		}
		if len(envInclude) > 0 {
			merged := map[string]any{}
			for _, name := range envInclude {
				merged[name] = name
			}
			if existing, ok := rt["env"].(map[string]any); ok {
				maps.Copy(merged, existing)
			}
			rt["env"] = merged
		}

		agent["runtime"] = []map[string]any{rt}
		agents = append(agents, agent)
	}

	out := cloneMap(payload)
	out["version"] = "3"
	out["agent"] = agents
	return out, nil
}

func v3ToV4(payload map[string]any) (map[string]any, error) {
	rawAgents, err := optionalTableSlice(payload, "agent", "[[agent]]")
	if err != nil {
		return nil, err
	}

	agents := make([]map[string]any, 0, len(rawAgents))
	for i, item := range rawAgents {
		idx := i + 1
		agent := cloneMap(item)
		ch, err := requiredTable(agent["channel"], fmt.Sprintf("agent #%d.channel", idx))
		if err != nil {
			return nil, err
		}
		agent["channel"] = []map[string]any{cloneMap(ch)}
		agents = append(agents, agent)
	}

	out := cloneMap(payload)
	out["version"] = "4"
	out["agent"] = agents
	return out, nil
}

func v4ToV5(payload map[string]any) (map[string]any, error) {
	nodeTbl, err := optionalTable(payload, "node", "[node]")
	if err != nil {
		return nil, err
	}
	storage, err := optionalNonEmptyString(nodeTbl, "storage", "node.storage")
	if err != nil {
		return nil, err
	}
	if storage == "" {
		storage = "sqlite"
	}
	dbName, err := optionalNonEmptyString(nodeTbl, "database_name", "node.database_name")
	if err != nil {
		return nil, err
	}
	if dbName == "" {
		dbName = DefaultDatabaseName
	}
	if err := validateDatabaseName(dbName); err != nil {
		return nil, err
	}
	audit, err := optionalNonEmptyString(nodeTbl, "audit", "node.audit")
	if err != nil {
		return nil, err
	}
	if audit == "" {
		audit = "logging"
	}
	if audit != "logging" && audit != "server" {
		return nil, fmt.Errorf("node.audit must be logging or server, got %q", audit)
	}
	control, err := optionalNonEmptyString(nodeTbl, "control", "node.control")
	if err != nil {
		return nil, err
	}
	if control == "" {
		control = "none"
	}
	if control != "none" && control != "server" {
		return nil, fmt.Errorf("node.control must be none or server, got %q", control)
	}
	serverTbl, err := optionalTable(nodeTbl, "server", "[node.server]")
	if err != nil {
		return nil, err
	}

	rawAgents, err := optionalTableSlice(payload, "agent", "[[agent]]")
	if err != nil {
		return nil, err
	}

	agents := make([]map[string]any, 0, len(rawAgents))
	for i, item := range rawAgents {
		idx := i + 1
		id, err := requiredNonEmptyString(item, "id", fmt.Sprintf("agent #%d.id", idx))
		if err != nil {
			return nil, err
		}
		name, err := requiredNonEmptyString(item, "name", fmt.Sprintf("agent #%d.name", idx))
		if err != nil {
			return nil, err
		}
		mode, err := optionalNonEmptyString(item, "mode", fmt.Sprintf("agent #%d.mode", idx))
		if err != nil {
			return nil, err
		}
		if mode == "" {
			mode = "session"
		}
		if mode != "session" && mode != "dangerous_individual" {
			return nil, fmt.Errorf("agent #%d.mode must be session or dangerous_individual", idx)
		}
		idleTimeout, err := optionalNonNegativeFloat(item, "idle_timeout", fmt.Sprintf("agent #%d.idle_timeout", idx))
		if err != nil {
			return nil, err
		}
		channels, err := optionalTableSlice(item, "channel", fmt.Sprintf("agent #%d.channel", idx))
		if err != nil {
			return nil, err
		}
		for j, ch := range channels {
			if _, err := requiredNonEmptyString(ch, "kind", fmt.Sprintf("agent #%d.channel[%d].kind", idx, j)); err != nil {
				return nil, err
			}
		}
		runtimes, err := optionalTableSlice(item, "runtime", fmt.Sprintf("agent #%d.runtime", idx))
		if err != nil {
			return nil, err
		}
		harnesses := make([]map[string]any, 0, len(runtimes))
		policy := "workspace-write"
		for j, rt := range runtimes {
			if _, err := requiredNonEmptyString(rt, "kind", fmt.Sprintf("agent #%d.runtime[%d].kind", idx, j)); err != nil {
				return nil, err
			}
			h := cloneMap(rt)
			if j == 0 {
				if p, ok := h["sandbox_mode"].(string); ok && p != "" {
					policy = p
				}
			}
			delete(h, "sandbox_mode")
			delete(h, "network_access")
			delete(h, "env")
			harnesses = append(harnesses, h)
		}

		outAgent := map[string]any{
			"id":           id,
			"name":         name,
			"mode":         mode,
			"idle_timeout": idleTimeout,
			"channel":      cloneTableSlice(channels),
			"harness":      harnesses,
		}
		if mode == "session" {
			outAgent["session"] = map[string]any{
				"config": map[string]any{
					"sandbox": map[string]any{
						"policy": policy,
					},
				},
			}
		}
		agents = append(agents, outAgent)
	}

	contribs := []map[string]any{
		{
			"package": "bazaar-contrib-storage",
			"enabled": []map[string]any{
				{"entry": "storage", "config": map[string]any{}},
				{"entry": "database", "config": map[string]any{"backend": storage}},
			},
		},
		{
			"package": "bazaar-contrib-sqlite",
			"enabled": []map[string]any{
				{"entry": "sqlite", "config": map[string]any{"name": dbName}},
			},
		},
		{
			"package": "bazaar-contrib-logging",
			"enabled": []map[string]any{
				{"entry": "logging", "config": map[string]any{}},
			},
		},
	}

	if serverURL, ok := serverTbl["url"].(string); ok && serverURL != "" && (audit == "server" || control == "server") {
		slCfg := map[string]any{"server": serverURL}
		if tokenEnv, ok := serverTbl["token_env"].(string); ok && tokenEnv != "" {
			slCfg["token_env"] = tokenEnv
		}
		if token, ok := serverTbl["token"].(string); ok && token != "" {
			slCfg["token"] = token
		}
		contribs = append(contribs, map[string]any{
			"package": "bazaar-contrib-starlink",
			"enabled": []map[string]any{
				{"entry": "starlink", "config": slCfg},
			},
		})
	}

	if len(agents) > 0 {
		contribs = append(contribs, map[string]any{
			"package": "bazaar-contrib-agent",
			"enabled": []map[string]any{
				{"entry": "agent", "config": map[string]any{"agents": agents}},
			},
		})
	}

	return map[string]any{
		"version":  "5",
		"contribs": contribs,
	}, nil
}

func v5ToV6(payload map[string]any, env markerEnv) (map[string]any, string, []string, error) {
	contribs, err := optionalTableSlice(payload, "contribs", "[[contribs]]")
	if err != nil {
		return nil, "", nil, err
	}

	dbName := DefaultDatabaseName
	var agents []config.Agent
	var starlink map[string]any
	var loggingCfg map[string]any
	pluginSet := map[string]bool{}

	for idx, pkg := range contribs {
		if rawPkg, exists := pkg["package"]; exists && rawPkg != nil {
			pkgSpec, ok := rawPkg.(string)
			if !ok {
				return nil, "", nil, fmt.Errorf("contribs[%d].package must be text", idx)
			}
			applies, err := packageApplies(pkgSpec, env)
			if err != nil {
				return nil, "", nil, fmt.Errorf("contribs[%d].package: %w", idx, err)
			}
			if !applies {
				continue
			}
		}
		enabled, err := optionalTableSlice(pkg, "enabled", "contribs.enabled")
		if err != nil {
			return nil, "", nil, err
		}
		for _, entry := range enabled {
			name, _ := entry["entry"].(string)
			cfg, err := optionalTable(entry, "config", fmt.Sprintf("contribs.enabled[%s].config", name))
			if err != nil {
				return nil, "", nil, err
			}
			switch name {
			case "database":
				if backend, ok := cfg["backend"].(string); ok && backend != "" && backend != "sqlite" {
					return nil, "", nil, fmt.Errorf("unsupported storage backend %q: 0.4 standalone bcn uses sqlite (embed the Go SDK for external databases)", backend)
				}
			case "sqlite":
				if rawName, ok := cfg["name"]; ok && rawName != nil {
					s, ok := rawName.(string)
					if !ok || strings.TrimSpace(s) == "" {
						return nil, "", nil, errors.New("sqlite.name must be non-empty text")
					}
					if err := validateDatabaseName(s); err != nil {
						return nil, "", nil, err
					}
					dbName = s
				}
			case "agent":
				rawAgents, err := optionalTableSlice(cfg, "agents", "agent.config.agents")
				if err != nil {
					return nil, "", nil, err
				}
				for i, item := range rawAgents {
					a, err := convertV5Agent(item, i+1)
					if err != nil {
						return nil, "", nil, err
					}
					for _, p := range a.Channel {
						if k := p.Kind(); k != "" {
							pluginSet[k] = true
						}
					}
					for _, p := range a.Harness {
						if k := p.Kind(); k != "" {
							pluginSet[k] = true
						}
					}
					agents = append(agents, a)
				}
			case "starlink":
				if len(cfg) > 0 {
					sl := cloneMap(cfg)
					if _, ok := sl["kind"]; !ok {
						sl["kind"] = "starlink"
					}
					starlink = sl
					if kind, ok := sl["kind"].(string); ok && kind != "" {
						pluginSet[kind] = true
					}
				}
			case "logging":
				if len(cfg) > 0 {
					converted, err := convertV5Logging(cfg)
					if err != nil {
						return nil, "", nil, err
					}
					if len(converted) > 0 {
						loggingCfg = converted
					}
				}
			}
		}
	}

	out := map[string]any{
		"version": TargetVersion,
	}
	if len(loggingCfg) > 0 {
		out["logging"] = loggingCfg
	}
	if len(starlink) > 0 {
		out["starlink"] = starlink
	}
	if len(agents) > 0 {
		out["agents"] = agents
	}

	plugins := make([]string, 0, len(pluginSet))
	for k := range pluginSet {
		plugins = append(plugins, k)
	}
	slices.Sort(plugins)
	return out, dbName, plugins, nil
}

func convertV5Agent(raw map[string]any, idx int) (config.Agent, error) {
	id, err := requiredNonEmptyString(raw, "id", fmt.Sprintf("agent #%d.id", idx))
	if err != nil {
		return config.Agent{}, err
	}
	name, err := requiredNonEmptyString(raw, "name", fmt.Sprintf("agent #%d.name", idx))
	if err != nil {
		return config.Agent{}, err
	}
	mode, err := optionalNonEmptyString(raw, "mode", fmt.Sprintf("agent #%d.mode", idx))
	if err != nil {
		return config.Agent{}, err
	}
	if mode == "" {
		mode = "session"
	}
	idleTimeout, err := optionalNonNegativeFloat(raw, "idle_timeout", fmt.Sprintf("agent #%d.idle_timeout", idx))
	if err != nil {
		return config.Agent{}, err
	}
	sandbox := ""
	if mode == "session" {
		if sessTbl, err := optionalTable(raw, "session", fmt.Sprintf("agent #%d.session", idx)); err != nil {
			return config.Agent{}, err
		} else if len(sessTbl) > 0 {
			cfgTbl, err := optionalTable(sessTbl, "config", fmt.Sprintf("agent #%d.session.config", idx))
			if err != nil {
				return config.Agent{}, err
			}
			sbTbl, err := optionalTable(cfgTbl, "sandbox", fmt.Sprintf("agent #%d.session.config.sandbox", idx))
			if err != nil {
				return config.Agent{}, err
			}
			policy, err := optionalNonEmptyString(sbTbl, "policy", fmt.Sprintf("agent #%d.session.config.sandbox.policy", idx))
			if err != nil {
				return config.Agent{}, err
			}
			sandbox = policy
		}
	}

	rawChannels, err := optionalTableSlice(raw, "channel", fmt.Sprintf("agent #%d.channel", idx))
	if err != nil {
		return config.Agent{}, err
	}
	channels := make([]config.Provider, 0, len(rawChannels))
	for _, ch := range rawChannels {
		channels = append(channels, config.Provider(cloneMap(ch)))
	}

	rawHarnesses, err := optionalTableSlice(raw, "harness", fmt.Sprintf("agent #%d.harness", idx))
	if err != nil {
		return config.Agent{}, err
	}
	harnesses := make([]config.Provider, 0, len(rawHarnesses))
	for _, h := range rawHarnesses {
		harnesses = append(harnesses, config.Provider(cloneMap(h)))
	}

	return config.Agent{
		ID:          id,
		Name:        name,
		Mode:        mode,
		Sandbox:     sandbox,
		IdleTimeout: idleTimeout,
		Harness:     harnesses,
		Channel:     channels,
	}, nil
}

func convertV5Logging(cfg map[string]any) (map[string]any, error) {
	out := map[string]any{}
	if v, ok := cfg["level"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return nil, errors.New("logging.level must be text")
		}
		lower := strings.ToLower(strings.TrimSpace(s))
		switch lower {
		case "debug", "info", "warning", "error":
			out["level"] = lower
		default:
			return nil, fmt.Errorf("logging.level must be debug, info, warning, or error, got %q", s)
		}
	}
	if v, ok := cfg["format"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return nil, errors.New("logging.format must be text")
		}
		if s != "text" && s != "json" {
			return nil, fmt.Errorf("logging.format must be text or json, got %q", s)
		}
		out["format"] = s
	}
	if v, ok := cfg["path"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return nil, errors.New("logging.path must be text")
		}
		if s != "" {
			out["path"] = s
		}
	}
	if v, ok := cfg["paths"]; ok && v != nil {
		tbl, err := requiredTable(v, "logging.paths")
		if err != nil {
			return nil, err
		}
		paths := map[string]string{}
		for k, val := range tbl {
			switch k {
			case "debug", "info", "warning", "error":
			default:
				return nil, fmt.Errorf("logging.paths.%s is not a valid log level", k)
			}
			s, ok := val.(string)
			if !ok {
				return nil, fmt.Errorf("logging.paths.%s must be text", k)
			}
			if s != "" {
				paths[k] = s
			}
		}
		if len(paths) > 0 {
			out["paths"] = paths
		}
	}
	if v, ok := cfg["retention_days"]; ok && v != nil {
		n, err := parsePositiveInt64(v, "logging.retention_days")
		if err != nil {
			return nil, err
		}
		out["retention_days"] = n
	}
	if v, ok := cfg["max_size"]; ok && v != nil {
		n, err := parseByteSize(v)
		if err != nil {
			return nil, fmt.Errorf("logging.max_size: %w", err)
		}
		out["max_size"] = n
	}
	return out, nil
}

// parseByteSize parses either an integer byte count or Pydantic ByteSize text
// such as "20MB", "10MiB", "512KB", "1GiB".
func parseByteSize(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		if x <= 0 {
			return 0, errors.New("must be > 0")
		}
		return x, nil
	case int:
		if x <= 0 {
			return 0, errors.New("must be > 0")
		}
		return int64(x), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x <= 0 {
			return 0, errors.New("must be a positive finite number")
		}
		return int64(math.Round(x)), nil
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, errors.New("empty byte size")
		}
		idx := 0
		for idx < len(s) && ((s[idx] >= '0' && s[idx] <= '9') || s[idx] == '.') {
			idx++
		}
		if idx == 0 {
			return 0, fmt.Errorf("invalid byte size %q", x)
		}
		num, err := strconv.ParseFloat(s[:idx], 64)
		if err != nil || math.IsNaN(num) || math.IsInf(num, 0) || num <= 0 {
			return 0, fmt.Errorf("invalid byte size %q", x)
		}
		unit := strings.ToLower(strings.TrimSpace(s[idx:]))
		var mult float64
		switch unit {
		case "", "b":
			mult = 1
		case "k", "kb":
			mult = 1_000
		case "m", "mb":
			mult = 1_000_000
		case "g", "gb":
			mult = 1_000_000_000
		case "t", "tb":
			mult = 1_000_000_000_000
		case "ki", "kib":
			mult = 1 << 10
		case "mi", "mib":
			mult = 1 << 20
		case "gi", "gib":
			mult = 1 << 30
		case "ti", "tib":
			mult = 1 << 40
		default:
			return 0, fmt.Errorf("unknown byte unit %q in %q", unit, x)
		}
		res := math.Round(num * mult)
		if res <= 0 || res > float64(math.MaxInt64) {
			return 0, fmt.Errorf("byte size %q out of range", x)
		}
		return int64(res), nil
	default:
		return 0, fmt.Errorf("unsupported type %T", v)
	}
}

func parsePositiveInt64(v any, field string) (int64, error) {
	switch x := v.(type) {
	case int64:
		if x <= 0 {
			return 0, fmt.Errorf("%s must be >= 1", field)
		}
		return x, nil
	case int:
		if x <= 0 {
			return 0, fmt.Errorf("%s must be >= 1", field)
		}
		return int64(x), nil
	default:
		return 0, fmt.Errorf("%s must be an integer", field)
	}
}

func optionalTable(parent map[string]any, key, field string) (map[string]any, error) {
	v, ok := parent[key]
	if !ok || v == nil {
		return map[string]any{}, nil
	}
	return requiredTable(v, field)
}

func requiredTable(v any, field string) (map[string]any, error) {
	tbl, ok := v.(map[string]any)
	if !ok || tbl == nil {
		return nil, fmt.Errorf("%s must be a TOML table", field)
	}
	return tbl, nil
}

func optionalTableSlice(parent map[string]any, key, field string) ([]map[string]any, error) {
	v, ok := parent[key]
	if !ok || v == nil {
		return nil, nil
	}
	switch s := v.(type) {
	case []map[string]any:
		return s, nil
	case []any:
		out := make([]map[string]any, 0, len(s))
		for _, item := range s {
			tbl, ok := item.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s must be an array of TOML tables", field)
			}
			out = append(out, tbl)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%s must be an array of TOML tables", field)
	}
}

func requiredNonEmptyString(parent map[string]any, key, field string) (string, error) {
	v, ok := parent[key]
	if !ok || v == nil {
		return "", fmt.Errorf("%s must be non-empty text", field)
	}
	s, ok := v.(string)
	if !ok || s == "" {
		return "", fmt.Errorf("%s must be non-empty text", field)
	}
	return s, nil
}

func optionalNonEmptyString(parent map[string]any, key, field string) (string, error) {
	v, ok := parent[key]
	if !ok || v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok || s == "" {
		return "", fmt.Errorf("%s must be non-empty text", field)
	}
	return s, nil
}

func optionalNonNegativeFloat(parent map[string]any, key, field string) (float64, error) {
	v, ok := parent[key]
	if !ok || v == nil {
		return 0, nil
	}
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case int64:
		f = float64(x)
	case int:
		f = float64(x)
	default:
		return 0, fmt.Errorf("%s must be a non-negative finite number", field)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, fmt.Errorf("%s must be a non-negative finite number", field)
	}
	return f, nil
}

func stringList(v any, field string) ([]string, error) {
	if v == nil {
		return nil, nil
	}
	var out []string
	seen := map[string]bool{}
	switch s := v.(type) {
	case []string:
		out = slices.Clone(s)
	case []any:
		out = make([]string, 0, len(s))
		for _, item := range s {
			str, ok := item.(string)
			if !ok || str == "" {
				return nil, fmt.Errorf("%s must be an array of non-empty text", field)
			}
			out = append(out, str)
		}
	default:
		return nil, fmt.Errorf("%s must be an array of non-empty text", field)
	}
	for _, item := range out {
		if item == "" {
			return nil, fmt.Errorf("%s must be an array of non-empty text", field)
		}
		if seen[item] {
			return nil, fmt.Errorf("%s cannot contain duplicates", field)
		}
		seen[item] = true
	}
	return out, nil
}

func validateEnvNames(names []string, field string) error {
	for _, name := range names {
		if !envNamePattern.MatchString(name) {
			return fmt.Errorf("%s contains an invalid environment name: %s", field, name)
		}
	}
	return nil
}

func validateDatabaseName(name string) error {
	if name == "" {
		return nil
	}
	if name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return errors.New("database_name must be a single path component")
	}
	return nil
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneTableSlice(src []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(src))
	for _, m := range src {
		out = append(out, cloneMap(m))
	}
	return out
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []map[string]any:
		return cloneTableSlice(x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cloneValue(item)
		}
		return out
	case []string:
		return slices.Clone(x)
	default:
		return v
	}
}
