package main

import "github.com/BurntSushi/toml"

type configV4 struct {
	Node  nodeConfig `toml:"node"`
	Agent []agentV4  `toml:"agent,omitempty"`
}

type agentV4 struct {
	ID          string     `toml:"id"`
	Name        string     `toml:"name"`
	Mode        string     `toml:"mode,omitempty"`
	IdleTimeout float64    `toml:"idle_timeout"`
	Channel     []provider `toml:"channel"`
	Runtime     []provider `toml:"runtime"`
}

func v4ToV5(_ *configMigration, data []byte) ([]byte, error) {
	var old configV4
	if _, err := toml.Decode(string(data), &old); err != nil {
		return nil, err
	}
	out := configV5{Lang: old.Node.Lang}
	add := func(entry string, cfg map[string]any) {
		out.Contribs = append(out.Contribs, contribV5{Package: "bazaar-contrib-" + entry, Enabled: []entryV5{{Entry: entry, Config: cfg}}})
	}
	name := old.Node.DatabaseName
	if name == "" {
		name = "bcn.sqlite3"
	}
	add("sqlite", map[string]any{"name": name})
	add("logging", map[string]any{})
	if old.Node.Server.URL != "" && (old.Node.Audit == "server" || old.Node.Control == "server") {
		cfg := map[string]any{"server": old.Node.Server.URL}
		if old.Node.Server.TokenEnv != "" {
			cfg["token_env"] = old.Node.Server.TokenEnv
		}
		add("starlink", cfg)
	}
	var agents []agentV5
	for _, a := range old.Agent {
		dst := agentV5{ID: a.ID, Name: a.Name, Mode: a.Mode, IdleTimeout: a.IdleTimeout, Channel: a.Channel, Harness: a.Runtime}
		if dst.Mode == "" {
			dst.Mode = "session"
		}
		if dst.Mode == "session" {
			dst.Session.Config.Sandbox.Policy = "workspace-write"
			if len(dst.Harness) > 0 {
				if policy, ok := dst.Harness[0]["sandbox_mode"].(string); ok {
					dst.Session.Config.Sandbox.Policy = policy
				}
			}
		}
		for _, h := range dst.Harness {
			delete(h, "sandbox_mode")
			delete(h, "network_access")
			delete(h, "env")
		}
		agents = append(agents, dst)
	}
	if len(agents) > 0 {
		add("agent", map[string]any{"agents": agents})
	}
	return encodeConfig(out)
}
