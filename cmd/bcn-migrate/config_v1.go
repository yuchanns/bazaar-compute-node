package main

import "github.com/BurntSushi/toml"

type nodeConfig struct {
	Lang         string `toml:"lang,omitempty"`
	Channel      string `toml:"channel,omitempty"`
	Runtime      string `toml:"runtime,omitempty"`
	DatabaseName string `toml:"database_name,omitempty"`
	Audit        string `toml:"audit,omitempty"`
	Control      string `toml:"control,omitempty"`
	Server       struct {
		URL      string `toml:"url,omitempty"`
		TokenEnv string `toml:"token_env,omitempty"`
	} `toml:"server,omitempty"`
}

type configV1 struct {
	Node    nodeConfig
	Runtime provider
	Channel map[string]provider
}

func v1ToV2(m *configMigration, data []byte) ([]byte, error) {
	var old configV1
	if _, err := toml.Decode(string(data), &old); err != nil {
		return nil, err
	}
	out := configV2{Node: old.Node}
	out.Node.Channel, out.Node.Runtime = "", ""
	if old.Node.Channel != "" || old.Node.Runtime != "" {
		name := old.Node.DatabaseName
		if name == "" {
			name = "bcn.sqlite3"
		}
		id, err := workspaceID(m.Context, m.home, name)
		if err != nil {
			return nil, err
		}
		ch := old.Channel[old.Node.Channel]
		if ch == nil {
			ch = provider{}
		}
		ch["kind"] = old.Node.Channel
		if old.Node.Channel == "telegram" && ch["token_env"] == nil {
			ch["token_env"] = "BCN_TELEGRAM_BOT_TOKEN"
		}
		if old.Node.Channel == "wecom" && ch["secret_env"] == nil {
			ch["secret_env"] = "BCN_WECOM_BOT_SECRET"
		}
		rt := old.Runtime
		if rt == nil {
			rt = provider{}
		}
		rt["kind"] = old.Node.Runtime
		if rt["sandbox_mode"] == nil {
			rt["sandbox_mode"] = "workspace-write"
		}
		if env, ok := rt["env"].(map[string]any); ok {
			if include, ok := env["include"]; ok {
				rt["env_include"] = include
			}
		}
		delete(rt, "env")
		out.Agent = append(out.Agent, agentV2{ID: id, Name: "default", Channel: ch, Runtime: rt})
	}
	return encodeConfig(out)
}
