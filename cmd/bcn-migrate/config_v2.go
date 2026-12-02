package main

import "github.com/BurntSushi/toml"

type configV2 struct {
	Node  nodeConfig `toml:"node"`
	Agent []agentV2  `toml:"agent,omitempty"`
}

type agentV2 struct {
	ID      string   `toml:"id"`
	Name    string   `toml:"name"`
	Mode    string   `toml:"mode,omitempty"`
	Channel provider `toml:"channel"`
	Runtime provider `toml:"runtime"`
}

func v2ToV3(_ *configMigration, data []byte) ([]byte, error) {
	var old configV2
	_, err := toml.Decode(string(data), &old)
	if err != nil {
		return nil, err
	}
	// Decode the numeric field with TOML's integer-to-float support.
	var timing struct {
		Agent []struct {
			Runtime struct {
				IdleTimeout float64  `toml:"idle_timeout"`
				EnvInclude  []string `toml:"env_include"`
			}
		}
	}
	if _, err := toml.Decode(string(data), &timing); err != nil {
		return nil, err
	}
	out := configV3{Node: old.Node}
	for i, a := range old.Agent {
		rt := a.Runtime
		settings := timing.Agent[i].Runtime
		delete(rt, "idle_timeout")
		delete(rt, "env_include")
		if len(settings.EnvInclude) > 0 {
			env, _ := rt["env"].(map[string]any)
			if env == nil {
				env = map[string]any{}
			}
			for _, name := range settings.EnvInclude {
				if _, exists := env[name]; !exists {
					env[name] = name
				}
			}
			rt["env"] = env
		}
		out.Agent = append(out.Agent, agentV3{ID: a.ID, Name: a.Name, Mode: a.Mode, IdleTimeout: settings.IdleTimeout, Channel: a.Channel, Runtime: []provider{rt}})
	}
	return encodeConfig(out)
}
