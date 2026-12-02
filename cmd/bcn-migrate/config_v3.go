package main

import "github.com/BurntSushi/toml"

type configV3 struct {
	Node  nodeConfig `toml:"node"`
	Agent []agentV3  `toml:"agent,omitempty"`
}

type agentV3 struct {
	ID          string     `toml:"id"`
	Name        string     `toml:"name"`
	Mode        string     `toml:"mode,omitempty"`
	IdleTimeout float64    `toml:"idle_timeout"`
	Channel     provider   `toml:"channel"`
	Runtime     []provider `toml:"runtime"`
}

func v3ToV4(_ *configMigration, data []byte) ([]byte, error) {
	var old configV3
	if _, err := toml.Decode(string(data), &old); err != nil {
		return nil, err
	}
	out := configV4{Node: old.Node}
	for _, a := range old.Agent {
		out.Agent = append(out.Agent, agentV4{ID: a.ID, Name: a.Name, Mode: a.Mode, IdleTimeout: a.IdleTimeout, Channel: []provider{a.Channel}, Runtime: a.Runtime})
	}
	return encodeConfig(out)
}
