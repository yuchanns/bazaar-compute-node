package main

// Keep this published file format independent of the core's current Go types.
// A future format adds its own type and a registered v6-to-v7 transition.
type configV6 struct {
	Lang     string         `toml:"lang,omitempty"`
	Agents   []agentV6      `toml:"agents,omitempty"`
	Logging  map[string]any `toml:"logging,omitempty"`
	Starlink map[string]any `toml:"starlink,omitempty"`
}

type agentV6 struct {
	ID          string     `toml:"id"`
	Name        string     `toml:"name"`
	Mode        string     `toml:"mode"`
	Sandbox     string     `toml:"sandbox,omitempty"`
	IdleTimeout float64    `toml:"idle_timeout"`
	Harness     []provider `toml:"harness"`
	Channel     []provider `toml:"channel"`
}
