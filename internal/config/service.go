package config

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// ServiceName is the native service that registers itself as .config.
const ServiceName = "bcn_config"

// Contrib provides .config over source, starting from the document New loaded; each
// agent's workspace is its id under workspaces.
func Contrib(source Source, initial Config, workspaces string) *contrib.Contrib {
	return contrib.New("config", contrib.WithService(ServiceName, func() runtime.ServiceHandler {
		return &service{source: source, initial: initial, workspaces: workspaces}
	}))
}

type service struct {
	source     Source
	initial    Config
	workspaces string
	node       *runtime.Node
	handle     uint32
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	s.node, s.handle = actor.Node(), actor.Handle()
	s.node.Command(actor, "REG", ".config")
	return nil
}

// Dispatch takes agents() and update(op, args...) from .supervisor; op is add(values),
// edit(selector, values) or remove(selector). An update reads the source, applies op,
// and saves against the revision it read; the reply is ("ok", agent, agents) or
// ("error", message), and nothing is applied when the save fails.
func (s *service) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, _ := runtime.UnpackGoValues(msg.Data)
	if len(args) == 0 {
		return nil
	}
	switch args[0] {
	case "agents":
		s.reply(msg.Source, msg.Session, []any{s.running(s.initial), s.runningJSON(s.initial.Agents)}, nil)
	case "revision":
		go func(source uint32, session int32) {
			_, rev, err := s.source.Load(context.Background())
			s.reply(source, session, []any{rev}, err)
		}(msg.Source, msg.Session)
	case "starlink":
		s.reply(msg.Source, msg.Session, []any{providersToLua(s.initial.Starlink)}, nil)
	case "update":
		go func(source uint32, session int32) {
			agent, cfg, err := s.update(args[1:])
			s.reply(source, session, []any{AgentToLua(agent), s.running(cfg), agentJSON(agent), s.runningJSON(cfg.Agents)}, err)
		}(msg.Source, msg.Session)
	case "plugin":
		go func(source uint32, session int32) {
			kind, _ := at(args, 1).(string)
			name, _ := at(args, 2).(string)
			cfg, err := s.updatePlugin(kind, name, at(args, 3))
			if err != nil {
				s.reply(source, session, nil, err)
				return
			}
			if kind == "starlink" {
				for _, p := range cfg.Starlink {
					if p.Kind() == name {
						s.reply(source, session, []any{cloneValue(map[string]any(p))}, nil)
						return
					}
				}
			}
			s.reply(source, session, []any{s.running(cfg), s.runningJSON(cfg.Agents)}, nil)
		}(msg.Source, msg.Session)
	}
	return nil
}

func (s *service) update(args []any) (Agent, Config, error) {
	op, _ := at(args, 0).(string)
	var expected *string
	if op == "edit" {
		if rev, ok := at(args, 3).(string); ok {
			expected = &rev
		}
	}
	var agent Agent
	c, err := Update(context.Background(), s.source, expected, func(c Config) (Config, error) {
		switch op {
		case "add":
			incoming, err := agentFromArg(at(args, 1))
			if err != nil {
				return c, err
			}
			c, agent, err = c.Add(incoming)
			return c, err
		case "edit":
			selector, _ := at(args, 1).(string)
			incoming, err := agentFromArg(at(args, 2))
			if err != nil {
				return c, err
			}
			c, agent, err = c.Edit(selector, func(a *Agent) { *a = incoming })
			return c, err
		case "remove":
			selector, _ := at(args, 1).(string)
			var err error
			c, agent, err = c.Remove(selector)
			return c, err
		default:
			return c, fmt.Errorf("config: unknown update %q", op)
		}
	})
	return agent, c, err
}

func (s *service) updatePlugin(kind, name string, rawValues any) (Config, error) {
	values, err := objectFromArg(rawValues, "plugin options")
	if err != nil {
		return Config{}, err
	}
	return Update(context.Background(), s.source, nil, func(c Config) (Config, error) {
		return c.SetPluginOptions(kind, name, values)
	})
}

func objectFromArg(v any, label string) (map[string]any, error) {
	switch x := v.(type) {
	case string:
		parsed, err := lualib.UnmarshalJSONAny([]byte(x))
		if err != nil {
			return nil, fmt.Errorf("config: invalid %s: %w", label, err)
		}
		if m, ok := parsed.(map[string]any); ok {
			return m, nil
		}
	case map[any]any:
		if m, ok := lualib.UnpackToGo(x).(map[string]any); ok {
			return m, nil
		}
	}
	return nil, fmt.Errorf("config: %s must be an object", label)
}

func agentFromArg(v any) (Agent, error) {
	if t, ok := v.(map[any]any); ok {
		return AgentFromLua(t)
	}
	m, err := objectFromArg(v, "agent values")
	if err != nil {
		return Agent{}, err
	}
	return AgentFromMap(m)
}

// AgentFromMap reads an agent values map, rejecting non-string scalar fields,
// non-numeric idle_timeout values, and malformed provider lists.
func AgentFromMap(m map[string]any) (Agent, error) {
	if m == nil {
		return Agent{}, errors.New("config: agent values must be an object")
	}
	a, err := agentScalarsFrom(func(k string) (any, bool) { v, ok := m[k]; return v, ok })
	if err != nil {
		return Agent{}, err
	}
	for _, scope := range []struct {
		key string
		to  *[]Provider
	}{{"channel", &a.Channel}, {"harness", &a.Harness}} {
		raw, present := m[scope.key]
		if !present || raw == nil {
			continue
		}
		items, ok := raw.([]any)
		if !ok {
			return Agent{}, fmt.Errorf("config: %s must be a list", scope.key)
		}
		out := make([]Provider, 0, len(items))
		for _, item := range items {
			p, ok := item.(map[string]any)
			if !ok {
				return Agent{}, fmt.Errorf("config: %s entry must be an object", scope.key)
			}
			out = append(out, Provider(p))
		}
		*scope.to = out
	}
	return a, nil
}

func agentScalarsFrom(get func(string) (any, bool)) (Agent, error) {
	a := Agent{}
	for _, f := range []struct {
		key string
		dst *string
	}{{"id", &a.ID}, {"name", &a.Name}, {"mode", &a.Mode}, {"sandbox", &a.Sandbox}} {
		raw, present := get(f.key)
		if !present || raw == nil {
			continue
		}
		s, ok := raw.(string)
		if !ok {
			return Agent{}, fmt.Errorf("config: agent %s must be a string", f.key)
		}
		*f.dst = s
	}
	if raw, present := get("idle_timeout"); present && raw != nil {
		switch v := raw.(type) {
		case float64:
			a.IdleTimeout = v
		case float32:
			a.IdleTimeout = float64(v)
		case int64:
			a.IdleTimeout = float64(v)
		case int:
			a.IdleTimeout = float64(v)
		default:
			return Agent{}, fmt.Errorf("config: agent idle_timeout must be a number, got %T", raw)
		}
	}
	return a, nil
}

func agentJSON(a Agent) string {
	data, err := json.Marshal(AgentToLua(a))
	if err != nil {
		return ""
	}
	return string(data)
}

func (s *service) runningJSON(agents []Agent) map[string]any {
	out := make(map[string]any, len(agents))
	for _, a := range agents {
		m := AgentToLua(a)
		m["workspace"] = filepath.Join(s.workspaces, a.ID)
		if data, err := json.Marshal(m); err == nil {
			out[a.ID] = string(data)
		}
	}
	return out
}

func at(args []any, i int) any {
	if i >= len(args) {
		return nil
	}
	return args[i]
}

func (s *service) reply(dest uint32, session int32, out []any, err error) {
	if session == 0 {
		return
	}
	values := append([]any{"ok"}, out...)
	if err != nil {
		values = []any{"error", err.Error(), "CONFIG_ERROR"}
	}
	data, packErr := runtime.PackGoValues(values...)
	if packErr != nil {
		data, _ = runtime.PackGoValues("error", packErr.Error())
	}
	s.node.Send(nil, s.handle, dest, runtime.PTypeResponse, session, data)
}

func (s *service) Signal(*runtime.Actor, int) {}
func (s *service) Close(*runtime.Actor)       {}

// running is the agents .supervisor runs, each with its workspace and merged plugin defaults.
func (s *service) running(c Config) []any {
	out := make([]any, len(c.Agents))
	for i, a := range c.Agents {
		out[i] = map[string]any{
			"id": a.ID, "name": a.Name, "mode": a.Mode, "sandbox": a.Sandbox, "idle_timeout": a.IdleTimeout,
			"channel":   effectiveProvidersToLua(a.Channel, c.Plugins),
			"harness":   effectiveProvidersToLua(a.Harness, c.Plugins),
			"workspace": filepath.Join(s.workspaces, a.ID),
		}
	}
	return out
}

func effectiveProvidersToLua(ps []Provider, plugins map[string]map[string]any) []any {
	if len(plugins) == 0 {
		return providersToLua(ps)
	}
	out := make([]any, len(ps))
	for i, p := range ps {
		defaults := plugins[p.Kind()]
		if len(defaults) == 0 {
			out[i] = cloneValue(map[string]any(p))
			continue
		}
		merged := cloneValue(defaults).(map[string]any)
		mergeOptions(merged, map[string]any(p), true)
		out[i] = merged
	}
	return out
}

// AgentToLua is an agent as a table with its configuration's names.
func AgentToLua(a Agent) map[string]any {
	return map[string]any{
		"id": a.ID, "name": a.Name, "mode": a.Mode, "sandbox": a.Sandbox, "idle_timeout": a.IdleTimeout,
		"channel": providersToLua(a.Channel), "harness": providersToLua(a.Harness),
	}
}

// AgentsToLua is a list of agent tables.
func AgentsToLua(agents []Agent) []any {
	out := make([]any, len(agents))
	for i, a := range agents {
		out[i] = AgentToLua(a)
	}
	return out
}

// AgentFromLua reads an agent table written with AgentToLua's names.
func AgentFromLua(t map[any]any) (Agent, error) {
	if t == nil {
		return Agent{}, errors.New("config: agent values must be an object")
	}
	a, err := agentScalarsFrom(func(k string) (any, bool) { v, ok := t[k]; return v, ok })
	if err != nil {
		return Agent{}, err
	}
	if a.Channel, err = providersFromLua("channel", t["channel"]); err != nil {
		return Agent{}, err
	}
	if a.Harness, err = providersFromLua("harness", t["harness"]); err != nil {
		return Agent{}, err
	}
	return a, nil
}

func providersToLua(ps []Provider) []any {
	out := make([]any, len(ps))
	for i, p := range ps {
		out[i] = cloneValue(map[string]any(p))
	}
	return out
}

func providersFromLua(scope string, v any) ([]Provider, error) {
	if v == nil {
		return nil, nil
	}
	list, ok := v.(map[any]any)
	if !ok {
		return nil, fmt.Errorf("config: %s must be a list", scope)
	}
	var out []Provider
	for i := int64(1); ; i++ {
		raw, present := list[i]
		if !present {
			return out, nil
		}
		item, ok := raw.(map[any]any)
		if !ok {
			return nil, fmt.Errorf("config: %s entry must be an object", scope)
		}
		m, ok := lualib.UnpackToGo(item).(map[string]any)
		if !ok {
			return nil, fmt.Errorf("config: %s entry must be an object", scope)
		}
		out = append(out, Provider(m))
	}
}
