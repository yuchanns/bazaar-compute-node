package config

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"path/filepath"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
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
		s.reply(msg.Source, msg.Session, []any{s.running(s.initial.Agents), s.runningJSON(s.initial.Agents)}, nil)
	case "starlink":
		var sl any
		if len(s.initial.Starlink) > 0 {
			sl = luaValue(map[string]any(s.initial.Starlink))
		}
		s.reply(msg.Source, msg.Session, []any{sl}, nil)
	case "update":
		go func(source uint32, session int32) {
			agent, agents, err := s.update(args[1:])
			s.reply(source, session, []any{AgentToLua(agent), s.running(agents), agentJSON(agent), s.runningJSON(agents)}, err)
		}(msg.Source, msg.Session)
	}
	return nil
}

func (s *service) update(args []any) (Agent, []Agent, error) {
	ctx := context.Background()
	data, revision, err := s.source.Load(ctx)
	if err != nil {
		return Agent{}, nil, err
	}
	c, err := Parse(data)
	if err != nil {
		return Agent{}, nil, err
	}
	op, _ := at(args, 0).(string)
	var agent Agent
	switch op {
	case "add":
		incoming, parseErr := agentFromArg(at(args, 1))
		if parseErr != nil {
			err = parseErr
			break
		}
		c, agent, err = c.Add(incoming)
	case "edit":
		selector, _ := at(args, 1).(string)
		incoming, parseErr := agentFromArg(at(args, 2))
		if parseErr != nil {
			err = parseErr
			break
		}
		if expected, ok := at(args, 3).(string); ok && revision != expected {
			return Agent{}, nil, ErrConflict
		}
		c, agent, err = c.Edit(selector, func(a *Agent) { *a = incoming })
	case "remove":
		selector, _ := at(args, 1).(string)
		c, agent, err = c.Remove(selector)
	default:
		err = fmt.Errorf("config: unknown update %q", op)
	}
	if err != nil {
		return Agent{}, nil, err
	}
	encoded, err := c.Encode()
	if err != nil {
		return Agent{}, nil, err
	}
	if _, err := s.source.Save(ctx, encoded, revision); err != nil {
		return Agent{}, nil, err
	}
	return agent, c.Agents, nil
}

func agentFromArg(v any) (Agent, error) {
	switch x := v.(type) {
	case string:
		return agentFromJSON(x)
	case map[any]any:
		return AgentFromLua(x)
	default:
		return Agent{}, errors.New("config: agent values must be an object")
	}
}

func agentFromJSON(raw string) (Agent, error) {
	dec := stdjson.NewDecoder(bytes.NewReader([]byte(raw)))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return Agent{}, fmt.Errorf("config: invalid agent values: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Agent{}, errors.New("config: invalid agent values: unexpected trailing data")
	}
	m, ok := normalizeJSONNumbers(parsed).(map[string]any)
	if !ok {
		return Agent{}, errors.New("config: agent values must be an object")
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

func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case stdjson.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case []any:
		for i, item := range x {
			x[i] = normalizeJSONNumbers(item)
		}
		return x
	case map[string]any:
		for k, item := range x {
			x[k] = normalizeJSONNumbers(item)
		}
		return x
	}
	return v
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

// running is the agents .supervisor runs, each with its workspace.
func (s *service) running(agents []Agent) []any {
	out := AgentsToLua(agents)
	for i, a := range agents {
		out[i].(map[string]any)["workspace"] = filepath.Join(s.workspaces, a.ID)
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
		out[i] = luaValue(map[string]any(p))
	}
	return out
}

// luaValue converts decoded TOML values into ones lua-seri packs.
func luaValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, item := range x {
			out[k] = luaValue(item)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = luaValue(item)
		}
		return out
	case []map[string]any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = luaValue(item)
		}
		return out
	}
	return v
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
		m, ok := plain(item).(map[string]any)
		if !ok {
			return nil, fmt.Errorf("config: %s entry must be an object", scope)
		}
		out = append(out, Provider(m))
	}
}

// plain turns an unpacked Lua table into TOML-shaped values: 1..n keyed tables become
// lists, any other table a string-keyed map.
func plain(v any) any {
	t, ok := v.(map[any]any)
	if !ok {
		return v
	}
	if len(t) > 0 {
		items := make([]any, len(t))
		for i := range items {
			item, ok := t[int64(i+1)]
			if !ok {
				items = nil
				break
			}
			items[i] = plain(item)
		}
		if items != nil {
			return items
		}
	}
	obj := make(map[string]any, len(t))
	for k, item := range t {
		obj[fmt.Sprint(k)] = plain(item)
	}
	return obj
}
