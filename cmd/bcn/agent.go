package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/configfile"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/systemservice"
	"github.com/yuchanns/bazaar-compute-node/internal/config"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

type node struct{ home string }

func (n node) dirs() (homeDir, dataDir string, err error) {
	return systemservice.ResolveDirs(n.home)
}
func (n node) dataDir() (string, error) {
	return systemservice.ResolveDataDir(n.home)
}
func (n node) socket() (string, error) {
	dir, err := n.dataDir()
	if err != nil {
		return "", err
	}
	return ipc.Endpoint(dir), nil
}
func (n node) source() (configfile.File, error) {
	dir, err := n.dataDir()
	if err != nil {
		return configfile.File{}, err
	}
	return configfile.File{Path: filepath.Join(dir, "config.toml")}, nil
}
func (n node) remote(ctx context.Context, service, method string, args ...any) (any, error) {
	return n.remoteReq(ctx, ipc.Request{Service: service, Method: method, Args: args})
}

func (n node) remoteReq(ctx context.Context, req ipc.Request) (any, error) {
	sock, err := n.socket()
	if err != nil {
		return nil, err
	}
	return ipc.Call(ctx, sock, req)
}

func (n node) load(ctx context.Context) (config.Config, string, error) {
	src, err := n.source()
	if err != nil {
		return config.Config{}, "", err
	}
	data, revision, err := src.Load(ctx)
	if err != nil {
		return config.Config{}, "", err
	}
	c, err := config.Parse(data)
	return c, revision, err
}

// local applies change to the configuration through the source when no node runs,
// committing without applying live. When expectedRevision is non-nil, the current source
// revision must still match it before the change is applied.
func (n node) local(ctx context.Context, expectedRevision *string, change func(config.Config) (config.Config, config.Agent, error)) (config.Agent, error) {
	src, err := n.source()
	if err != nil {
		return config.Agent{}, err
	}
	data, revision, err := src.Load(ctx)
	if err != nil {
		return config.Agent{}, err
	}
	if expectedRevision != nil && revision != *expectedRevision {
		return config.Agent{}, config.ErrConflict
	}
	c, err := config.Parse(data)
	if err != nil {
		return config.Agent{}, err
	}
	c, agent, err := change(c)
	if err != nil {
		return config.Agent{}, err
	}
	encoded, err := c.Encode()
	if err != nil {
		return config.Agent{}, err
	}
	_, err = src.Save(ctx, encoded, revision)
	return agent, err
}

func (n node) agents(ctx context.Context) ([]config.Agent, error) {
	c, _, err := n.load(ctx)
	return c.Agents, err
}

var optionPath = regexp.MustCompile(`^(?:[0-9]+\.)?[A-Za-z_][A-Za-z0-9_-]*(?:\.[A-Za-z_][A-Za-z0-9_-]*)*$`)

// parameters starts from current, selects providers by kind while keeping existing
// options of retained kinds, then applies each --set SCOPE.KEY=VALUE.
func parameters(current map[string]any, name string, channels, harnesses, options []string) (map[string]any, error) {
	values := deepCopy(current).(map[string]any)
	if name != "" {
		values["name"] = name
	}
	for _, scope := range []struct {
		key      string
		selected []string
	}{{"channel", channels}, {"harness", harnesses}} {
		if len(scope.selected) == 0 {
			continue
		}
		existing, _ := values[scope.key].([]any)
		var providers []any
		for _, kind := range scope.selected {
			match := -1
			for i, item := range existing {
				if item.(map[string]any)["kind"] == kind {
					match = i
					break
				}
			}
			if match >= 0 {
				providers = append(providers, existing[match])
				existing = append(existing[:match:match], existing[match+1:]...)
			} else {
				providers = append(providers, map[string]any{"kind": kind})
			}
		}
		values[scope.key] = providers
	}
	seen := map[string]bool{}
	for _, raw := range options {
		path, text, ok := strings.Cut(raw, "=")
		scope, key, scoped := strings.Cut(path, ".")
		if !ok || !scoped || !slices.Contains([]string{"agent", "channel", "harness"}, scope) || !optionPath.MatchString(key) {
			return nil, fmt.Errorf("--set: use SCOPE.KEY=VALUE")
		}
		names := strings.Split(key, ".")
		last := names[len(names)-1]
		switch {
		case scope == "agent" && key == "id":
			return nil, errors.New("--set: Agent IDs are generated and remain stable")
		case scope != "agent" && last == "kind":
			return nil, fmt.Errorf("--set: use --%s to select a provider", scope)
		}
		if seen[scope+"."+key] && last != "env" {
			return nil, fmt.Errorf("duplicate --set option: %s.%s", scope, key)
		}
		seen[scope+"."+key] = true
		var value any
		if scope == "harness" && last == "env" {
			envName, from, ok := strings.Cut(text, "=")
			if !ok || envName == "" || from == "" {
				return nil, errors.New("--set: use harness.env=NAME=SOURCE_NAME")
			}
			value = map[string]any{envName: from}
		} else {
			var doc map[string]any
			if _, err := toml.Decode("value = "+text, &doc); err == nil {
				value = doc["value"]
			} else {
				value = text
			}
		}
		target := values
		if scope != "agent" {
			providers, _ := values[scope].([]any)
			position := 0
			if n, err := strconv.Atoi(names[0]); err == nil {
				position, names = n, names[1:]
			}
			if position >= len(providers) {
				return nil, fmt.Errorf("--set: %s provider position %d is not configured", scope, position)
			}
			target = providers[position].(map[string]any)
		}
		for _, k := range names[:len(names)-1] {
			next, ok := target[k].(map[string]any)
			if !ok {
				next = map[string]any{}
				target[k] = next
			}
			target = next
		}
		if env, ok := value.(map[string]any); ok && last == "env" {
			existing, _ := target["env"].(map[string]any)
			if existing == nil {
				existing = map[string]any{}
			}
			maps.Copy(existing, env)
			target["env"] = existing
		} else {
			target[last] = value
		}
	}
	return values, nil
}

func deepCopy(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, item := range x {
			out[k] = deepCopy(item)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = deepCopy(item)
		}
		return out
	}
	return v
}

func agentValues(a config.Agent) map[string]any {
	providers := func(ps []config.Provider) []any {
		out := make([]any, len(ps))
		for i, p := range ps {
			out[i] = deepCopy(map[string]any(p))
		}
		return out
	}
	return map[string]any{
		"id": a.ID, "name": a.Name, "mode": a.Mode, "sandbox": a.Sandbox, "idle_timeout": a.IdleTimeout,
		"channel": providers(a.Channel), "harness": providers(a.Harness),
	}
}

func agentFromValues(v map[string]any) (config.Agent, error) {
	return config.AgentFromMap(v)
}

func kinds(ps []config.Provider) string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.Kind()
	}
	return strings.Join(out, ", ")
}

func compactTokens(tokens int64) string {
	for _, unit := range []struct {
		size   int64
		letter string
	}{
		{1_000_000_000_000, "T"},
		{1_000_000_000, "B"},
		{1_000_000, "M"},
	} {
		if tokens >= unit.size {
			return fmt.Sprintf("%.1f%s", float64(tokens)/float64(unit.size), unit.letter)
		}
	}
	if tokens >= 1_000 {
		return fmt.Sprintf("%.0fK", float64(tokens)/1_000.0)
	}
	return strconv.FormatInt(tokens, 10)
}

func numInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case float64:
		return int64(x)
	case int:
		return int64(x)
	}
	return 0
}

func formatTodayUsage(usage map[string]any) string {
	if usage == nil {
		return "0/0/0"
	}
	parts := []string{
		compactTokens(numInt64(usage["input"])),
		compactTokens(numInt64(usage["output"])),
		compactTokens(numInt64(usage["cached"])),
	}
	if cost, ok := usage["cost"].(float64); ok {
		parts = append(parts, fmt.Sprintf("$%.2f", cost))
	} else if costInt, ok := usage["cost"].(int64); ok {
		parts = append(parts, fmt.Sprintf("$%.2f", float64(costInt)))
	}
	return strings.Join(parts, "/")
}

func formatEventClock(atMs int64, now time.Time) string {
	moment := time.UnixMilli(atMs).In(now.Location())
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	if !moment.Before(midnight) {
		return moment.Format("15:04:05")
	}
	return moment.Format("2006-01-02 15:04:05")
}

func agentCommand(n *node) *cobra.Command {
	cmd := &cobra.Command{Use: "agent", Short: "Manage agents"}
	out := func(c *cobra.Command) ui { return newUI(c.OutOrStdout()) }
	errOut := func(c *cobra.Command) ui { return newUI(c.ErrOrStderr()) }

	cmd.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List agents",
		RunE: func(c *cobra.Command, _ []string) error {
			agents, err := n.agents(c.Context())
			if err != nil {
				return err
			}
			if len(agents) == 0 {
				out(c).println("No agents")
				return nil
			}
			var activity map[string]any
			res, err := n.remote(c.Context(), "agent-activity", "agents")
			if err == nil {
				if m, ok := res.(map[string]any); ok {
					activity = m
				}
			} else if !errors.Is(err, ipc.ErrUnavailable) {
				return err
			}
			now := time.Now()
			var rows [][]string
			for _, a := range agents {
				var current map[string]any
				if activity != nil {
					current, _ = activity[a.ID].(map[string]any)
				}
				if current == nil {
					state := "stopped"
					if activity == nil {
						state = "offline"
					}
					rows = append(rows, []string{a.Name, kinds(a.Channel), kinds(a.Harness), state, "", ""})
					continue
				}
				state, _ := current["state"].(string)
				if reason, ok := current["reason"].(string); ok && reason != "" {
					state = state + "\n" + reason
				}
				usage, _ := current["usage"].(map[string]any)
				lastEvent := ""
				if ev, ok := current["event"].(string); ok && ev != "" {
					lastEvent = ev + " " + formatEventClock(numInt64(current["event_at_ms"]), now)
				}
				rows = append(rows, []string{
					a.Name,
					kinds(a.Channel),
					kinds(a.Harness),
					state,
					formatTodayUsage(usage),
					lastEvent,
				})
			}
			out(c).table([]string{"Name", "Channels", "Harnesses", "State", "Today", "Last event"}, rows)
			return nil
		},
	})

	var name string
	var channels, harnesses, options []string
	changed := func(c *cobra.Command, action string, a config.Agent) {
		errOut(c).println(fmt.Sprintf("%s agent `%s` (`%s`)", action, a.Name, a.ID))
		if action == "Removed" {
			errOut(c).println("Workspace and data preserved")
		}
	}
	// save sends req to the running node, or saves through the source when none runs.
	save := func(c *cobra.Command, req ipc.Request, expectedRevision *string, local func(config.Config) (config.Config, config.Agent, error)) (config.Agent, error) {
		result, err := n.remoteReq(c.Context(), req)
		if errors.Is(err, ipc.ErrUnavailable) {
			return n.local(c.Context(), expectedRevision, local)
		}
		if err != nil {
			return config.Agent{}, err
		}
		m, ok := result.(map[string]any)
		if !ok {
			return config.Agent{}, fmt.Errorf("unexpected agent response: %T", result)
		}
		return agentFromValues(m)
	}

	add := &cobra.Command{
		Use:   "add",
		Short: "Add an agent",
		RunE: func(c *cobra.Command, _ []string) error {
			values, err := parameters(map[string]any{}, name, channels, harnesses, options)
			if err != nil {
				return err
			}
			candidate, err := agentFromValues(values)
			if err != nil {
				return err
			}
			a, err := save(c, ipc.Request{Service: "agent-configuration", Method: "add", Args: []any{values}}, nil,
				func(cfg config.Config) (config.Config, config.Agent, error) {
					return cfg.Add(candidate)
				})
			if err != nil {
				return err
			}
			changed(c, "Added", a)
			return nil
		},
	}
	add.Flags().StringVar(&name, "name", "", "The name of the agent")
	add.Flags().StringArrayVar(&channels, "channel", nil, "The channel providers to use")
	add.Flags().StringArrayVar(&harnesses, "harness", nil, "The harness providers to use")
	add.Flags().StringArrayVar(&options, "set", nil, "Override an agent, channel, or harness setting (SCOPE.KEY=VALUE)")
	add.MarkFlagRequired("name")
	add.MarkFlagRequired("channel")
	add.MarkFlagRequired("harness")
	cmd.AddCommand(add)

	edit := &cobra.Command{
		Use:   "edit AGENT",
		Short: "Update an agent",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			cfg, revision, err := n.load(c.Context())
			if err != nil {
				return err
			}
			current, err := cfg.Select(args[0])
			if err != nil {
				return err
			}
			values, err := parameters(agentValues(current), name, channels, harnesses, options)
			if err != nil {
				return err
			}
			candidate, err := agentFromValues(values)
			if err != nil {
				return err
			}
			a, err := save(c, ipc.Request{
				Service: "agent-configuration",
				Method:  "edit",
				Args:    []any{args[0], values},
				Kwargs:  map[string]any{"expected_revision": revision},
			}, &revision, func(cfg config.Config) (config.Config, config.Agent, error) {
				return cfg.Edit(args[0], func(a *config.Agent) { *a = candidate })
			})
			if err != nil {
				return err
			}
			changed(c, "Updated", a)
			return nil
		},
	}
	edit.Flags().StringVar(&name, "name", "", "The name of the agent")
	edit.Flags().StringArrayVar(&channels, "channel", nil, "The channel providers to use")
	edit.Flags().StringArrayVar(&harnesses, "harness", nil, "The harness providers to use")
	edit.Flags().StringArrayVar(&options, "set", nil, "Override an agent, channel, or harness setting (SCOPE.KEY=VALUE)")
	cmd.AddCommand(edit)

	cmd.AddCommand(&cobra.Command{
		Use:   "remove AGENT",
		Short: "Remove an agent",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			a, err := save(c, ipc.Request{Service: "agent-configuration", Method: "remove", Args: []any{args[0]}}, nil,
				func(cfg config.Config) (config.Config, config.Agent, error) {
					return cfg.Remove(args[0])
				})
			if err != nil {
				return err
			}
			changed(c, "Removed", a)
			return nil
		},
	})

	review := &cobra.Command{Use: "review", Short: "Review conversations"}
	review.AddCommand(&cobra.Command{
		Use:   "list AGENT_ID",
		Short: "List pending conversations",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			result, err := n.remote(c.Context(), "collaboration", "pending_contacts", args[0])
			if err != nil {
				return err
			}
			targets, _ := result.([]any)
			if len(targets) == 0 {
				out(c).println("No pending conversations")
				return nil
			}
			var rows [][]string
			for _, t := range targets {
				target := t.(map[string]any)
				rows = append(rows, []string{fmt.Sprint(target["thread_id"]), fmt.Sprint(target["channel"]), fmt.Sprint(target["target"])})
			}
			out(c).table([]string{"Thread", "Channel", "Target"}, rows)
			return nil
		},
	})
	for _, decision := range []struct{ use, short, review string }{
		{"approve THREAD_ID", "Approve a conversation", "approved"},
		{"deny THREAD_ID", "Deny a conversation", "denied"},
	} {
		review.AddCommand(&cobra.Command{
			Use:   decision.use,
			Short: decision.short,
			Args:  cobra.ExactArgs(1),
			RunE: func(c *cobra.Command, args []string) error {
				result, err := n.remote(c.Context(), "collaboration", "review_contact", args[0], decision.review)
				if err != nil {
					return err
				}
				text := fmt.Sprint(result)
				errOut(c).println(fmt.Sprintf("%s conversation `%s`", strings.ToUpper(text[:1])+text[1:], args[0]))
				return nil
			},
		})
	}
	cmd.AddCommand(review)
	return cmd
}
