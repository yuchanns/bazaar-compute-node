package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/charmbracelet/x/term"
	"github.com/spf13/cobra"
	"golang.org/x/mod/semver"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/plugins"
	"github.com/yuchanns/bazaar-compute-node/internal/config"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

func (n node) plugins() plugins.Store { return plugins.Store{Dir: filepath.Join(n.home, "plugins")} }

// applyPlugins tells a running node to run what is installed now; a node that is not
// running reads it when it starts.
func (n node) applyPlugins(ctx context.Context) error {
	_, err := n.remote(ctx, "plugins", "apply")
	if errors.Is(err, ipc.ErrUnavailable) {
		return nil
	}
	return err
}

func pluginCommand(n *node) *cobra.Command {
	cmd := &cobra.Command{Use: "plugin", Short: "Manage plugins"}
	out := func(c *cobra.Command) ui { return newUI(c.OutOrStdout()) }
	errOut := func(c *cobra.Command) ui { return newUI(c.ErrOrStderr()) }
	github := plugins.GitHub{}

	cmd.AddCommand(&cobra.Command{
		Use:   "search [QUERY]",
		Short: "Find plugins on GitHub",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			repos, err := github.Search(c.Context(), strings.Join(args, " "))
			if err != nil {
				return err
			}
			if len(repos) == 0 {
				out(c).println("No plugins found")
				return nil
			}
			var rows [][]string
			for _, r := range repos {
				rows = append(rows, []string{r.FullName, fmt.Sprint(r.Stars), r.Description})
			}
			out(c).table([]string{"Repository", "Stars", "Description"}, rows)
			return nil
		},
	})

	var version string
	var approve, pre bool
	var options []string
	// confirm asks whether to approve what pkg asks for, unless --approve already did
	confirm := func(c *cobra.Command, lines []string) (bool, error) {
		if approve || len(lines) == 0 {
			return true, nil
		}
		in, ok := c.InOrStdin().(*os.File)
		if !ok || !term.IsTerminal(in.Fd()) {
			return false, nil
		}
		fmt.Fprint(c.ErrOrStderr(), "Approve? [y/N] ")
		answer, err := bufio.NewReader(in).ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		answer = strings.ToLower(strings.TrimSpace(answer))
		return slices.Contains([]string{"y", "yes"}, answer), nil
	}
	// install shows what pkg asks for beyond what is approved and installs it
	install := func(c *cobra.Command, pkg *plugins.Package, source string, rawOptions []string) error {
		store := n.plugins()
		m := pkg.Manifest
		var parsedOpts map[string]any
		if len(rawOptions) > 0 {
			if m.Kind != bcn.KindStarlink {
				store.Discard(pkg)
				if m.Kind == bcn.KindChannel || m.Kind == bcn.KindHarness {
					return fmt.Errorf("--option is only supported for starlink plugins; configure %s with `bcn agent` (--set %s.KEY=VALUE)", m.Name, m.Kind)
				}
				return fmt.Errorf("--option is only supported for starlink plugins (%s is a %s plugin)", m.Name, m.Kind)
			}
			var err error
			parsedOpts, err = parsePluginOptions(m, rawOptions)
			if err != nil {
				store.Discard(pkg)
				return err
			}
			cfg, _, err := n.load(c.Context())
			if err != nil {
				store.Discard(pkg)
				return err
			}
			if _, err := applyStarlinkOptions(cfg, m, parsedOpts); err != nil {
				store.Discard(pkg)
				return err
			}
		}
		asks := m.Permissions
		current, err := store.Get(m.Name)
		upgrade := err == nil
		if upgrade {
			asks = current.Approved.Added(m.Permissions)
		} else if !errors.Is(err, plugins.ErrNotInstalled) {
			store.Discard(pkg)
			return err
		}
		lines := asks.Lines()
		errOut(c).println(fmt.Sprintf("%s %s (%s) from %s", m.Name, m.Version, m.Kind, source))
		if len(lines) > 0 {
			label := "It asks to:"
			if upgrade {
				label = "It asks for more than was approved:"
			}
			errOut(c).println(label)
			for _, l := range lines {
				errOut(c).println("  " + l)
			}
		}
		ok, err := confirm(c, lines)
		if err != nil {
			store.Discard(pkg)
			return err
		}
		if !ok && !upgrade {
			store.Discard(pkg)
			return errors.New("not installed: its permissions are not approved; run again with --approve to approve them")
		}
		r, err := store.Install(pkg, source, ok)
		if err != nil {
			return err
		}
		if r.Pending != nil {
			errOut(c).println(fmt.Sprintf("%s %s waits for approval; %s %s keeps running. Run `bcn plugin approve %s`.", m.Name, m.Version, r.Name, r.Version, r.Name))
			if len(parsedOpts) > 0 {
				errOut(c).println("Options were not applied while the upgrade waits for approval.")
			}
			return nil
		}
		if len(parsedOpts) > 0 {
			if err := n.saveStarlinkOptions(c.Context(), m, parsedOpts); err != nil {
				return err
			}
		}
		errOut(c).println(fmt.Sprintf("Installed %s %s", r.Name, r.Version))
		return n.applyPlugins(c.Context())
	}
	fetch := func(c *cobra.Command, target string) (*plugins.Package, string, error) {
		if strings.HasSuffix(target, ".zip") {
			if f, err := os.Open(target); err == nil {
				defer f.Close()
				// every local package is one source: the operator's own
				pkg, err := n.plugins().Stage(f)
				return pkg, "local", err
			}
		}
		repo, ok := plugins.ParseRepository(target)
		if !ok {
			return nil, "", fmt.Errorf("%q is neither owner/repo nor a plugin.zip", target)
		}
		release, err := github.Resolve(c.Context(), repo, version, pre)
		if err != nil {
			return nil, "", err
		}
		pkg, err := github.Download(c.Context(), release, n.plugins())
		return pkg, "github.com/" + repo, err
	}

	installCmd := &cobra.Command{
		Use:   "install OWNER/REPO|PLUGIN.ZIP",
		Short: "Install a plugin from a GitHub repository or a plugin.zip",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			if len(options) > 0 {
				if err := validateOptionSyntax(options); err != nil {
					return err
				}
			}
			pkg, source, err := fetch(c, args[0])
			if err != nil {
				return err
			}
			return install(c, pkg, source, options)
		},
	}
	installCmd.Flags().StringVar(&version, "version", "", "Install this release instead of the latest")
	installCmd.Flags().BoolVar(&approve, "approve", false, "Approve the permissions it asks for")
	installCmd.Flags().BoolVar(&pre, "pre", false, "Consider prereleases")
	installCmd.Flags().StringArrayVar(&options, "option", nil, "Set a plugin option (KEY=VALUE)")
	cmd.AddCommand(installCmd)

	updateCmd := &cobra.Command{
		Use:   "update [NAME...]",
		Short: "Upgrade plugins installed from GitHub to their latest release",
		RunE: func(c *cobra.Command, args []string) error {
			installed, err := n.plugins().List()
			if err != nil {
				return err
			}
			wanted := map[string]bool{}
			for _, name := range args {
				wanted[name] = true
			}
			updated := false
			for _, p := range installed {
				repo, ok := strings.CutPrefix(p.Source, "github.com/")
				if (len(wanted) > 0 && !wanted[p.Name]) || !ok {
					continue
				}
				delete(wanted, p.Name)
				release, err := github.Resolve(c.Context(), repo, "", pre || semver.Prerelease("v"+p.Version) != "")
				if err != nil {
					return err
				}
				if semver.Compare("v"+release.Version(), "v"+p.Version) <= 0 {
					continue
				}
				pkg, err := github.Download(c.Context(), release, n.plugins())
				if err != nil {
					return err
				}
				if err := install(c, pkg, p.Source, nil); err != nil {
					return err
				}
				updated = true
			}
			for name := range wanted {
				return fmt.Errorf("%s: %w", name, plugins.ErrNotInstalled)
			}
			if !updated {
				errOut(c).println("Plugins are up to date")
			}
			return nil
		},
	}
	updateCmd.Flags().BoolVar(&approve, "approve", false, "Approve the permissions they ask for")
	updateCmd.Flags().BoolVar(&pre, "pre", false, "Consider prereleases")
	cmd.AddCommand(updateCmd)

	cmd.AddCommand(&cobra.Command{
		Use:   "approve NAME",
		Short: "Approve the upgrade a plugin waits with",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			r, err := n.plugins().Approve(args[0])
			if err != nil {
				return err
			}
			errOut(c).println(fmt.Sprintf("Approved %s %s", r.Name, r.Version))
			return n.applyPlugins(c.Context())
		},
	})

	cmd.AddCommand(&cobra.Command{
		Use:   "remove NAME",
		Short: "Uninstall a plugin",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			if err := n.plugins().Remove(args[0]); err != nil {
				return err
			}
			errOut(c).println("Removed " + args[0])
			return n.applyPlugins(c.Context())
		},
	})

	cmd.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List installed plugins",
		RunE: func(c *cobra.Command, _ []string) error {
			installed, err := n.plugins().List()
			if err != nil {
				return err
			}
			if len(installed) == 0 {
				out(c).println("No plugins")
				return nil
			}
			var rows [][]string
			for _, p := range installed {
				state := "approved"
				if p.Pending != nil {
					state = p.Pending.Version + " waits for approval"
				}
				rows = append(rows, []string{p.Name, p.Version, string(p.Kind), p.Source, state})
			}
			out(c).table([]string{"Name", "Version", "Kind", "Source", "State"}, rows)
			return nil
		},
	})

	cmd.AddCommand(&cobra.Command{
		Use:   "show NAME",
		Short: "Show a plugin's permissions and options",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			p, err := n.plugins().Get(args[0])
			if err != nil {
				return err
			}
			cfg, _, err := n.load(c.Context())
			if err != nil {
				return err
			}
			m, err := p.Package.Localized(cfg.Lang)
			if err != nil {
				return err
			}
			u := out(c)
			u.println(fmt.Sprintf("%s %s (%s) from %s", m.Name, m.Version, m.Kind, p.Source))
			if m.Description != "" {
				u.println(m.Description)
			}
			if lines := p.Approved.Lines(); len(lines) > 0 {
				u.println("Approved to:")
				for _, l := range lines {
					u.println("  " + l)
				}
			}
			if p.Pending != nil {
				u.println(fmt.Sprintf("%s waits for approval, asking for more:", p.Pending.Version))
				for _, l := range p.Approved.Added(p.Pending.Permissions).Lines() {
					u.println("  " + l)
				}
			}
			if len(m.Options) > 0 {
				var rows [][]string
				for name, o := range m.Options {
					def := ""
					if o.Required {
						def = "required"
					} else if o.Default != nil {
						def = fmt.Sprint(o.Default)
					}
					rows = append(rows, []string{name, o.Type, def, o.Description})
				}
				slices.SortFunc(rows, func(a, b []string) int { return strings.Compare(a[0], b[0]) })
				u.table([]string{"Option", "Type", "Default", "Description"}, rows)
			}
			return nil
		},
	})
	return cmd
}

var pluginOptionPath = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*(?:\.(?:[A-Za-z_][A-Za-z0-9_-]*|[0-9]+))*$`)

// optionPositions marks a slice built from explicit numeric positions (e.g. a.1=v)
// so merging updates only the specified indices while keeping untouched items.
type optionPositions []any

func isDecimalIndex(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func validateOptionSyntax(rawOptions []string) error {
	for _, raw := range rawOptions {
		key, _, ok := strings.Cut(raw, "=")
		if !ok || !pluginOptionPath.MatchString(key) {
			return errors.New("--option: use KEY=VALUE")
		}
		if names := strings.Split(key, "."); names[0] == "kind" {
			return errors.New("--option: kind is set by the installed plugin")
		}
	}
	return nil
}

func parsePluginOptions(m plugins.Manifest, rawOptions []string) (map[string]any, error) {
	envAllowed := make(map[string]bool, len(m.Permissions.Env))
	for _, field := range m.Permissions.Env {
		envAllowed[field] = true
	}
	result := map[string]any{}
	seen := map[string]bool{}
	for _, raw := range rawOptions {
		key, text, ok := strings.Cut(raw, "=")
		if !ok || !pluginOptionPath.MatchString(key) {
			return nil, errors.New("--option: use KEY=VALUE")
		}
		names := strings.Split(key, ".")
		top := names[0]
		if top == "kind" {
			return nil, errors.New("--option: kind is set by the installed plugin")
		}
		if len(names) == 1 {
			if field, isEnv := strings.CutSuffix(top, "_env"); isEnv && field != "" {
				if envAllowed[field] {
					if seen[top] {
						return nil, fmt.Errorf("duplicate --option: %s", top)
					}
					if text == "" {
						return nil, fmt.Errorf("--option: %s must name an environment variable", top)
					}
					result[top] = text
					seen[top] = true
					continue
				}
				if _, declared := m.Options[field]; declared {
					return nil, fmt.Errorf("--option: %s does not allow %s", m.Name, top)
				}
			}
			opt, declared := m.Options[top]
			if !declared {
				if len(m.Options) > 0 {
					return nil, fmt.Errorf("--option: %s has no option %q", m.Name, top)
				}
				val, err := decodeOptionValue(top, text)
				if err != nil {
					return nil, err
				}
				if err := insertPluginOption(result, names, val); err != nil {
					return nil, err
				}
				seen[top] = true
				continue
			}
			if opt.Type == "array" {
				existing, exists := result[top]
				if !exists && strings.HasPrefix(text, "[") {
					var doc map[string]any
					if _, err := toml.Decode("value = "+text, &doc); err == nil {
						if arr, ok := doc["value"].([]any); ok {
							if hasInvalidOptionValue(arr) {
								return nil, fmt.Errorf("--option: %s contains an invalid value", top)
							}
							result[top] = arr
							seen[top] = true
							continue
						}
					}
				}
				elem, err := decodeOptionValue(top, text)
				if err != nil {
					return nil, err
				}
				if !exists {
					result[top] = []any{elem}
				} else if arr, ok := existing.([]any); ok {
					result[top] = append(arr, elem)
				} else {
					return nil, fmt.Errorf("--option: %s cannot mix array and indexed fields", top)
				}
				seen[top] = true
				continue
			}
			if opt.Type != "" && seen[top] {
				return nil, fmt.Errorf("duplicate --option: %s", top)
			}
			val, err := parseTypedOption(top, text, opt.Type)
			if err != nil {
				return nil, err
			}
			if len(opt.Enum) > 0 && !matchesEnum(val, opt.Enum) {
				return nil, fmt.Errorf("--option: %s must be one of %v", top, opt.Enum)
			}
			if opt.Type == "" {
				if err := insertPluginOption(result, names, val); err != nil {
					return nil, err
				}
			} else {
				result[top] = val
			}
			seen[top] = true
			continue
		}
		if len(m.Options) > 0 {
			opt, declared := m.Options[top]
			if !declared {
				return nil, fmt.Errorf("--option: %s has no option %q", m.Name, top)
			}
			switch opt.Type {
			case "", "object", "array":
			default:
				return nil, fmt.Errorf("--option: %s cannot contain nested fields", top)
			}
			if opt.Type == "array" && !isDecimalIndex(names[1]) {
				return nil, fmt.Errorf("--option: use a numeric list position for %s", top)
			}
			if opt.Type == "object" && isDecimalIndex(names[1]) {
				return nil, fmt.Errorf("--option: %s is an object, not a list", top)
			}
		}
		val, err := decodeOptionValue(key, text)
		if err != nil {
			return nil, err
		}
		if err := insertPluginOption(result, names, val); err != nil {
			return nil, err
		}
		seen[key] = true
	}
	for _, field := range m.Permissions.Env {
		_, hasDirect := result[field]
		_, hasEnv := result[field+"_env"]
		if hasDirect && hasEnv {
			return nil, fmt.Errorf("--option: configure %s or %s, not both", field, field+"_env")
		}
	}
	return result, nil
}

func parseTypedOption(name, text, typ string) (any, error) {
	switch typ {
	case "string":
		return text, nil
	case "boolean":
		switch text {
		case "true":
			return true, nil
		case "false":
			return false, nil
		default:
			return nil, fmt.Errorf("--option: %s must be a boolean (true or false)", name)
		}
	case "integer":
		v, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("--option: %s must be an integer", name)
		}
		return v, nil
	case "number":
		v, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("--option: %s must be a finite number", name)
		}
		return v, nil
	case "object":
		var doc map[string]any
		if _, err := toml.Decode("value = "+text, &doc); err != nil {
			return nil, fmt.Errorf("--option: %s must be a table", name)
		}
		tbl, ok := doc["value"].(map[string]any)
		if !ok || hasInvalidOptionValue(tbl) {
			return nil, fmt.Errorf("--option: %s must be a valid table", name)
		}
		return tbl, nil
	default:
		return decodeOptionValue(name, text)
	}
}

func decodeOptionValue(name, text string) (any, error) {
	var doc map[string]any
	if _, err := toml.Decode("value = "+text, &doc); err == nil {
		v := doc["value"]
		switch x := v.(type) {
		case float64:
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return nil, fmt.Errorf("--option: %s must be a finite number", name)
			}
			return x, nil
		case bool, int64, string:
			return x, nil
		case []any, map[string]any:
			if hasInvalidOptionValue(x) {
				return nil, fmt.Errorf("--option: %s contains an invalid value", name)
			}
			return x, nil
		}
	}
	return text, nil
}

func hasInvalidOptionValue(v any) bool {
	switch x := v.(type) {
	case float64:
		return math.IsNaN(x) || math.IsInf(x, 0)
	case bool, int64, string:
		return false
	case []any:
		for _, item := range x {
			if hasInvalidOptionValue(item) {
				return true
			}
		}
		return false
	case map[string]any:
		for _, item := range x {
			if hasInvalidOptionValue(item) {
				return true
			}
		}
		return false
	default:
		return true
	}
}

func matchesEnum(v any, allowed []any) bool {
	for _, candidate := range allowed {
		if reflect.DeepEqual(v, candidate) {
			return true
		}
		vf, ok1 := asFloat64(v)
		cf, ok2 := asFloat64(candidate)
		if ok1 && ok2 && vf == cf {
			return true
		}
	}
	return false
}

func asFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

func insertPluginOption(root map[string]any, names []string, leaf any) error {
	var current any = root
	for i, seg := range names {
		var existing any
		var assign func(any)
		if list, ok := current.(*optionPositions); ok {
			if !isDecimalIndex(seg) {
				return errors.New("--option: use a numeric list position")
			}
			idx, err := strconv.Atoi(seg)
			if err != nil {
				return fmt.Errorf("--option: invalid list position %q", seg)
			}
			for len(*list) <= idx {
				*list = append(*list, nil)
			}
			existing = (*list)[idx]
			assign = func(v any) { (*list)[idx] = v }
		} else {
			m := current.(map[string]any)
			existing = m[seg]
			assign = func(v any) { m[seg] = v }
		}
		if i == len(names)-1 {
			switch ex := existing.(type) {
			case nil:
				assign(leaf)
			case []any:
				assign(append(ex, leaf))
			case map[string]any, *optionPositions:
				return errors.New("--option: a parameter cannot also contain nested fields")
			default:
				assign([]any{ex, leaf})
			}
			return nil
		}
		var next any
		switch ex := existing.(type) {
		case nil:
			if isDecimalIndex(names[i+1]) {
				p := optionPositions{}
				next = &p
			} else {
				next = map[string]any{}
			}
			assign(next)
		case map[string]any, *optionPositions:
			next = ex
		default:
			return errors.New("--option: a parameter cannot also contain nested fields")
		}
		current = next
	}
	return nil
}

func mergePluginValue(current, changes any) (any, error) {
	switch ch := changes.(type) {
	case map[string]any:
		res := map[string]any{}
		if cur, ok := current.(map[string]any); ok {
			for k, v := range cur {
				res[k] = deepCopy(v)
			}
		}
		for k, v := range ch {
			merged, err := mergePluginValue(res[k], v)
			if err != nil {
				return nil, err
			}
			res[k] = merged
		}
		return res, nil
	case *optionPositions:
		var items []any
		switch cur := current.(type) {
		case []any:
			items = deepCopy(cur).([]any)
		case []map[string]any:
			items = make([]any, len(cur))
			for i, entry := range cur {
				items[i] = deepCopy(entry)
			}
		}
		for idx, item := range *ch {
			for len(items) <= idx {
				items = append(items, nil)
			}
			if item == nil {
				continue
			}
			merged, err := mergePluginValue(items[idx], item)
			if err != nil {
				return nil, err
			}
			items[idx] = merged
		}
		for idx, item := range items {
			if item == nil {
				return nil, fmt.Errorf("--option: list position %d is unset", idx)
			}
		}
		return items, nil
	default:
		return deepCopy(changes), nil
	}
}

func applyStarlinkOptions(cfg config.Config, m plugins.Manifest, changes map[string]any) (config.Config, error) {
	var matches []int
	for i, p := range cfg.Starlink {
		if p.Kind() == m.Name {
			matches = append(matches, i)
		}
	}
	if len(matches) > 1 {
		return config.Config{}, fmt.Errorf("multiple starlink entries configured for %s; edit config.toml directly", m.Name)
	}
	var current map[string]any
	if len(matches) == 1 {
		current = deepCopy(map[string]any(cfg.Starlink[matches[0]])).(map[string]any)
	} else {
		current = map[string]any{"kind": m.Name}
	}
	envAllowed := make(map[string]bool, len(m.Permissions.Env))
	for _, field := range m.Permissions.Env {
		envAllowed[field] = true
		if _, ok := changes[field]; ok {
			delete(current, field+"_env")
		}
		if _, ok := changes[field+"_env"]; ok {
			delete(current, field)
		}
	}
	mergedRaw, err := mergePluginValue(current, changes)
	if err != nil {
		return config.Config{}, err
	}
	merged := mergedRaw.(map[string]any)
	merged["kind"] = m.Name
	if len(m.Options) > 0 {
		optNames := make([]string, 0, len(m.Options))
		for name := range m.Options {
			optNames = append(optNames, name)
		}
		slices.Sort(optNames)
		for _, name := range optNames {
			opt := m.Options[name]
			if !opt.Required {
				continue
			}
			if isOptionPresent(merged, name, opt.Type, envAllowed[name]) {
				continue
			}
			return config.Config{}, fmt.Errorf("--option: missing required option %q for %s", name, m.Name)
		}
	}
	starlink := slices.Clone(cfg.Starlink)
	if len(matches) == 1 {
		starlink[matches[0]] = config.Provider(merged)
	} else {
		starlink = append(starlink, config.Provider(merged))
	}
	next := cfg
	next.Starlink = starlink
	return next, next.Validate()
}

func isOptionPresent(entry map[string]any, name, typ string, allowEnv bool) bool {
	if v, ok := entry[name]; ok && v != nil {
		if typ == "string" {
			s, ok := v.(string)
			return ok && s != ""
		}
		return true
	}
	if allowEnv {
		if envName, ok := entry[name+"_env"].(string); ok && envName != "" {
			return true
		}
	}
	return false
}

func (n node) saveStarlinkOptions(ctx context.Context, m plugins.Manifest, changes map[string]any) error {
	data, revision, err := n.source().Load(ctx)
	if err != nil {
		return err
	}
	cfg, err := config.Parse(data)
	if err != nil {
		return err
	}
	next, err := applyStarlinkOptions(cfg, m, changes)
	if err != nil {
		return err
	}
	encoded, err := next.Encode()
	if err != nil {
		return err
	}
	_, err = n.source().Save(ctx, encoded, revision)
	return err
}
