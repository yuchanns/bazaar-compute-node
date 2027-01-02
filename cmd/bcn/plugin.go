package main

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/charmbracelet/x/term"
	"github.com/spf13/cobra"
	"golang.org/x/mod/semver"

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

func parsePluginOptions(raw []string, m plugins.Manifest) (map[string]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	values := make(map[string]any, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, item := range raw {
		key, text, ok := strings.Cut(item, "=")
		if !ok || !optionKey.MatchString(key) {
			return nil, errors.New("--option: use KEY=VALUE")
		}
		if key == "kind" || strings.HasPrefix(key, "kind.") {
			return nil, errors.New("--option: kind is set by the plugin")
		}
		if seen[key] {
			return nil, fmt.Errorf("duplicate --option: %s", key)
		}
		seen[key] = true
		var val any = text
		if !(strings.HasSuffix(key, "_env") && !strings.Contains(key, ".")) && m.Options[key].Type != "string" {
			val = decodeTOMLValue(text)
		}
		parts := strings.Split(key, ".")
		dst := values
		for _, k := range parts[:len(parts)-1] {
			existing, exists := dst[k]
			if !exists {
				next := map[string]any{}
				dst[k] = next
				dst = next
				continue
			}
			next, ok := existing.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("--option: %s cannot also contain nested fields", k)
			}
			dst = next
		}
		last := parts[len(parts)-1]
		if _, exists := dst[last]; exists {
			return nil, fmt.Errorf("--option: %s cannot also contain nested fields", last)
		}
		dst[last] = val
	}
	return values, nil
}

// savePluginOptions sends plugin option updates to the running node, or writes config.toml
// directly when offline, mirroring agent add/edit.
func (n node) savePluginOptions(ctx context.Context, kind, name string, values map[string]any) error {
	raw, err := json.Marshal(values)
	if err != nil {
		return err
	}
	_, err = n.remote(ctx, "plugin-configuration", "set", kind, name, string(raw))
	if !errors.Is(err, ipc.ErrUnavailable) {
		return err
	}
	_, err = config.Update(ctx, n.source(), nil, func(cfg config.Config) (config.Config, error) {
		return cfg.SetPluginOptions(kind, name, values)
	})
	return err
}

func pluginCommand(n *node) *cobra.Command {
	cmd := &cobra.Command{Use: "plugin", Short: "Manage plugins"}
	out := func(c *cobra.Command) ui { return newUI(c.OutOrStdout()) }
	errOut := func(c *cobra.Command) ui { return newUI(c.ErrOrStderr()) }
	github := plugins.GitHub{}

	var searchRegistry string
	searchCmd := &cobra.Command{
		Use:   "search [QUERY]",
		Short: "Find plugins on GitHub and configured GitLab registries",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			q := strings.Join(args, " ")
			registries, err := n.loadRegistries(c.Context())
			if err != nil {
				return err
			}
			var repos []plugins.Repository
			if searchRegistry == "" || strings.EqualFold(searchRegistry, "github") {
				ghRepos, err := github.Search(c.Context(), q)
				if err != nil {
					return err
				}
				repos = append(repos, ghRepos...)
			}
			matchedReg := strings.EqualFold(searchRegistry, "github")
			for _, rc := range registries {
				if searchRegistry != "" && rc.Name != searchRegistry {
					continue
				}
				matchedReg = true
				if rc.Type == "gitlab" {
					glRepos, err := rc.GitLabClient().Search(c.Context(), q)
					if err != nil {
						return err
					}
					repos = append(repos, glRepos...)
				} else if rc.Type == "github" {
					customGH := rc.GitHubClient(plugins.GitHub{})
					ghRepos, err := customGH.Search(c.Context(), q)
					if err != nil {
						return err
					}
					for i := range ghRepos {
						ghRepos[i].Registry = rc.Name
						ghRepos[i].Source = rc.GitHubSource(ghRepos[i].FullName)
					}
					repos = append(repos, ghRepos...)
				}
			}
			if searchRegistry != "" && !matchedReg {
				return fmt.Errorf("unknown plugin registry %q", searchRegistry)
			}
			if len(repos) == 0 {
				out(c).println("No plugins found")
				return nil
			}
			var rows [][]string
			for _, r := range repos {
				label := r.FullName
				if r.Registry != "" && r.Registry != "github" {
					label = r.Registry + ":" + r.FullName
				}
				rows = append(rows, []string{label, fmt.Sprint(r.Stars), r.Description})
			}
			out(c).table([]string{"Repository", "Stars", "Description"}, rows)
			return nil
		},
	}
	searchCmd.Flags().StringVar(&searchRegistry, "registry", "", "Search only this configured registry (or \"github\")")
	cmd.AddCommand(searchCmd)

	var version, installRegistry string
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
	install := func(c *cobra.Command, pkg *plugins.Package, origin plugins.Origin, rawOptions []string) error {
		store := n.plugins()
		m := pkg.Manifest
		var optValues map[string]any
		if len(rawOptions) > 0 {
			var err error
			if optValues, err = parsePluginOptions(rawOptions, m); err != nil {
				store.Discard(pkg)
				return err
			}
			cfg, _, err := n.load(c.Context())
			if err != nil {
				store.Discard(pkg)
				return err
			}
			if _, err := cfg.SetPluginOptions(string(m.Kind), m.Name, optValues); err != nil {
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
		errOut(c).println(fmt.Sprintf("%s %s (%s) from %s", m.Name, m.Version, m.Kind, origin.Source))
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
		r, err := store.InstallWithOrigin(pkg, origin, ok)
		if err != nil {
			return err
		}
		if r.Pending != nil {
			errOut(c).println(fmt.Sprintf("%s %s waits for approval; %s %s keeps running. Run `bcn plugin approve %s`.", m.Name, m.Version, r.Name, r.Version, r.Name))
			return nil
		}
		errOut(c).println(fmt.Sprintf("Installed %s %s", r.Name, r.Version))
		if err := n.applyPlugins(c.Context()); err != nil {
			return err
		}
		if len(optValues) > 0 {
			return n.savePluginOptions(c.Context(), string(m.Kind), m.Name, optValues)
		}
		return nil
	}
	fetch := func(c *cobra.Command, target string) (*plugins.Package, plugins.Origin, error) {
		if installRegistry == "" && strings.HasSuffix(target, ".zip") {
			if f, err := os.Open(target); err == nil {
				defer f.Close()
				// every local package is one source: the operator's own
				pkg, err := n.plugins().Stage(f)
				return pkg, plugins.Origin{Source: "local", Archive: true}, err
			}
		}
		registries, err := n.loadRegistries(c.Context())
		if err != nil {
			return nil, plugins.Origin{}, err
		}
		resolved, err := plugins.ResolveTarget(target, installRegistry, registries)
		if err != nil {
			return nil, plugins.Origin{}, err
		}
		pkg, source, reg, err := plugins.FetchTarget(c.Context(), resolved, version, pre, n.plugins(), github)
		if err != nil {
			return nil, plugins.Origin{}, err
		}
		prefix, err := resolved.Prefix()
		if err != nil {
			n.plugins().Discard(pkg)
			return nil, plugins.Origin{}, err
		}
		return pkg, plugins.Origin{Source: source, Registry: reg, RegistryPrefix: prefix}, nil
	}

	installCmd := &cobra.Command{
		Use:   "install OWNER/REPO|PLUGIN.ZIP",
		Short: "Install a plugin from GitHub, a configured GitLab registry, or a plugin.zip",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			pkg, origin, err := fetch(c, args[0])
			if err != nil {
				return err
			}
			return install(c, pkg, origin, options)
		},
	}
	installCmd.Flags().StringVar(&version, "version", "", "Install this release instead of the latest")
	installCmd.Flags().StringVar(&installRegistry, "registry", "", "Resolve target against this configured registry")
	installCmd.Flags().BoolVar(&approve, "approve", false, "Approve the permissions it asks for")
	installCmd.Flags().BoolVar(&pre, "pre", false, "Consider prereleases")
	installCmd.Flags().StringArrayVar(&options, "option", nil, "Set a plugin option (KEY=VALUE)")
	cmd.AddCommand(installCmd)

	updateCmd := &cobra.Command{
		Use:   "update [NAME...]",
		Short: "Upgrade installed plugins from GitHub or configured GitLab registries to their latest release",
		RunE: func(c *cobra.Command, args []string) error {
			installed, err := n.plugins().List()
			if err != nil {
				return err
			}
			registries, err := n.loadRegistries(c.Context())
			if err != nil {
				return err
			}
			wanted := map[string]bool{}
			for _, name := range args {
				wanted[name] = true
			}
			updated := false
			for _, p := range installed {
				if len(args) > 0 && !wanted[p.Name] {
					continue
				}
				if p.IsArchive() {
					if len(args) > 0 {
						delete(wanted, p.Name)
						return fmt.Errorf("%s was installed from an archive and cannot be updated", p.Name)
					}
					continue
				}
				target, err := plugins.CheckReceipt(p.Receipt, registries)
				if err != nil {
					return fmt.Errorf("%s: %w", p.Name, err)
				}
				delete(wanted, p.Name)
				wantPre := pre || semver.Prerelease("v"+p.Version) != ""
				var pkg *plugins.Package
				var fetchedOrigin plugins.Origin
				targetPrefix, err := target.Prefix()
				if err != nil {
					return fmt.Errorf("%s: %w", p.Name, err)
				}
				if target.Registry != nil && target.Registry.Type == "gitlab" {
					gl := target.Registry.GitLabClient()
					rel, err := gl.Resolve(c.Context(), target.Repo, "", wantPre)
					if err != nil {
						return err
					}
					if rel.Source != p.Source {
						return fmt.Errorf("%s was installed from %s, not %s", p.Name, p.Source, rel.Source)
					}
					if semver.Compare("v"+rel.Version(), "v"+p.Version) <= 0 {
						continue
					}
					pkg, err = gl.Download(c.Context(), rel, n.plugins())
					if err != nil {
						return err
					}
					fetchedOrigin = plugins.Origin{
						Source:         rel.Source,
						Registry:       target.Registry.Name,
						RegistryPrefix: targetPrefix,
					}
				} else {
					gh := github
					fetchedSource := "github.com/" + target.Repo
					fetchedRegistry := ""
					if target.Registry != nil && target.Registry.Type == "github" {
						gh = target.Registry.GitHubClient(gh)
						fetchedSource = target.Registry.GitHubSource(target.Repo)
						fetchedRegistry = target.Registry.Name
					}
					if fetchedSource != p.Source {
						return fmt.Errorf("%s was installed from %s, not %s", p.Name, p.Source, fetchedSource)
					}
					release, err := gh.Resolve(c.Context(), target.Repo, "", wantPre)
					if err != nil {
						return err
					}
					if semver.Compare("v"+release.Version(), "v"+p.Version) <= 0 {
						continue
					}
					pkg, err = gh.Download(c.Context(), release, n.plugins())
					if err != nil {
						return err
					}
					fetchedOrigin = plugins.Origin{
						Source:         fetchedSource,
						Registry:       fetchedRegistry,
						RegistryPrefix: targetPrefix,
					}
				}
				if pkg.Manifest.Name != p.Name {
					n.plugins().Discard(pkg)
					return fmt.Errorf("update for %s downloaded plugin %q instead", p.Name, pkg.Manifest.Name)
				}
				if err := install(c, pkg, fetchedOrigin, nil); err != nil {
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
