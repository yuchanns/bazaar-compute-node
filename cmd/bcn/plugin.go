package main

import (
	"bufio"
	"context"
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
	install := func(c *cobra.Command, pkg *plugins.Package, source string) error {
		store := n.plugins()
		m := pkg.Manifest
		if !pkg.Compatibility.Compatible {
			store.Discard(pkg)
			return fmt.Errorf("%s %s: %w", m.Name, m.Version, pkg.Compatibility.Err())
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
			return nil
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
			pkg, source, err := fetch(c, args[0])
			if err != nil {
				return err
			}
			return install(c, pkg, source)
		},
	}
	installCmd.Flags().StringVar(&version, "version", "", "Install this release instead of the latest")
	installCmd.Flags().BoolVar(&approve, "approve", false, "Approve the permissions it asks for")
	installCmd.Flags().BoolVar(&pre, "pre", false, "Consider prereleases")
	cmd.AddCommand(installCmd)

	updateCmd := &cobra.Command{
		Use:   "update [NAME...]",
		Short: "Upgrade plugins installed from GitHub to their latest release",
		RunE: func(c *cobra.Command, args []string) error {
			return updatePlugins(c, n, github, args, pre, install)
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
				if !p.Package.Compatibility.Compatible {
					state = "incompatible: " + p.Package.Compatibility.Reason()
					if p.Pending != nil {
						state += " (" + p.Pending.Version + " waits for approval)"
					}
				} else if p.Pending != nil {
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
			m := p.Package.Manifest
			if p.Package.Compatibility.Compatible {
				localized, err := p.Package.Localized(cfg.Lang)
				if err != nil {
					return err
				}
				m = localized
			}
			u := out(c)
			u.println(fmt.Sprintf("%s %s (%s) from %s", m.Name, m.Version, m.Kind, p.Source))
			if m.Description != "" {
				u.println(m.Description)
			}
			if m.APIVersion != nil {
				u.println(fmt.Sprintf("API version: %d", *m.APIVersion))
			}
			if m.MinBCNVersion != nil {
				u.println(fmt.Sprintf("Min BCN version: %s", *m.MinBCNVersion))
			}
			if p.Package.Compatibility.Compatible {
				u.println("Compatibility: compatible")
			} else {
				u.println("Compatibility: incompatible (" + p.Package.Compatibility.Reason() + ")")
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

func updatePlugins(
	c *cobra.Command,
	n *node,
	github plugins.GitHub,
	args []string,
	pre bool,
	install func(*cobra.Command, *plugins.Package, string) error,
) error {
	installed, err := n.plugins().List()
	if err != nil {
		return err
	}
	wanted := map[string]bool{}
	for _, name := range args {
		wanted[name] = true
	}
	updated := false
	skipped := 0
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
		if !pkg.Compatibility.Compatible {
			n.plugins().Discard(pkg)
			newUI(c.ErrOrStderr()).println(fmt.Sprintf("Skipped %s %s: %s (keeping %s)", p.Name, release.Version(), pkg.Compatibility.Reason(), p.Version))
			skipped++
			continue
		}
		if err := install(c, pkg, p.Source); err != nil {
			return err
		}
		updated = true
	}
	for name := range wanted {
		return fmt.Errorf("%s: %w", name, plugins.ErrNotInstalled)
	}
	if !updated && skipped == 0 {
		newUI(c.ErrOrStderr()).println("Plugins are up to date")
	}
	return nil
}
