package plugins

import (
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

// grant enforces approved permissions for one instance.
type grant struct {
	name      string
	kind      bcn.Kind
	approved  Permissions
	workspace string
	bcnHome   string
}

func (g grant) refuse(format string, args ...any) error {
	return fmt.Errorf("%s is not approved to "+format, append([]any{g.name}, args...)...)
}

func (g grant) Module(name string) error {
	ok := false
	switch name {
	case "bcn.protobuf":
		ok = true // pure value codec; no host I/O
	case "bcn.process":
		ok = len(g.approved.Exec) > 0
	case "bcn.http", "bcn.websocket":
		ok = len(g.approved.Network) > 0 || len(g.approved.PrivateHosts) > 0
	case "bcn.fs":
		// Harnesses may require bcn.fs to read or write their own agent workspace; every
		// access still passes grant.Read / grant.Write, which restrict access to
		// [g.workspace] + approved fs_read / fs_write (and starlink has an empty workspace,
		// so it can only access approved paths).
		ok = g.kind == bcn.KindHarness || len(g.approved.FSRead) > 0 || len(g.approved.FSWrite) > 0
	case "bcn.attachments":
		ok = g.approved.Attachments
	}
	if !ok {
		return g.refuse("use %s", name)
	}
	return nil
}

var cgnat = netip.MustParsePrefix("100.64.0.0/10")

func private(addr netip.Addr) bool {
	return addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() ||
		addr.IsUnspecified() || addr.IsMulticast() || cgnat.Contains(addr)
}

// Dial lets the instance reach the hosts it was approved for; a loopback or private
// address must itself be approved, by its host name, address, or "*", so a public name
// that resolves inward stays out unless private_hosts permits it.
func (g grant) Dial(e bcn.Endpoint) error {
	host := strings.ToLower(e.Host)
	if private(e.Addr.Addr()) {
		if slices.Contains(g.approved.PrivateHosts, "*") ||
			slices.Contains(g.approved.PrivateHosts, host) ||
			slices.Contains(g.approved.PrivateHosts, e.Addr.Addr().String()) {
			return nil
		}
		return g.refuse("reach %s at %s", e.Host, e.Addr.Addr())
	}
	for _, pattern := range append(slices.Clone(g.approved.Network), g.approved.PrivateHosts...) {
		pattern = strings.ToLower(pattern)
		if slices.Contains([]string{"*", host}, pattern) {
			return nil
		}
		if suffix, ok := strings.CutPrefix(pattern, "*."); ok {
			if sub, ok := strings.CutSuffix(host, "."+suffix); ok && sub != "" && !strings.Contains(sub, ".") {
				return nil
			}
		}
	}
	return g.refuse("connect to %s", e.Host)
}

func (g grant) Exec(c bcn.Command) error {
	if !slices.Contains(g.approved.Exec, c.Name) {
		return g.refuse("run %s", c.Name)
	}
	return nil
}

// Env lets the node fill an option field from the environment variable the user
// named, for the fields the plugin was approved for.
func (g grant) Env(field string) error {
	if !slices.Contains(g.approved.Env, field) {
		return g.refuse("take %s from the environment", field)
	}
	return nil
}

func expandPrefix(root, prefix, target string) (string, bool) {
	rest, ok := strings.CutPrefix(root, prefix)
	if !ok || (rest != "" && rest[0] != '/' && rest[0] != '\\') {
		return root, false
	}
	if target == "" {
		return "", true
	}
	if rest == "" {
		return target, true
	}
	return filepath.Join(target, rest[1:]), true
}

// withinApproved returns the canonical authorized root containing path.
func (g grant) withinApproved(path string, extra []string) (string, bool) {
	roots := make([]string, 0, 1+len(extra))
	roots = append(roots, g.workspace)
	home, _ := os.UserHomeDir()
	for _, root := range extra {
		if expanded, ok := expandPrefix(root, "$BCN_HOME", g.bcnHome); ok {
			root = expanded
		} else if expanded, ok := expandPrefix(root, "~", home); ok {
			root = expanded
		}
		roots = append(roots, root)
	}
	for _, root := range roots {
		if root == "" {
			continue
		}
		root = evalExistingRoot(root)
		if rel, err := filepath.Rel(root, path); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return root, true
		}
	}
	return "", false
}

// Read lets a plugin read its workspace and the paths it was approved for.
func (g grant) Read(path string) error {
	if _, ok := g.withinApproved(path, g.approved.FSRead); ok {
		return nil
	}
	return g.refuse("read %s", path)
}

// Write lets a plugin write or remove inside its workspace and the paths it was approved for,
// returning the authorized root directory that confines the operation.
func (g grant) Write(path string) (string, error) {
	if root, ok := g.withinApproved(path, g.approved.FSWrite); ok {
		return root, nil
	}
	return "", g.refuse("write %s", path)
}

func evalExistingRoot(path string) string {
	cur := filepath.Clean(path)
	var tail []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			if resolved, err := filepath.EvalSymlinks(cur); err == nil {
				for i := len(tail) - 1; i >= 0; i-- {
					resolved = filepath.Join(resolved, tail[i])
				}
				return resolved
			}
			return filepath.Clean(path)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return filepath.Clean(path)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(path)
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func (g grant) Call(service, method string) error {
	if slices.Contains(g.approved.HostAPI, service+"."+method) || slices.Contains(g.approved.HostAPI, service+".*") {
		return nil
	}
	return g.refuse("call %s.%s", service, method)
}
