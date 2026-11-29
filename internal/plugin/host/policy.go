package host

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"
)

// AccessAction identifies the category of plugin action evaluated by an AccessChecker.
type AccessAction string

const (
	AccessStartup     AccessAction = "startup"
	AccessModule      AccessAction = "module"
	AccessNetworkHost AccessAction = "network"
	AccessPrivateIP   AccessAction = "private_ip"
	AccessExec        AccessAction = "exec"
	AccessFSRead      AccessAction = "fs_read"
	AccessHostAPI     AccessAction = "host_api"
	AccessEnv         AccessAction = "env"
)

// AccessRequest describes one plugin startup, module import, or runtime resource access.
type AccessRequest struct {
	PluginID   string
	PluginKind string
	InstanceID string
	Action     AccessAction
	Target     string
	Host       string
	Workspace  string
}

// AccessChecker decides whether a plugin action is permitted.
// Returning nil allows the action; returning a non-nil error rejects it.
type AccessChecker func(req AccessRequest) error

// AllowAllAccessChecker is the default AccessChecker permitting all plugin actions.
func AllowAllAccessChecker(AccessRequest) error { return nil }

// Policy encodes the runtime permission boundaries and optional AccessChecker for one plugin instance.
type Policy struct {
	PluginID         string
	InstanceID       string
	Kind             string
	Checker          AccessChecker
	AllowedHosts     []string
	PrivateHosts     []string
	AllowWebhook     bool
	AllowAttachments bool
	AllowedExec      []string
	ExecOverrides    map[string]string
	WorkspaceDir     string
	AllowedFSRead    []string
	AllowedHostAPI   []string
	Collections      map[string]map[string]string
}

// HostMatcher matches hostnames against exact or *.domain patterns.
type HostMatcher struct {
	all      bool
	exact    map[string]bool
	suffixes []string
	cidrs    []netip.Prefix
}

// NewHostMatcher compiles host patterns (exact host, *.domain, *, or CIDR).
func NewHostMatcher(patterns []string) *HostMatcher {
	m := &HostMatcher{exact: make(map[string]bool, len(patterns))}
	for _, raw := range patterns {
		p := strings.ToLower(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p == "*" {
			m.all = true
			continue
		}
		if prefix, err := netip.ParsePrefix(p); err == nil {
			m.cidrs = append(m.cidrs, prefix)
			continue
		}
		if strings.HasPrefix(p, "*.") {
			m.suffixes = append(m.suffixes, p[1:]) // ".example.com"
			continue
		}
		stripped := stripBrackets(p)
		if ip, err := netip.ParseAddr(stripped); err == nil {
			m.exact[ip.Unmap().String()] = true
			continue
		}
		m.exact[stripped] = true
	}
	return m
}

// MatchHost reports whether hostname matches the compiled host rules.
func (m *HostMatcher) MatchHost(hostname string) bool {
	if m == nil {
		return false
	}
	if m.all {
		return true
	}
	h := strings.ToLower(strings.TrimSpace(stripBrackets(hostname)))
	if h == "" {
		return false
	}
	if m.exact[h] {
		return true
	}
	for _, s := range m.suffixes {
		if strings.HasSuffix(h, s) && len(h) > len(s) {
			return true
		}
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		return m.MatchIP(ip)
	}
	return false
}

// MatchIP reports whether ip matches an exact IP entry or CIDR in the matcher.
func (m *HostMatcher) MatchIP(ip netip.Addr) bool {
	if m == nil {
		return false
	}
	ip = ip.Unmap()
	if m.all {
		return true
	}
	if m.exact[ip.String()] {
		return true
	}
	for _, prefix := range m.cidrs {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// NetworkGuard enforces host allowlists and SSRF private/loopback/metadata IP blocking.
type NetworkGuard struct {
	pluginID     string
	pluginKind   string
	instanceID   string
	workspaceDir string
	checker      AccessChecker
	allowed      *HostMatcher
	private      *HostMatcher
	enabled      bool
	dialer       *net.Dialer

	tr atomic.Pointer[http.Transport]
}

// NewNetworkGuard builds a NetworkGuard from Policy.
func NewNetworkGuard(p Policy) *NetworkGuard {
	return &NetworkGuard{
		pluginID:     p.PluginID,
		pluginKind:   p.Kind,
		instanceID:   p.InstanceID,
		workspaceDir: p.WorkspaceDir,
		checker:      p.Checker,
		allowed:      NewHostMatcher(p.AllowedHosts),
		private:      NewHostMatcher(p.PrivateHosts),
		enabled:      p.Checker != nil || len(p.AllowedHosts) > 0,
		dialer: &net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		},
	}
}

// Enabled reports whether the plugin has any approved network access.
func (g *NetworkGuard) Enabled() bool {
	return g != nil && g.enabled
}

// CheckHost verifies hostname against the configured AccessChecker or host allowlist.
func (g *NetworkGuard) CheckHost(hostname string) error {
	if !g.Enabled() {
		return errors.New("host: network access is not permitted")
	}
	h := strings.ToLower(stripHostPort(hostname))
	if g.checker != nil {
		return g.checker(AccessRequest{
			PluginID:   g.pluginID,
			PluginKind: g.pluginKind,
			InstanceID: g.instanceID,
			Action:     AccessNetworkHost,
			Target:     h,
			Workspace:  g.workspaceDir,
		})
	}
	if !g.allowed.MatchHost(h) {
		return fmt.Errorf("host: network access to %q is not allowed", h)
	}
	return nil
}

// AllowRequest validates an HTTP request URL scheme, host, and custom Host header.
func (g *NetworkGuard) AllowRequest(req *http.Request) error {
	if req == nil || req.URL == nil {
		return errors.New("host: invalid request")
	}
	scheme := strings.ToLower(req.URL.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("host: unsupported URL scheme %q", req.URL.Scheme)
	}
	if err := g.CheckHost(req.URL.Hostname()); err != nil {
		return err
	}
	if req.Host != "" && !strings.EqualFold(req.Host, req.URL.Host) {
		if err := g.CheckHost(req.Host); err != nil {
			return fmt.Errorf("host: Host header rejected: %w", err)
		}
	}
	return nil
}

// DialContext resolves the target hostname, blocks private/loopback/link-local/metadata IPs
// unless explicitly approved in PrivateHosts, and dials the validated IP directly.
func (g *NetworkGuard) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if !g.Enabled() {
		return nil, errors.New("host: network access is not permitted")
	}
	hostName, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("host: invalid dial address %q: %w", addr, err)
	}
	if err := g.CheckHost(hostName); err != nil {
		return nil, err
	}

	if ip, err := netip.ParseAddr(stripBrackets(hostName)); err == nil {
		if err := g.checkResolvedIP(hostName, ip); err != nil {
			return nil, err
		}
		return g.dialer.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
	}

	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", hostName)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("host: no IP addresses found for %q", hostName)
	}

	var firstErr error
	for _, ip := range ips {
		if err := g.checkResolvedIP(hostName, ip); err != nil {
			return nil, err
		}
	}
	for _, ip := range ips {
		conn, err := g.dialer.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
		if err == nil {
			return conn, nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	return nil, firstErr
}

func (g *NetworkGuard) checkResolvedIP(hostname string, ip netip.Addr) error {
	ip = ip.Unmap()
	if !isRestrictedIP(ip) {
		return nil
	}
	if g.checker != nil {
		return g.checker(AccessRequest{
			PluginID:   g.pluginID,
			PluginKind: g.pluginKind,
			InstanceID: g.instanceID,
			Action:     AccessPrivateIP,
			Target:     ip.String(),
			Host:       hostname,
			Workspace:  g.workspaceDir,
		})
	}
	if g.private != nil && (g.private.MatchHost(hostname) || g.private.MatchIP(ip)) {
		return nil
	}
	return fmt.Errorf("host: connection to private/restricted IP %s (%s) is blocked", ip.String(), hostname)
}

var restrictedIPPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),      // "This" network (RFC 1122)
	netip.MustParsePrefix("100.64.0.0/10"),  // Carrier-grade NAT (RFC 6598)
	netip.MustParsePrefix("198.18.0.0/15"),  // Benchmarking (RFC 2544)
	netip.MustParsePrefix("240.0.0.0/4"),    // Reserved / future use (RFC 1112)
	netip.MustParsePrefix("64:ff9b::/96"),   // NAT64 well-known prefix (RFC 6052)
	netip.MustParsePrefix("64:ff9b:1::/48"), // NAT64 local-use prefix (RFC 8215)
	netip.MustParsePrefix("2002::/16"),      // 6to4 (RFC 3056)
	netip.MustParsePrefix("::/96"),          // Deprecated IPv4-compatible IPv6 (RFC 4291)
}

func isRestrictedIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsValid() {
		return true
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	for _, pfx := range restrictedIPPrefixes {
		if pfx.Contains(ip) {
			return true
		}
	}
	return false
}

func (g *NetworkGuard) transport() *http.Transport {
	if tr := g.tr.Load(); tr != nil {
		return tr
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	// Disable inherited ProxyFromEnvironment so every request connects directly
	// through DialContext and cannot bypass destination-IP SSRF or host checks.
	tr.Proxy = nil
	tr.DialContext = g.DialContext
	if g.tr.CompareAndSwap(nil, tr) {
		return tr
	}
	return g.tr.Load()
}

// CloseIdleConnections closes idle keep-alive sockets held by this guard's shared HTTP transport.
func (g *NetworkGuard) CloseIdleConnections() {
	if g == nil {
		return
	}
	if tr := g.tr.Load(); tr != nil {
		tr.CloseIdleConnections()
	}
}

// NewHTTPClient builds an *http.Client guarded by g (host allowlist + SSRF-safe dialer + redirect checks),
// reusing g's instance-scoped *http.Transport so sequential requests share keep-alive connections.
func (g *NetworkGuard) NewHTTPClient(timeout time.Duration) *http.Client {
	if !g.Enabled() {
		return nil
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: g.transport(),
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("host: stopped after 10 redirects")
			}
			return g.AllowRequest(req)
		},
	}
}

func stripHostPort(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return stripBrackets(h)
	}
	return stripBrackets(hostport)
}

func stripBrackets(s string) string {
	return strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
}

// ScopeAllowed checks whether requestedScope is covered by grantedScopes (supporting trailing .* wildcards).
func ScopeAllowed(grantedScopes []string, requestedScope string) bool {
	req := strings.TrimSpace(requestedScope)
	if req == "" {
		return false
	}
	for _, g := range grantedScopes {
		g = strings.TrimSpace(g)
		if g == req || g == "*" {
			return true
		}
		if strings.HasSuffix(g, ".*") {
			prefix := strings.TrimSuffix(g, "*")
			if strings.HasPrefix(req, prefix) {
				return true
			}
		}
	}
	return false
}
