package plugins

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"
)

func httpClientWithCA(caCert, label string, timeout time.Duration) (*http.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if caCert != "" {
		pemBytes, err := os.ReadFile(caCert)
		if err != nil {
			return nil, fmt.Errorf("%s: read ca_cert %q: %w", label, caCert, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("%s: no valid PEM certificates in %q", label, caCert)
		}
		tr.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
		}
	}
	return &http.Client{Transport: tr, Timeout: timeout}, nil
}

// RegistryConfig describes one configured plugin registry in config.toml's [[plugin_registries]].
type RegistryConfig struct {
	Name     string `json:"name"`
	Type     string `json:"type"` // "github" or "gitlab"
	URL      string `json:"url"`
	Token    string `json:"-"`
	TokenEnv string `json:"token_env,omitempty"`
	CACert   string `json:"ca_cert,omitempty"`
}

// EffectiveToken resolves the registry's token from Token or TokenEnv.
func (r RegistryConfig) EffectiveToken() string {
	if r.Token != "" {
		return r.Token
	}
	if r.TokenEnv != "" {
		return os.Getenv(r.TokenEnv)
	}
	return ""
}

// GitLabClient builds a GitLab client from r.
func (r RegistryConfig) GitLabClient() GitLab {
	return GitLab{
		Name:    r.Name,
		BaseURL: r.URL,
		Token:   r.EffectiveToken(),
		CACert:  r.CACert,
	}
}

// GitHubClient applies r's API URL, credentials, and CA certificate onto base.
func (r RegistryConfig) GitHubClient(base GitHub) GitHub {
	if r.URL != "" {
		base.API = r.URL
	}
	tok := r.EffectiveToken()
	if tok != "" || r.URL != "" {
		base.Token = tok
		base.UseExplicitToken = true
	}
	if r.CACert != "" {
		base.CACert = r.CACert
	}
	return base
}

// ParseRegistries parses the raw config.Config.Section("plugin_registries") slice.
func ParseRegistries(raw any) ([]RegistryConfig, error) {
	if raw == nil {
		return nil, nil
	}
	var items []map[string]any
	switch v := raw.(type) {
	case []map[string]any:
		items = v
	case []any:
		items = make([]map[string]any, 0, len(v))
		for i, elem := range v {
			m, ok := elem.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("plugin_registries[%d] must be a table", i)
			}
			items = append(items, m)
		}
	default:
		return nil, errors.New("plugin_registries must be an array of tables")
	}
	out := make([]RegistryConfig, 0, len(items))
	seen := make(map[string]bool, len(items))
	for i, m := range items {
		rc := RegistryConfig{
			Name:     strings.TrimSpace(strField(m, "name")),
			Type:     strings.ToLower(strings.TrimSpace(strField(m, "type"))),
			URL:      strings.TrimSpace(strField(m, "url")),
			Token:    strField(m, "token"),
			TokenEnv: strings.TrimSpace(strField(m, "token_env")),
			CACert:   strings.TrimSpace(strField(m, "ca_cert")),
		}
		if rc.Name == "" {
			return nil, fmt.Errorf("plugin_registries[%d]: name is required", i)
		}
		if strings.ContainsAny(rc.Name, ":/ \t\r\n") {
			return nil, fmt.Errorf("plugin_registries[%d]: invalid registry name %q", i, rc.Name)
		}
		if seen[rc.Name] {
			return nil, fmt.Errorf("plugin_registries: duplicate registry name %q", rc.Name)
		}
		seen[rc.Name] = true
		if rc.Type == "" {
			rc.Type = "gitlab"
		}
		switch rc.Type {
		case "github", "gitlab":
		default:
			return nil, fmt.Errorf("plugin_registries[%q]: unsupported type %q (expected github or gitlab)", rc.Name, rc.Type)
		}
		if rc.Type == "gitlab" && rc.URL == "" {
			return nil, fmt.Errorf("plugin_registries[%q]: url is required for gitlab", rc.Name)
		}
		if rc.URL != "" {
			if _, err := normalizeRegistryURL(rc.URL, ""); err != nil {
				return nil, fmt.Errorf("plugin_registries[%q]: %w", rc.Name, err)
			}
		}
		out = append(out, rc)
	}
	return out, nil
}

func strField(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

// Target identifies a resolved plugin repository target on GitHub or a configured GitLab registry.
type Target struct {
	Registry *RegistryConfig // nil means default public GitHub
	Repo     string
}

// ResolveTarget parses raw (URL, "registry:path", or "owner/repo") using optional
// registryName and configured registries.
//
// Shorthand "registry:path" (as printed by `bcn plugin search`) always treats the
// portion after ":" as a relative project path on that registry. Explicit
// registryName (e.g. CLI `--registry` or remote `{repo, registry}`) accepts a full
// URL, a stored canonical Source ("<host>[/<subpath>]/<repo>"), or a relative path,
// stripping the registry's host[/subpath] prefix when present; use "registry:path"
// or a full URL if a top-level GitLab group shares the exact registry hostname.
func ResolveTarget(raw, registryName string, registries []RegistryConfig) (Target, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return Target{}, errors.New("empty plugin target")
	}

	// Explicit registry flag (e.g. --registry mingyuan group/sub/plugin).
	if registryName != "" {
		rc, ok := findRegistry(registries, registryName)
		if !ok {
			if strings.EqualFold(registryName, "github") {
				repo, ok := ParseRepository(s)
				if !ok {
					return Target{}, fmt.Errorf("%q is not a valid GitHub owner/repo", raw)
				}
				return Target{Repo: repo}, nil
			}
			return Target{}, fmt.Errorf("unknown plugin registry %q", registryName)
		}
		if rc.Type == "github" {
			repoPath := stripGitHubRegistryPrefix(s, rc)
			repo, ok := ParseRepository(repoPath)
			if !ok {
				return Target{}, fmt.Errorf("%q is not a valid GitHub owner/repo", raw)
			}
			return Target{Registry: &rc, Repo: repo}, nil
		}
		repoPath := stripGitLabPrefix(s, rc)
		if repoPath == "" || !strings.Contains(repoPath, "/") {
			return Target{}, fmt.Errorf("%q is not a valid GitLab project path", raw)
		}
		return Target{Registry: &rc, Repo: repoPath}, nil
	}

	// Check "registry:path" shorthand (ignoring http:// and https://).
	// Everything after the colon is always a relative project path on that registry.
	if !strings.Contains(s, "://") {
		if regName, rest, ok := strings.Cut(s, ":"); ok && regName != "" && rest != "" && !strings.Contains(regName, "/") {
			if rc, found := findRegistry(registries, regName); found {
				return resolveRegistryRepo(raw, rest, rc)
			}
		}
	}

	// Match configured registries by longest URL or host[/subpath] prefix.
	if target, ok := matchLongestRegistry(s, registries); ok {
		return target, nil
	}

	// Fallback to GitHub owner/repo or github.com URL.
	if repo, ok := ParseRepository(s); ok {
		return Target{Repo: repo}, nil
	}
	return Target{}, fmt.Errorf("%q is neither a GitHub owner/repo, a configured GitLab repository, nor a plugin.zip", raw)
}

func checkStoredReceipt(source, registry string, registries []RegistryConfig) (Target, error) {
	if registry != "" {
		rc, found := findRegistry(registries, registry)
		if !found {
			return Target{}, fmt.Errorf("installed from %s (registry %q), which is not configured", source, registry)
		}
		t, err := ResolveTarget(source, rc.Name, registries)
		if err != nil {
			return Target{}, fmt.Errorf("installed from %s (registry %q), which no longer matches configured registry %q: %w", source, registry, rc.Name, err)
		}
		canonical, err := canonicalTargetSource(t)
		if err != nil {
			return Target{}, err
		}
		if canonical != source {
			return Target{}, fmt.Errorf("installed from %s (registry %q), but registry %q now resolves to %s", source, registry, rc.Name, canonical)
		}
		return t, nil
	}
	if target, ok := matchLongestRegistry(source, registries); ok {
		canonical, err := canonicalTargetSource(target)
		if err == nil && canonical == source {
			return target, nil
		}
	}
	if !strings.Contains(source, "://") {
		if regName, rest, ok := strings.Cut(source, ":"); ok && regName != "" && rest != "" && !strings.Contains(regName, "/") {
			if rc, found := findRegistry(registries, regName); found {
				if t, err := resolveRegistryRepo(source, rest, rc); err == nil {
					return t, nil
				}
			}
		}
	}
	if repo, ok := strings.CutPrefix(source, "github.com/"); ok && repo != "" {
		return Target{Repo: repo}, nil
	}
	return Target{}, fmt.Errorf("cannot resolve update source %q", source)
}

// CheckReceipt resolves an installed Receipt back into a Target for updates,
// enforcing both canonical source matching and (when recorded) exact registry
// identity matching so retargeting a registry name to another path, scheme, or
// service type is rejected even if display source strings collide.
func CheckReceipt(r Receipt, registries []RegistryConfig) (Target, error) {
	t, err := checkStoredReceipt(r.Source, r.Registry, registries)
	if err != nil {
		return Target{}, err
	}
	if r.RegistryPrefix != "" {
		gotPrefix, err := t.Prefix()
		if err != nil {
			return Target{}, err
		}
		if gotPrefix != r.RegistryPrefix {
			return Target{}, fmt.Errorf("installed from %s (registry %q prefix %s), but registry %q now points to %s", r.Source, r.Registry, r.RegistryPrefix, r.Registry, gotPrefix)
		}
	}
	return t, nil
}

// Prefix returns a stable, credential-free canonical identifier for t's
// registry type, scheme, host, and normalized deployment/API path
// (e.g. "github:https://api.github.com", "github:https://ghe.example.test/api/v3",
// or "gitlab:https://git.example.test/dev/api/v4").
func (t Target) Prefix() (string, error) {
	if t.Registry != nil && t.Registry.Type == "gitlab" {
		base, err := normalizeRegistryURL(t.Registry.URL, "")
		if err != nil {
			return "", err
		}
		base = strings.TrimSuffix(base, "/api/v4")
		return "gitlab:" + base + "/api/v4", nil
	}
	if t.Registry != nil && t.Registry.Type == "github" {
		base, err := normalizeRegistryURL(t.Registry.URL, "https://api.github.com")
		if err != nil {
			return "", err
		}
		return "github:" + base, nil
	}
	return "github:https://api.github.com", nil
}

func normalizeRegistryURL(raw, defaultURL string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		s = defaultURL
	}
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("invalid registry url %q", raw)
	}
	p := strings.TrimRight(path.Clean("/"+u.EscapedPath()), "/")
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host) + p, nil
}

func targetSourcePrefix(t Target) (string, error) {
	if t.Registry != nil && t.Registry.Type == "gitlab" {
		return t.Registry.GitLabClient().sourcePrefix()
	}
	if t.Registry != nil && t.Registry.Type == "github" {
		return t.Registry.GitHubSourcePrefix(), nil
	}
	return "github.com", nil
}

func canonicalTargetSource(t Target) (string, error) {
	prefix, err := targetSourcePrefix(t)
	if err != nil {
		return "", err
	}
	return prefix + "/" + t.Repo, nil
}

func matchLongestRegistry(raw string, registries []RegistryConfig) (Target, bool) {
	var best Target
	bestLen := -1
	for i := range registries {
		rc := registries[i]
		if rc.Type == "gitlab" {
			if repoPath, prefixLen, matched := matchGitLabTarget(raw, rc); matched && prefixLen > bestLen {
				reg := rc
				best = Target{Registry: &reg, Repo: repoPath}
				bestLen = prefixLen
			}
			continue
		}
		if rc.Type == "github" && rc.GitHubSourcePrefix() != "github.com" {
			if repoPath, prefixLen, matched := matchGitHubRegistryTarget(raw, rc); matched && prefixLen > bestLen {
				reg := rc
				best = Target{Registry: &reg, Repo: repoPath}
				bestLen = prefixLen
			}
		}
	}
	return best, bestLen >= 0
}

// GitHubSourcePrefix returns the canonical host prefix for a configured GitHub registry
// (e.g. "github.corp.local" for "https://github.corp.local/api/v3", or "github.com" by default).
func (r RegistryConfig) GitHubSourcePrefix() string {
	if r.URL != "" {
		if u, err := url.Parse(strings.TrimSpace(r.URL)); err == nil && u.Host != "" {
			host := strings.ToLower(u.Host)
			if host == "api.github.com" {
				return "github.com"
			}
			return host
		}
	}
	return "github.com"
}

// GitHubSource returns the canonical stored source ("<host>/<owner>/<repo>") for repo
// under this configured GitHub registry. Registry identity is stored alongside Source
// in Receipt.Registry.
func (r RegistryConfig) GitHubSource(repo string) string {
	return r.GitHubSourcePrefix() + "/" + repo
}

func matchGitHubRegistryTarget(raw string, rc RegistryConfig) (string, int, bool) {
	prefix := rc.GitHubSourcePrefix()
	if prefix == "" || prefix == "github.com" {
		return "", 0, false
	}
	s := strings.TrimSuffix(strings.Trim(strings.TrimSpace(raw), "/"), ".git")
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil || u.Host == "" {
			return "", 0, false
		}
		s = strings.ToLower(u.Host) + strings.TrimRight(u.Path, "/")
	}
	lowerS := strings.ToLower(s)
	lowerPrefix := prefix + "/"
	if !strings.HasPrefix(lowerS, lowerPrefix) {
		return "", 0, false
	}
	rest := strings.Trim(s[len(lowerPrefix):], "/")
	repo, ok := ParseRepository(rest)
	if !ok {
		return "", 0, false
	}
	return repo, len(prefix), true
}

func stripGitHubRegistryPrefix(raw string, rc RegistryConfig) string {
	if repo, _, ok := matchGitHubRegistryTarget(raw, rc); ok {
		return repo
	}
	return raw
}

func resolveRegistryRepo(raw, rest string, rc RegistryConfig) (Target, error) {
	if rc.Type == "github" {
		s := strings.Trim(strings.TrimSuffix(strings.TrimSpace(rest), ".git"), "/")
		owner, repo, ok := strings.Cut(s, "/")
		if !ok || owner == "" || repo == "" || strings.ContainsAny(owner+repo, "/ ") {
			return Target{}, fmt.Errorf("%q is not a valid GitHub owner/repo", raw)
		}
		return Target{Registry: &rc, Repo: owner + "/" + repo}, nil
	}
	repoPath := strings.Trim(strings.TrimSuffix(strings.TrimSpace(rest), ".git"), "/")
	if repoPath == "" || !strings.Contains(repoPath, "/") {
		return Target{}, fmt.Errorf("%q is not a valid GitLab project path", raw)
	}
	return Target{Registry: &rc, Repo: repoPath}, nil
}

func findRegistry(registries []RegistryConfig, name string) (RegistryConfig, bool) {
	for _, rc := range registries {
		if rc.Name == name {
			return rc, true
		}
	}
	return RegistryConfig{}, false
}

func matchGitLabTarget(raw string, rc RegistryConfig) (string, int, bool) {
	prefix, err := rc.GitLabClient().sourcePrefix()
	if err != nil || prefix == "" {
		return "", 0, false
	}
	s := strings.TrimSuffix(strings.Trim(strings.TrimSpace(raw), "/"), ".git")
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil || u.Host == "" {
			return "", 0, false
		}
		s = strings.ToLower(u.Host) + strings.TrimRight(u.Path, "/")
	}
	lowerS := strings.ToLower(s)
	lowerPrefix := strings.ToLower(prefix) + "/"
	if !strings.HasPrefix(lowerS, lowerPrefix) {
		return "", 0, false
	}
	rest := strings.Trim(s[len(lowerPrefix):], "/")
	if rest == "" || !strings.Contains(rest, "/") {
		return "", 0, false
	}
	return rest, len(prefix), true
}

func stripGitLabPrefix(raw string, rc RegistryConfig) string {
	if repo, _, ok := matchGitLabTarget(raw, rc); ok {
		return repo
	}
	return strings.Trim(strings.TrimSuffix(strings.TrimSpace(raw), ".git"), "/")
}

// FetchTarget resolves and downloads a Target into store, returning the staged
// package and its canonical Origin.
func FetchTarget(ctx context.Context, target Target, version string, pre bool, store Store, gh GitHub) (*Package, Origin, error) {
	prefix, err := target.Prefix()
	if err != nil {
		return nil, Origin{}, err
	}
	if target.Registry != nil && target.Registry.Type == "gitlab" {
		gl := target.Registry.GitLabClient()
		rel, err := gl.Resolve(ctx, target.Repo, version, pre)
		if err != nil {
			return nil, Origin{}, err
		}
		pkg, err := gl.Download(ctx, rel, store)
		if err != nil {
			return nil, Origin{}, err
		}
		return pkg, Origin{
			Source:         rel.Source,
			Registry:       target.Registry.Name,
			RegistryPrefix: prefix,
		}, nil
	}
	source := "github.com/" + target.Repo
	regName := ""
	if target.Registry != nil && target.Registry.Type == "github" {
		gh = target.Registry.GitHubClient(gh)
		source = target.Registry.GitHubSource(target.Repo)
		regName = target.Registry.Name
	}
	rel, err := gh.Resolve(ctx, target.Repo, version, pre)
	if err != nil {
		return nil, Origin{}, err
	}
	pkg, err := gh.Download(ctx, rel, store)
	if err != nil {
		return nil, Origin{}, err
	}
	return pkg, Origin{
		Source:         source,
		Registry:       regName,
		RegistryPrefix: prefix,
	}, nil
}
