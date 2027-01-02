package plugins

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"golang.org/x/mod/semver"
)

// GitLab finds plugin repositories and their releases on a self-hosted GitLab v4 instance.
type GitLab struct {
	Name    string
	BaseURL string
	Token   string
	CACert  string
	Client  *http.Client
}

type gitlabProject struct {
	ID                int64  `json:"id"`
	PathWithNamespace string `json:"path_with_namespace"`
	Description       string `json:"description"`
	StarCount         int    `json:"star_count"`
	LastActivityAt    string `json:"last_activity_at"`
}

type gitlabRelease struct {
	TagName         string `json:"tag_name"`
	UpcomingRelease bool   `json:"upcoming_release"`
	Assets          struct {
		Links []gitlabAssetLink `json:"links"`
	} `json:"assets"`
}

type gitlabAssetLink struct {
	Name           string `json:"name"`
	URL            string `json:"url"`
	DirectAssetURL string `json:"direct_asset_url"`
}

// GitLabRelease is one published version of a plugin repository on GitLab.
type GitLabRelease struct {
	Tag         string
	Prerelease  bool
	ProjectID   int64
	AssetURL    string
	ChecksumURL string
	Source      string
}

// Version is the release's tag without its leading v.
func (r GitLabRelease) Version() string { return strings.TrimPrefix(r.Tag, "v") }

func (g GitLab) normalizedBase() (*url.URL, error) {
	raw := strings.TrimRight(strings.TrimSpace(g.BaseURL), "/")
	if raw == "" {
		return nil, errors.New("gitlab: base url is required")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("gitlab: invalid base url %q", g.BaseURL)
	}
	u.RawQuery = ""
	u.Fragment = ""
	return u, nil
}

func (g GitLab) apiBase() (string, *url.URL, error) {
	base, err := g.normalizedBase()
	if err != nil {
		return "", nil, err
	}
	api := strings.TrimRight(base.String(), "/")
	if !strings.HasSuffix(api, "/api/v4") {
		api += "/api/v4"
	}
	return api, base, nil
}

func (g GitLab) sourcePrefix() (string, error) {
	base, err := g.normalizedBase()
	if err != nil {
		return "", err
	}
	p := strings.TrimRight(base.Path, "/")
	p = strings.TrimSuffix(p, "/api/v4")
	return strings.ToLower(base.Host) + p, nil
}

func (g GitLab) httpClient(origin *url.URL) (*http.Client, error) {
	var baseClient *http.Client
	if g.Client != nil {
		cp := *g.Client
		baseClient = &cp
	} else {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if g.CACert != "" {
			pemBytes, err := os.ReadFile(g.CACert)
			if err != nil {
				return nil, fmt.Errorf("gitlab: read ca_cert %q: %w", g.CACert, err)
			}
			pool, err := x509.SystemCertPool()
			if err != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("gitlab: no valid PEM certificates in %q", g.CACert)
			}
			tr.TLSClientConfig = &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    pool,
			}
		}
		baseClient = &http.Client{
			Transport: tr,
			Timeout:   60 * time.Second,
		}
	}
	originHost := strings.ToLower(origin.Host)
	baseClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("gitlab: stopped after 10 redirects")
		}
		prev := via[len(via)-1]
		if prev.URL.Scheme == "https" && req.URL.Scheme == "http" {
			return errors.New("gitlab: refused redirect downgrade from https to http")
		}
		if !strings.EqualFold(req.URL.Host, originHost) {
			req.Header.Del("PRIVATE-TOKEN")
			req.Header.Del("Authorization")
		}
		return nil
	}
	return baseClient, nil
}

func (g GitLab) doJSON(ctx context.Context, client *http.Client, origin *url.URL, endpoint string, dst any) (int, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if g.Token != "" && strings.EqualFold(req.URL.Host, origin.Host) {
		req.Header.Set("PRIVATE-TOKEN", g.Token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return resp.StatusCode, resp.Header, fmt.Errorf("gitlab: %s returned %s: %s", endpoint, resp.Status, strings.TrimSpace(string(body)))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, resp.Header, err
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return resp.StatusCode, resp.Header, fmt.Errorf("gitlab: decode response: %w", err)
	}
	return resp.StatusCode, resp.Header, nil
}

// Search lists non-archived GitLab projects tagged Topic matching query when provided.
func (g GitLab) Search(ctx context.Context, query string) ([]Repository, error) {
	api, origin, err := g.apiBase()
	if err != nil {
		return nil, err
	}
	client, err := g.httpClient(origin)
	if err != nil {
		return nil, err
	}
	prefix, err := g.sourcePrefix()
	if err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Set("topic", Topic)
	q.Set("archived", "false")
	q.Set("per_page", "50")
	q.Set("order_by", "last_activity_at")
	if strings.TrimSpace(query) != "" {
		q.Set("search", strings.TrimSpace(query))
	}
	var projects []gitlabProject
	if _, _, err := g.doJSON(ctx, client, origin, api+"/projects?"+q.Encode(), &projects); err != nil {
		return nil, err
	}
	out := make([]Repository, 0, len(projects))
	for _, p := range projects {
		out = append(out, Repository{
			FullName:    p.PathWithNamespace,
			Description: p.Description,
			Stars:       p.StarCount,
			UpdatedAt:   p.LastActivityAt,
			Registry:    g.Name,
			Source:      prefix + "/" + p.PathWithNamespace,
		})
	}
	return out, nil
}

func (g GitLab) lookupProject(ctx context.Context, client *http.Client, api string, origin *url.URL, repoPath string) (gitlabProject, error) {
	cleanPath := strings.Trim(strings.TrimSuffix(strings.TrimSpace(repoPath), ".git"), "/")
	if cleanPath == "" || !strings.Contains(cleanPath, "/") {
		return gitlabProject{}, fmt.Errorf("gitlab: invalid project path %q", repoPath)
	}
	var proj gitlabProject
	status, _, err := g.doJSON(ctx, client, origin, api+"/projects/"+url.PathEscape(cleanPath), &proj)
	if err == nil && proj.ID > 0 {
		return proj, nil
	}
	// Some reverse proxies reject %2F in path segments (400/404); fall back to paginated search and exact match.
	if status == http.StatusBadRequest || status == http.StatusNotFound {
		const maxLookupPages = 100
		page := "1"
		for range maxLookupPages {
			q := url.Values{}
			q.Set("search", path.Base(cleanPath))
			q.Set("per_page", "50")
			q.Set("page", page)
			var list []gitlabProject
			_, hdr, serr := g.doJSON(ctx, client, origin, api+"/projects?"+q.Encode(), &list)
			if serr != nil {
				break
			}
			for _, item := range list {
				if strings.EqualFold(item.PathWithNamespace, cleanPath) {
					return item, nil
				}
			}
			nextPage := strings.TrimSpace(hdr.Get("X-Next-Page"))
			if nextPage == "" || nextPage == page {
				break
			}
			page = nextPage
		}
	}
	return gitlabProject{}, err
}

func selectGitLabAssetURL(link gitlabAssetLink, originHost string, projectID int64) string {
	// Prefer same-origin Generic Package API URL over direct_asset_url because
	// direct_asset_url on private GitLab repos often redirects to /users/sign_in.
	pkgFragment := fmt.Sprintf("/api/v4/projects/%d/packages/generic/", projectID)
	if link.URL != "" {
		if u, err := url.Parse(link.URL); err == nil && strings.EqualFold(u.Host, originHost) && strings.Contains(u.Path, pkgFragment) {
			return link.URL
		}
	}
	if link.DirectAssetURL != "" {
		return link.DirectAssetURL
	}
	return link.URL
}

// Resolve picks the release of repoPath to install on GitLab using the project's
// numeric ID, skipping upcoming releases and filtering prereleases by SemVer suffix.
func (g GitLab) Resolve(ctx context.Context, repoPath, version string, pre bool) (GitLabRelease, error) {
	api, origin, err := g.apiBase()
	if err != nil {
		return GitLabRelease{}, err
	}
	client, err := g.httpClient(origin)
	if err != nil {
		return GitLabRelease{}, err
	}
	prefix, err := g.sourcePrefix()
	if err != nil {
		return GitLabRelease{}, err
	}
	proj, err := g.lookupProject(ctx, client, api, origin, repoPath)
	if err != nil {
		return GitLabRelease{}, err
	}
	var releases []gitlabRelease
	const maxReleasePages = 100
	page := "1"
	for range maxReleasePages {
		var pageItems []gitlabRelease
		endpoint := fmt.Sprintf("%s/projects/%d/releases?per_page=50&page=%s", api, proj.ID, url.QueryEscape(page))
		_, hdr, err := g.doJSON(ctx, client, origin, endpoint, &pageItems)
		if err != nil {
			return GitLabRelease{}, err
		}
		releases = append(releases, pageItems...)
		nextPage := strings.TrimSpace(hdr.Get("X-Next-Page"))
		if nextPage == "" || nextPage == page {
			break
		}
		page = nextPage
	}

	var best *GitLabRelease
	for _, raw := range releases {
		if raw.UpcomingRelease {
			continue
		}
		ver := strings.TrimPrefix(raw.TagName, "v")
		if !semverPattern.MatchString(ver) {
			continue
		}
		var assetURL, checksumURL string
		for _, link := range raw.Assets.Links {
			switch link.Name {
			case Asset:
				assetURL = selectGitLabAssetURL(link, origin.Host, proj.ID)
			case "SHA256SUMS.txt":
				checksumURL = selectGitLabAssetURL(link, origin.Host, proj.ID)
			}
		}
		if assetURL == "" {
			continue
		}
		rel := GitLabRelease{
			Tag:         raw.TagName,
			Prerelease:  semver.Prerelease("v"+ver) != "",
			ProjectID:   proj.ID,
			AssetURL:    assetURL,
			ChecksumURL: checksumURL,
			Source:      prefix + "/" + proj.PathWithNamespace,
		}
		if version != "" {
			if rel.Version() == strings.TrimPrefix(version, "v") {
				return rel, nil
			}
			continue
		}
		if rel.Prerelease && !pre {
			continue
		}
		if best == nil || semver.Compare("v"+rel.Version(), "v"+best.Version()) > 0 {
			cp := rel
			best = &cp
		}
	}
	if best == nil {
		if version != "" {
			return GitLabRelease{}, fmt.Errorf("%s has no release %s with a %s", proj.PathWithNamespace, version, Asset)
		}
		return GitLabRelease{}, fmt.Errorf("%s has no release with a %s", proj.PathWithNamespace, Asset)
	}
	return *best, nil
}

func (g GitLab) fetchChecksum(ctx context.Context, client *http.Client, origin *url.URL, checksumURL string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, checksumURL, nil)
	if err != nil {
		return "", err
	}
	if g.Token != "" && strings.EqualFold(req.URL.Host, origin.Host) {
		req.Header.Set("PRIVATE-TOKEN", g.Token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("gitlab: checksum download returned %s", resp.Status)
	}
	sc := bufio.NewScanner(io.LimitReader(resp.Body, 64*1024))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 2 {
			name := strings.TrimPrefix(fields[1], "*")
			if name == Asset || path.Base(name) == Asset {
				return strings.ToLower(fields[0]), nil
			}
		}
	}
	return "", sc.Err()
}

// Download streams the GitLab release's plugin.zip into store, verifying any
// SHA256SUMS.txt or X-Checksum-SHA256 digest and checking manifest version == tag.
func (g GitLab) Download(ctx context.Context, r GitLabRelease, store Store) (*Package, error) {
	if r.AssetURL == "" {
		return nil, fmt.Errorf("gitlab: release %s has no %s asset", r.Tag, Asset)
	}
	_, origin, err := g.apiBase()
	if err != nil {
		return nil, err
	}
	client, err := g.httpClient(origin)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.AssetURL, nil)
	if err != nil {
		return nil, err
	}
	if g.Token != "" && strings.EqualFold(req.URL.Host, origin.Host) {
		req.Header.Set("PRIVATE-TOKEN", g.Token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("gitlab: download %s returned %s", r.AssetURL, resp.Status)
	}
	if ct := strings.ToLower(resp.Header.Get("Content-Type")); strings.Contains(ct, "text/html") {
		return nil, errors.New("gitlab: download returned HTML instead of plugin.zip (check token or private package permissions)")
	}
	pkg, err := store.Stage(resp.Body)
	if err != nil {
		return nil, err
	}
	if hdrSum := strings.ToLower(strings.TrimSpace(resp.Header.Get("X-Checksum-SHA256"))); hdrSum != "" && hdrSum != pkg.SHA256 {
		store.Discard(pkg)
		return nil, errors.New("gitlab: downloaded plugin.zip does not match X-Checksum-SHA256")
	}
	if r.ChecksumURL != "" {
		want, cerr := g.fetchChecksum(ctx, client, origin, r.ChecksumURL)
		if cerr != nil {
			store.Discard(pkg)
			return nil, cerr
		}
		if want == "" {
			store.Discard(pkg)
			return nil, fmt.Errorf("gitlab: SHA256SUMS.txt does not contain an entry for %s", Asset)
		}
		if want != pkg.SHA256 {
			store.Discard(pkg)
			return nil, errors.New("gitlab: downloaded plugin.zip does not match SHA256SUMS.txt")
		}
	}
	if pkg.Manifest.Version != r.Version() {
		store.Discard(pkg)
		return nil, fmt.Errorf("release %s holds version %s", r.Tag, pkg.Manifest.Version)
	}
	return pkg, nil
}
