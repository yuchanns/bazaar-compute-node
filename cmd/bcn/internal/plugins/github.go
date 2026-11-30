package plugins

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"golang.org/x/mod/semver"
)

// Topic is what a repository is tagged with to be found.
const Topic = "bazaar-compute-plugin"

// Asset is the name a release publishes its package as.
const Asset = "plugin.zip"

// GitHub finds plugin repositories and their releases.
type GitHub struct {
	API    string
	Client *http.Client
}

func (g GitHub) get(ctx context.Context, path string, out any) error {
	api := g.API
	if api == "" {
		api = "https://api.github.com"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, api+path, nil)
	if err != nil {
		return err
	}
	g.headers(req)
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := g.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("github: %s answered %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return json.UnmarshalRead(resp.Body, out)
}

func (g GitHub) client() *http.Client {
	if g.Client != nil {
		return g.Client
	}
	return http.DefaultClient
}

// headers authenticates with GITHUB_TOKEN when it is set, for the higher rate limit.
func (g GitHub) headers(req *http.Request) {
	req.Header.Set("User-Agent", "bcn")
	if token := os.Getenv("GITHUB_TOKEN"); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

// Repository is one search result.
type Repository struct {
	FullName    string `json:"full_name"`
	Description string `json:"description"`
	Stars       int    `json:"stargazers_count"`
	UpdatedAt   string `json:"updated_at"`
}

// Search lists the repositories tagged Topic that are not archived, matching query
// when it is given, most starred first.
func (g GitHub) Search(ctx context.Context, query string) ([]Repository, error) {
	q := "topic:" + Topic + " archived:false"
	if query != "" {
		q = query + " " + q
	}
	var page struct {
		Items []Repository `json:"items"`
	}
	err := g.get(ctx, "/search/repositories?sort=stars&per_page=50&q="+url.QueryEscape(q), &page)
	return page.Items, err
}

// Release is one published version of a plugin repository.
type Release struct {
	Tag        string `json:"tag_name"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
	Assets     []struct {
		Name   string `json:"name"`
		URL    string `json:"browser_download_url"`
		Digest string `json:"digest"`
	} `json:"assets"`
}

// Version is the release's tag without its leading v.
func (r Release) Version() string { return strings.TrimPrefix(r.Tag, "v") }

func (r Release) asset() (url, digest string, ok bool) {
	for _, a := range r.Assets {
		if a.Name == Asset {
			return a.URL, a.Digest, true
		}
	}
	return "", "", false
}

// ParseRepository accepts owner/repo, or a github.com URL of one.
func ParseRepository(raw string) (string, bool) {
	s := strings.TrimSuffix(strings.Trim(strings.TrimSpace(raw), "/"), ".git")
	for _, prefix := range []string{"https://github.com/", "http://github.com/", "github.com/"} {
		if strings.HasPrefix(strings.ToLower(s), prefix) {
			parts := strings.Split(s[len(prefix):], "/")
			if len(parts) < 2 {
				return "", false
			}
			s = parts[0] + "/" + parts[1]
			break
		}
	}
	owner, repo, ok := strings.Cut(s, "/")
	if !ok || owner == "" || repo == "" || strings.ContainsAny(owner+repo, "/ ") {
		return "", false
	}
	return owner + "/" + repo, true
}

// Resolve picks the release of repo to install: version when it is given, otherwise
// the highest one with a plugin.zip, prereleases only when pre is true.
func (g GitHub) Resolve(ctx context.Context, repo, version string, pre bool) (Release, error) {
	var all []Release
	for page := 1; ; page++ {
		var releases []Release
		if err := g.get(ctx, fmt.Sprintf("/repos/%s/releases?per_page=100&page=%d", repo, page), &releases); err != nil {
			return Release{}, err
		}
		all = append(all, releases...)
		if len(releases) < 100 {
			break
		}
	}
	var best *Release
	for i, r := range all {
		if _, _, ok := r.asset(); !ok || r.Draft || !semverPattern.MatchString(r.Version()) {
			continue
		}
		if version != "" {
			if r.Version() == strings.TrimPrefix(version, "v") {
				return r, nil
			}
			continue
		}
		if r.Prerelease && !pre {
			continue
		}
		if best == nil || semver.Compare("v"+r.Version(), "v"+best.Version()) > 0 {
			best = &all[i]
		}
	}
	if best == nil {
		if version != "" {
			return Release{}, fmt.Errorf("%s has no release %s with a %s", repo, version, Asset)
		}
		return Release{}, fmt.Errorf("%s has no release with a %s", repo, Asset)
	}
	return *best, nil
}

// Download streams the release's package into store, checking it against the digest
// GitHub records for the asset and its manifest against the tag.
func (g GitHub) Download(ctx context.Context, r Release, store Store) (*Package, error) {
	url, digest, _ := r.asset()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	g.headers(req)
	resp, err := g.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("github: %s answered %d", url, resp.StatusCode)
	}
	pkg, err := store.Stage(resp.Body)
	if err != nil {
		return nil, err
	}
	if want, ok := strings.CutPrefix(digest, "sha256:"); ok && want != pkg.SHA256 {
		store.Discard(pkg)
		return nil, errors.New("github: the downloaded plugin.zip does not match its digest")
	}
	if pkg.Manifest.Version != r.Version() {
		store.Discard(pkg)
		return nil, fmt.Errorf("release %s holds version %s", r.Tag, pkg.Manifest.Version)
	}
	return pkg, nil
}
