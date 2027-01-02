package plugins

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/go-github/v93/github"
	"golang.org/x/mod/semver"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/ghclient"
)

// Topic is what a repository is tagged with to be found.
const Topic = "bazaar-compute-plugin"

// Asset is the name a release publishes its package as.
const Asset = "plugin.zip"

// GitHub finds plugin repositories and their releases.
type GitHub struct {
	API              string
	Token            string
	UseExplicitToken bool
	CACert           string
	Client           *http.Client
}

func (g GitHub) httpClient() (*http.Client, error) {
	if g.Client != nil {
		return g.Client, nil
	}
	if g.CACert == "" {
		return nil, nil
	}
	pemBytes, err := os.ReadFile(g.CACert)
	if err != nil {
		return nil, fmt.Errorf("github: read ca_cert %q: %w", g.CACert, err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("github: no valid PEM certificates in %q", g.CACert)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
	}
	return &http.Client{Transport: tr}, nil
}

func (g GitHub) newClient() (*github.Client, *http.Client, error) {
	hc, err := g.httpClient()
	if err != nil {
		return nil, nil, err
	}
	var client *github.Client
	if g.UseExplicitToken || g.Token != "" {
		client, err = ghclient.NewWithToken(g.API, g.Token, hc)
	} else {
		client, err = ghclient.New(g.API, hc)
	}
	if err != nil {
		return nil, nil, err
	}
	return client, hc, nil
}

func followOrDefault(hc *http.Client) *http.Client {
	if hc != nil {
		return hc
	}
	return http.DefaultClient
}

// Repository is one search result.
type Repository struct {
	FullName    string `json:"full_name"`
	Description string `json:"description"`
	Stars       int    `json:"stargazers_count"`
	UpdatedAt   string `json:"updated_at"`
	Registry    string `json:"registry,omitempty"`
	Source      string `json:"source,omitempty"`
}

// Search lists the repositories tagged Topic that are not archived, matching query
// when it is given, most starred first.
func (g GitHub) Search(ctx context.Context, query string) ([]Repository, error) {
	client, _, err := g.newClient()
	if err != nil {
		return nil, err
	}
	q := "topic:" + Topic + " archived:false"
	if query != "" {
		q = query + " " + q
	}
	res, _, err := client.Search.Repositories(ctx, q, &github.SearchOptions{
		Sort:        "stars",
		ListOptions: github.ListOptions{PerPage: 50},
	})
	if err != nil {
		return nil, err
	}
	out := make([]Repository, 0, len(res.Repositories))
	for _, r := range res.Repositories {
		updated := ""
		if ts := r.GetUpdatedAt(); !ts.IsZero() {
			updated = ts.Time.Format(time.RFC3339)
		}
		out = append(out, Repository{
			FullName:    r.GetFullName(),
			Description: r.GetDescription(),
			Stars:       r.GetStargazersCount(),
			UpdatedAt:   updated,
			Registry:    "github",
			Source:      "github.com/" + r.GetFullName(),
		})
	}
	return out, nil
}

// ReleaseAsset is one file attached to a plugin release.
type ReleaseAsset struct {
	ID     int64  `json:"id"`
	Name   string `json:"name"`
	Digest string `json:"digest"`
}

// Release is one published version of a plugin repository.
type Release struct {
	Tag        string         `json:"tag_name"`
	Draft      bool           `json:"draft"`
	Prerelease bool           `json:"prerelease"`
	Assets     []ReleaseAsset `json:"assets"`

	repo string
}

// Version is the release's tag without its leading v.
func (r Release) Version() string { return strings.TrimPrefix(r.Tag, "v") }

func (r Release) asset() (ReleaseAsset, bool) {
	for _, a := range r.Assets {
		if a.Name == Asset {
			return a, true
		}
	}
	return ReleaseAsset{}, false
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
	owner, name, err := ghclient.SplitRepo(repo)
	if err != nil {
		return Release{}, err
	}
	client, _, err := g.newClient()
	if err != nil {
		return Release{}, err
	}
	rawReleases, err := ghclient.ListReleases(ctx, client, owner, name)
	if err != nil {
		return Release{}, err
	}
	var best *Release
	for _, raw := range rawReleases {
		rel := Release{
			Tag:        raw.GetTagName(),
			Draft:      raw.GetDraft(),
			Prerelease: raw.GetPrerelease(),
			Assets:     make([]ReleaseAsset, 0, len(raw.Assets)),
			repo:       repo,
		}
		for _, a := range raw.Assets {
			rel.Assets = append(rel.Assets, ReleaseAsset{
				ID:     a.GetID(),
				Name:   a.GetName(),
				Digest: a.GetDigest(),
			})
		}
		if _, ok := rel.asset(); !ok || rel.Draft || !semverPattern.MatchString(rel.Version()) {
			continue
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
			r := rel
			best = &r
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
	asset, ok := r.asset()
	if !ok {
		return nil, fmt.Errorf("release %s has no %s asset", r.Tag, Asset)
	}
	if r.repo == "" || asset.ID == 0 {
		return nil, fmt.Errorf("release %s is missing GitHub repository or asset id metadata", r.Tag)
	}
	owner, name, err := ghclient.SplitRepo(r.repo)
	if err != nil {
		return nil, err
	}
	client, hc, err := g.newClient()
	if err != nil {
		return nil, err
	}
	rc, _, err := client.Repositories.DownloadReleaseAsset(ctx, owner, name, asset.ID, followOrDefault(hc))
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	pkg, err := store.Stage(rc)
	if err != nil {
		return nil, err
	}
	if want, ok := strings.CutPrefix(asset.Digest, "sha256:"); ok && want != pkg.SHA256 {
		store.Discard(pkg)
		return nil, errors.New("github: the downloaded plugin.zip does not match its digest")
	}
	if pkg.Manifest.Version != r.Version() {
		store.Discard(pkg)
		return nil, fmt.Errorf("release %s holds version %s", r.Tag, pkg.Manifest.Version)
	}
	return pkg, nil
}
