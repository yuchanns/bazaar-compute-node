package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultGitHubAPIBase is the default GitHub REST API base URL.
	DefaultGitHubAPIBase = "https://api.github.com"

	// DiscoveryTopic is the GitHub repository topic used for decentralized plugin discovery.
	DiscoveryTopic = "bazaar-compute-plugin"

	// DiscoveryQuery is the default GitHub repository search query.
	DiscoveryQuery = "topic:" + DiscoveryTopic + " archived:false"

	// CatalogPageSize is the number of repositories fetched per GitHub Search API page.
	CatalogPageSize = 20

	maxSearchPages     = 5
	inspectConcurrency = 4
	releasePageSize    = 30
	maxReleasePages    = 10
)

var (
	ErrInvalidRepository  = errors.New("plugin: invalid github repository")
	ErrNoOfficialRelease  = errors.New("plugin: no published release with plugin.zip")
	ErrVersionTagMismatch = errors.New("plugin: release tag does not match manifest version")
)

// RateLimitError reports GitHub API rate limiting with optional reset/retry metadata.
type RateLimitError struct {
	ResetAt    time.Time
	RetryAfter time.Duration
	Message    string
}

func (e *RateLimitError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if !e.ResetAt.IsZero() {
		return fmt.Sprintf("plugin: github api rate limit exceeded (resets at %s)", e.ResetAt.UTC().Format(time.RFC3339))
	}
	return "plugin: github api rate limit exceeded"
}

// ParseRepository normalizes a GitHub repository reference (owner/repo, github:owner/repo,
// or https://github.com/owner/repo[.git]) into canonical "owner/repo".
func ParseRepository(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", false
	}
	s = strings.TrimPrefix(s, "github:")
	lower := strings.ToLower(s)
	hadGitHubHost := false
	for _, prefix := range []string{
		"https://www.github.com/",
		"http://www.github.com/",
		"https://github.com/",
		"http://github.com/",
		"www.github.com/",
		"github.com/",
	} {
		if strings.HasPrefix(lower, prefix) {
			s = s[len(prefix):]
			hadGitHubHost = true
			break
		}
	}
	s = strings.Trim(s, "/")
	parts := strings.Split(s, "/")
	if hadGitHubHost {
		if len(parts) < 2 {
			return "", false
		}
		parts = parts[:2]
	} else if len(parts) != 2 {
		return "", false
	}
	owner := parts[0]
	repo := strings.TrimSuffix(parts[1], ".git")
	if !validRepoSegment(owner) || !validRepoSegment(repo) {
		return "", false
	}
	return owner + "/" + repo, true
}

func validRepoSegment(seg string) bool {
	if seg == "" || len(seg) > 100 || seg == "." || seg == ".." {
		return false
	}
	for i := range len(seg) {
		ch := seg[i]
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-') {
			return false
		}
	}
	return true
}

// ReleaseVersionMatches verifies that a GitHub release tag (with optional leading v/V)
// matches the semantic version declared in plugin.toml.
func ReleaseVersionMatches(tagName, manifestVersion string) bool {
	tag := strings.TrimSpace(tagName)
	ver := strings.TrimSpace(manifestVersion)
	if ver == "" {
		return false
	}
	if tag == "" {
		return true
	}
	tag = strings.TrimPrefix(strings.TrimPrefix(tag, "v"), "V")
	return tag == ver
}

// PluginUpdateStatus summarizes update discovery for one installed plugin against its bound GitHub repository.
type PluginUpdateStatus struct {
	ID               string         `json:"id"`
	Name             string         `json:"name"`
	Kind             Kind           `json:"kind"`
	InstalledVersion string         `json:"installedVersion"`
	LatestVersion    string         `json:"latestVersion,omitempty"`
	UpdateAvailable  bool           `json:"updateAvailable"`
	PendingApproval  bool           `json:"pendingApproval"`
	PendingVersion   string         `json:"pendingVersion,omitempty"`
	Source           string         `json:"source"`
	Repo             string         `json:"repo,omitempty"`
	AddedPermissions PermissionDiff `json:"addedPermissions,omitempty"`
	Compatible       bool           `json:"compatible"`
	IncompatReason   string         `json:"incompatReason,omitempty"`
	Status           string         `json:"status"` // "up_to_date" | "update_available" | "pending_approval" | "incompatible" | "unknown"
}

// CatalogEntry describes a plugin discovered via GitHub topic search and statically inspected from its release plugin.zip.
type CatalogEntry struct {
	ID             string      `json:"id"`
	Name           string      `json:"name"`
	Kind           Kind        `json:"kind"`
	Description    string      `json:"description,omitempty"`
	Repo           string      `json:"repo"`
	RepoID         int64       `json:"repoId,omitempty"`
	Owner          string      `json:"owner,omitempty"`
	HTMLURL        string      `json:"htmlUrl,omitempty"`
	Stars          int         `json:"stars,omitempty"`
	UpdatedAt      string      `json:"updatedAt,omitempty"`
	LatestVersion  string      `json:"latestVersion"`
	TagName        string      `json:"tagName,omitempty"`
	ReleaseID      int64       `json:"releaseId,omitempty"`
	AssetID        int64       `json:"assetId,omitempty"`
	AssetName      string      `json:"assetName,omitempty"`
	DownloadURL    string      `json:"downloadUrl,omitempty"`
	SHA256         string      `json:"sha256,omitempty"`
	Prerelease     bool        `json:"prerelease,omitempty"`
	MinHostVersion string      `json:"minHostVersion,omitempty"`
	Permissions    Permissions `json:"permissions,omitempty"`
	Compatible     bool        `json:"compatible"`
	IncompatReason string      `json:"incompatReason,omitempty"`
}

// CatalogPage is one paginated result from GitHub topic discovery.
type CatalogPage struct {
	Items       []CatalogEntry
	Page        int
	TotalCount  int
	HasMore     bool
	ETag        string
	NotModified bool
}

// ResolvedSource describes a downloaded or local plugin.zip ready for PackageStore.
type ResolvedSource struct {
	ArchivePath    string
	Source         string
	DownloadURL    string
	AssetName      string
	TagName        string
	ExpectedSHA256 string
	Cleanup        func()
}

// CatalogClient discovers and fetches plugin.zip releases via GitHub Topic search
// (`topic:bazaar-compute-plugin archived:false`), direct GitHub repositories, HTTPS URLs, or local files.
type CatalogClient struct {
	HTTPClient     *http.Client
	GitHubAPIBase  string
	GitHubToken    string
	DiscoveryTopic string
	HostKind       HostKind
	HostVersion    string
	StagingDir     string
	MaxZipBytes    int64

	mu           sync.Mutex
	inspectCache map[string]CatalogEntry
}

// NewCatalogClient creates a CatalogClient configured for decentralized GitHub Topic discovery.
func NewCatalogClient(stagingDir string) *CatalogClient {
	return &CatalogClient{
		HTTPClient:     &http.Client{Timeout: 30 * time.Second},
		GitHubAPIBase:  DefaultGitHubAPIBase,
		DiscoveryTopic: DiscoveryTopic,
		HostKind:       HostNode,
		StagingDir:     stagingDir,
		MaxZipBytes:    DefaultArchiveLimits().MaxZipBytes,
		inspectCache:   make(map[string]CatalogEntry),
	}
}

// SeedInspectCache pre-populates the in-memory inspection cache from previously persisted entries.
func (c *CatalogClient) SeedInspectCache(items []CatalogEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inspectCache == nil {
		c.inspectCache = make(map[string]CatalogEntry)
	}
	for _, item := range items {
		if key := inspectCacheKey(item.Repo, item.ReleaseID, item.AssetID); key != "" && item.ID != "" {
			c.inspectCache[key] = item
		}
	}
}

func inspectCacheKey(repo string, releaseID, assetID int64) string {
	norm := strings.ToLower(strings.TrimSpace(repo))
	if norm == "" || releaseID <= 0 || assetID <= 0 {
		return ""
	}
	return fmt.Sprintf("%s\x00%d\x00%d", norm, releaseID, assetID)
}

func (c *CatalogClient) topicQuery() string {
	topic := strings.TrimSpace(c.DiscoveryTopic)
	if topic == "" {
		topic = DiscoveryTopic
	}
	return "topic:" + topic + " archived:false"
}

func (c *CatalogClient) apiBase() string {
	base := strings.TrimRight(strings.TrimSpace(c.GitHubAPIBase), "/")
	if base == "" {
		return DefaultGitHubAPIBase
	}
	return base
}

func (c *CatalogClient) hostKind() HostKind {
	if c.HostKind == "" {
		return HostNode
	}
	return c.HostKind
}

type githubSearchResponse struct {
	TotalCount        int               `json:"total_count"`
	IncompleteResults bool              `json:"incomplete_results"`
	Items             []githubRepoEntry `json:"items"`
}

type githubRepoEntry struct {
	ID          int64  `json:"id"`
	FullName    string `json:"full_name"`
	Description string `json:"description"`
	HTMLURL     string `json:"html_url"`
	Archived    bool   `json:"archived"`
	Disabled    bool   `json:"disabled"`
	Stars       int    `json:"stargazers_count"`
	UpdatedAt   string `json:"updated_at"`
	Owner       struct {
		Login string `json:"login"`
	} `json:"owner"`
}

type githubReleaseAsset struct {
	ID                 int64  `json:"id"`
	Name               string `json:"name"`
	Size               int64  `json:"size"`
	BrowserDownloadURL string `json:"browser_download_url"`
	Digest             string `json:"digest"`
}

type githubRelease struct {
	ID          int64                `json:"id"`
	TagName     string               `json:"tag_name"`
	Draft       bool                 `json:"draft"`
	Prerelease  bool                 `json:"prerelease"`
	PublishedAt string               `json:"published_at"`
	Assets      []githubReleaseAsset `json:"assets"`
}

// FetchPage queries GitHub Search API for repositories tagged with the discovery topic
// and statically inspects each repository's newest valid plugin.zip release.
func (c *CatalogClient) FetchPage(ctx context.Context, page int, etag string) (CatalogPage, error) {
	if page < 1 {
		page = 1
	}
	params := url.Values{}
	params.Set("q", c.topicQuery())
	params.Set("sort", "updated")
	params.Set("order", "desc")
	params.Set("per_page", strconv.Itoa(CatalogPageSize))
	params.Set("page", strconv.Itoa(page))
	endpoint := c.apiBase() + "/search/repositories?" + params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return CatalogPage{}, err
	}
	c.setGitHubHeaders(req)
	if page == 1 && etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return CatalogPage{}, fmt.Errorf("plugin: search github topic: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified {
		return CatalogPage{Page: page, ETag: etag, NotModified: true}, nil
	}
	if err := checkGitHubResponse(resp); err != nil {
		return CatalogPage{}, err
	}

	var payload githubSearchResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&payload); err != nil {
		return CatalogPage{}, fmt.Errorf("plugin: decode github repository search: %w", err)
	}

	respETag := strings.TrimSpace(resp.Header.Get("ETag"))
	if respETag == "" {
		respETag = etag
	}

	repos := make([]githubRepoEntry, 0, len(payload.Items))
	seenRepo := make(map[string]bool, len(payload.Items))
	seenID := make(map[int64]bool, len(payload.Items))
	for _, repo := range payload.Items {
		full := strings.TrimSpace(repo.FullName)
		if full == "" || repo.Archived || repo.Disabled {
			continue
		}
		key := strings.ToLower(full)
		if seenRepo[key] || (repo.ID > 0 && seenID[repo.ID]) {
			continue
		}
		seenRepo[key] = true
		if repo.ID > 0 {
			seenID[repo.ID] = true
		}
		repos = append(repos, repo)
	}

	items, err := c.inspectRepositories(ctx, repos)
	if err != nil {
		return CatalogPage{}, err
	}

	hasMore := hasNextLink(resp.Header.Get("Link"))
	if !hasMore && len(payload.Items) >= CatalogPageSize && page*CatalogPageSize < payload.TotalCount && page < 50 {
		hasMore = true
	}
	return CatalogPage{
		Items:      items,
		Page:       page,
		TotalCount: payload.TotalCount,
		HasMore:    hasMore,
		ETag:       respETag,
	}, nil
}

// Search discovers plugins via GitHub topic search and filters by optional substring query and kind.
func (c *CatalogClient) Search(ctx context.Context, query string, kind Kind) ([]CatalogEntry, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	var results []CatalogEntry
	seen := make(map[string]struct{})

	for page := 1; page <= maxSearchPages; page++ {
		pg, err := c.FetchPage(ctx, page, "")
		if err != nil {
			return nil, err
		}
		for _, entry := range pg.Items {
			if kind != "" && entry.Kind != kind {
				continue
			}
			if q != "" &&
				!strings.Contains(strings.ToLower(entry.ID), q) &&
				!strings.Contains(strings.ToLower(entry.Name), q) &&
				!strings.Contains(strings.ToLower(entry.Description), q) &&
				!strings.Contains(strings.ToLower(entry.Repo), q) &&
				!strings.Contains(strings.ToLower(entry.Owner), q) {
				continue
			}
			if _, dup := seen[entry.Repo]; dup {
				continue
			}
			seen[entry.Repo] = struct{}{}
			results = append(results, entry)
		}
		if !pg.HasMore {
			break
		}
	}
	return results, nil
}

// CheckUpdates checks every installed plugin directly against its bound GitHub repository's Releases
// (without a centralized catalog.json index, and without auto-approving expanded permissions).
func (c *CatalogClient) CheckUpdates(ctx context.Context, store *PackageStore) ([]PluginUpdateStatus, error) {
	if store == nil {
		return nil, errors.New("plugin: nil PackageStore")
	}
	receipts, err := store.List()
	if err != nil {
		return nil, err
	}
	if len(receipts) == 0 {
		return nil, nil
	}

	out := make([]PluginUpdateStatus, len(receipts))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		sem      = make(chan struct{}, inspectConcurrency)
		fatalErr atomic.Pointer[error]
	)
	recordFatal := func(err error) {
		if err != nil && fatalErr.CompareAndSwap(nil, &err) {
			cancel()
		}
	}

	for i, r := range receipts {
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()

			st, fatal := c.checkSinglePluginUpdate(ctx, r)
			if fatal != nil {
				recordFatal(fatal)
				return
			}
			out[i] = st
		})
	}
	wg.Wait()

	if errPtr := fatalErr.Load(); errPtr != nil {
		return nil, *errPtr
	}
	return out, nil
}

func (c *CatalogClient) checkSinglePluginUpdate(ctx context.Context, r Receipt) (PluginUpdateStatus, error) {
	st := PluginUpdateStatus{
		ID:               r.ID,
		Name:             r.Name,
		Kind:             r.Kind,
		InstalledVersion: r.Version,
		Source:           r.Source,
		PendingApproval:  r.Status == StatusPendingApproval || r.Pending != nil,
		Compatible:       true,
		Status:           "unknown",
	}
	if r.Pending != nil {
		st.PendingVersion = r.Pending.Version
	}

	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(r.Source)), "github:") {
		if st.PendingApproval {
			st.Status = "pending_approval"
		}
		return st, nil
	}
	repo, ok := ParseRepository(r.Source)
	if !ok {
		if st.PendingApproval {
			st.Status = "pending_approval"
		}
		return st, nil
	}
	st.Repo = repo

	installedNorm := strings.TrimPrefix(strings.TrimSpace(r.Version), "v")
	allowPrerelease := isPrereleaseVersion(r.Version)
	rel, asset, matched, err := c.resolvePluginRelease(ctx, repo, r.AssetName, allowPrerelease, allowPrerelease)
	if err != nil {
		if isFatalGitHubErr(err) {
			return st, err
		}
		if st.PendingApproval {
			st.Status = "pending_approval"
		}
		return st, nil
	}
	if !matched {
		if st.PendingApproval {
			st.Status = "pending_approval"
		}
		return st, nil
	}

	candVer := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(rel.TagName), "v"), "V")
	if candVer == "" {
		if st.PendingApproval {
			st.Status = "pending_approval"
		}
		return st, nil
	}
	st.LatestVersion = candVer

	cmp, cmpErr := CompareSemver(candVer, installedNorm)
	if cmpErr == nil && cmp > 0 {
		// Inspect the candidate archive to verify manifest identity, kind, compatibility, and permission diff.
		entry, inspErr := c.inspectReleaseAsset(ctx, githubRepoEntry{FullName: repo}, rel, asset)
		if inspErr != nil {
			if isFatalGitHubErr(inspErr) {
				return st, inspErr
			}
			// Reject invalid/mismatched release candidates cleanly instead of advertising broken updates.
			st.LatestVersion = ""
		} else if entry.ID != r.ID || entry.Kind != r.Kind {
			st.LatestVersion = ""
		} else {
			st.LatestVersion = entry.LatestVersion
			st.AddedPermissions = AddedPermissions(r.ApprovedPermissions, entry.Permissions)
			st.Compatible = entry.Compatible
			st.IncompatReason = entry.IncompatReason
			if entry.Compatible {
				st.UpdateAvailable = true
			}
		}
	}

	switch {
	case st.PendingApproval:
		st.Status = "pending_approval"
	case st.UpdateAvailable:
		st.Status = "update_available"
	case !st.Compatible && st.LatestVersion != "":
		st.Status = "incompatible"
	case st.LatestVersion != "":
		st.Status = "up_to_date"
	default:
		st.Status = "unknown"
	}
	return st, nil
}

// Resolve accepts a local .zip file, a GitHub owner/repo[@tag] or URL, a direct archive HTTPS URL,
// or a discovered plugin ID (via GitHub topic search) and returns a local archive path plus canonical source binding.
func (c *CatalogClient) Resolve(ctx context.Context, ref string) (*ResolvedSource, error) {
	return c.ResolveWithAsset(ctx, ref, "")
}

func isPrereleaseVersion(version string) bool {
	trimmed := strings.TrimPrefix(strings.TrimSpace(version), "v")
	if sv, err := parseSemver(trimmed); err == nil {
		return sv.pre != ""
	}
	base, _, _ := strings.Cut(trimmed, "+")
	return strings.Contains(base, "-")
}

// ResolveWithAsset resolves ref using an optional preferred GitHub release assetName
// (used when updating plugins originally installed with a non-default zip asset name).
func (c *CatalogClient) ResolveWithAsset(ctx context.Context, ref, assetName string) (*ResolvedSource, error) {
	return c.resolveWithOptions(ctx, ref, assetName, false, true)
}

// ResolveForUpdate resolves ref for updating an installed plugin, carrying the installed
// version's prerelease policy so prerelease installs follow newer prereleases (even when an
// older stable release exists) and stable installs stay on stable releases, matching CheckUpdates.
func (c *CatalogClient) ResolveForUpdate(ctx context.Context, ref, assetName, installedVersion string) (*ResolvedSource, error) {
	allowPrerelease := isPrereleaseVersion(installedVersion)
	return c.resolveWithOptions(ctx, ref, assetName, allowPrerelease, allowPrerelease)
}

func (c *CatalogClient) resolveWithOptions(ctx context.Context, ref, assetName string, preferPrerelease, fallbackPrerelease bool) (*ResolvedSource, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil, errors.New("plugin: empty plugin source")
	}

	// 1. Local file path.
	if info, err := os.Stat(ref); err == nil && !info.IsDir() {
		abs, err := filepath.Abs(ref)
		if err != nil {
			abs = ref
		}
		return &ResolvedSource{
			ArchivePath: abs,
			Source:      "local:" + abs,
			Cleanup:     func() {},
		}, nil
	}

	// 2. GitHub repository reference: github:owner/repo[@tag], owner/repo[@tag], or https://github.com/owner/repo.
	if strings.HasPrefix(strings.ToLower(ref), "https://github.com/") ||
		strings.HasPrefix(strings.ToLower(ref), "http://github.com/") ||
		strings.HasPrefix(strings.ToLower(ref), "https://www.github.com/") ||
		strings.HasPrefix(strings.ToLower(ref), "http://www.github.com/") {
		// Distinguish a bare repo URL (https://github.com/owner/repo) from a direct release asset URL.
		u, uerr := url.Parse(ref)
		if uerr == nil {
			segs := strings.Split(strings.Trim(u.Path, "/"), "/")
			if len(segs) == 2 {
				if canonical, ok := ParseRepository(ref); ok {
					return c.resolveGitHubRelease(ctx, canonical, "", assetName, preferPrerelease, fallbackPrerelease)
				}
			}
		}
	}

	// 3. Direct HTTPS archive URL (reject plaintext http:// except loopback test hosts).
	if strings.HasPrefix(ref, "https://") || strings.HasPrefix(ref, "http://") {
		u, err := url.Parse(ref)
		if err != nil || u.Host == "" {
			return nil, fmt.Errorf("plugin: invalid URL %q", ref)
		}
		if u.Scheme == "http" && !isLoopbackHost(u.Hostname()) {
			return nil, fmt.Errorf("plugin: refusing insecure http:// archive URL %q (use https://)", ref)
		}
		archivePath, cleanup, err := c.downloadToStaging(ctx, ref)
		if err != nil {
			return nil, err
		}
		return &ResolvedSource{
			ArchivePath: archivePath,
			Source:      "url:" + u.Scheme + "://" + u.Host + u.Path,
			DownloadURL: ref,
			Cleanup:     cleanup,
		}, nil
	}

	// 4. Explicit github:owner/repo[@tag] or owner/repo[@tag].
	trimmed := strings.TrimPrefix(ref, "github:")
	repoPart, tagPart, _ := strings.Cut(trimmed, "@")
	if canonical, ok := ParseRepository(repoPart); ok {
		return c.resolveGitHubRelease(ctx, canonical, tagPart, assetName, preferPrerelease, fallbackPrerelease)
	}

	// 5. Lookup plugin ID via decentralized GitHub topic discovery.
	entries, err := c.Search(ctx, ref, "")
	if err != nil {
		return nil, err
	}
	var matches []CatalogEntry
	for _, entry := range entries {
		if entry.ID == ref && entry.Repo != "" {
			matches = append(matches, entry)
		}
	}
	if len(matches) > 1 {
		repos := make([]string, 0, len(matches))
		for _, m := range matches {
			repos = append(repos, m.Repo)
		}
		return nil, fmt.Errorf("plugin: ambiguous plugin id %q found in multiple repositories (%s); specify owner/repo explicitly", ref, strings.Join(repos, ", "))
	}
	if len(matches) == 1 {
		entry := matches[0]
		asset := strings.TrimSpace(assetName)
		if asset == "" {
			asset = entry.AssetName
		}
		res, err := c.resolveGitHubRelease(ctx, entry.Repo, entry.TagName, asset, preferPrerelease, fallbackPrerelease)
		if err != nil {
			return nil, err
		}
		if res.ExpectedSHA256 == "" && entry.SHA256 != "" {
			res.ExpectedSHA256 = entry.SHA256
		}
		return res, nil
	}

	return nil, fmt.Errorf("plugin: unable to resolve source %q (expected local .zip, owner/repo[@tag], URL, or discovered plugin id)", ref)
}

func (c *CatalogClient) inspectRepositories(ctx context.Context, repos []githubRepoEntry) ([]CatalogEntry, error) {
	if len(repos) == 0 {
		return nil, nil
	}
	results := make([]*CatalogEntry, len(repos))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		sem      = make(chan struct{}, inspectConcurrency)
		fatalErr atomic.Pointer[error]
	)
	recordFatal := func(err error) {
		if err != nil && fatalErr.CompareAndSwap(nil, &err) {
			cancel()
		}
	}

	for i, repo := range repos {
		wg.Go(func() {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()

			item, ok, err := c.inspectRepository(ctx, repo)
			if err != nil {
				if isFatalGitHubErr(err) {
					recordFatal(err)
				}
				return
			}
			if ok {
				results[i] = &item
			}
		})
	}
	wg.Wait()

	if errPtr := fatalErr.Load(); errPtr != nil {
		return nil, *errPtr
	}
	out := make([]CatalogEntry, 0, len(repos))
	for _, item := range results {
		if item != nil {
			out = append(out, *item)
		}
	}
	return out, nil
}

func (c *CatalogClient) inspectRepository(ctx context.Context, repo githubRepoEntry) (CatalogEntry, bool, error) {
	canonical, ok := ParseRepository(repo.FullName)
	if !ok {
		return CatalogEntry{}, false, nil
	}
	rel, asset, matched, err := c.resolvePluginRelease(ctx, canonical, "plugin.zip", false, true)
	if err != nil || !matched {
		return CatalogEntry{}, false, err
	}

	if key := inspectCacheKey(canonical, rel.ID, asset.ID); key != "" {
		c.mu.Lock()
		cached, hit := c.inspectCache[key]
		c.mu.Unlock()
		if hit {
			cached.RepoID = repo.ID
			cached.Owner = repo.Owner.Login
			cached.HTMLURL = repo.HTMLURL
			cached.Stars = repo.Stars
			cached.UpdatedAt = repo.UpdatedAt
			if cached.Description == "" {
				cached.Description = strings.TrimSpace(repo.Description)
			}
			cached.TagName = strings.TrimSpace(rel.TagName)
			cached.AssetName = asset.Name
			cached.DownloadURL = strings.TrimSpace(asset.BrowserDownloadURL)
			return cached, true, nil
		}
	}

	entry, err := c.inspectReleaseAsset(ctx, repo, rel, asset)
	if err != nil {
		if isFatalGitHubErr(err) {
			return CatalogEntry{}, false, err
		}
		return CatalogEntry{}, false, nil
	}
	return entry, true, nil
}

func (c *CatalogClient) inspectReleaseAsset(ctx context.Context, repo githubRepoEntry, rel githubRelease, asset githubReleaseAsset) (CatalogEntry, error) {
	expectedSHA := c.resolveExpectedSHA256(ctx, rel, asset)
	raw, err := c.downloadBytes(ctx, asset.BrowserDownloadURL)
	if err != nil {
		return CatalogEntry{}, err
	}
	sum := sha256.Sum256(raw)
	actualSHA := hex.EncodeToString(sum[:])
	if expectedSHA != "" && !strings.EqualFold(actualSHA, expectedSHA) {
		return CatalogEntry{}, fmt.Errorf("%w: expected %s, got %s", ErrDigestMismatch, expectedSHA, actualSHA)
	}

	// Validate archive structure and manifest without executing JS; check minHostVersion separately
	// so incompatible plugins remain discoverable with Compatible=false.
	arc, err := InspectArchiveBytes(raw, c.hostKind(), "", DefaultArchiveLimits())
	if err != nil {
		return CatalogEntry{}, err
	}
	if !ReleaseVersionMatches(rel.TagName, arc.Manifest.Version) {
		return CatalogEntry{}, fmt.Errorf("%w: release %q vs manifest %q", ErrVersionTagMismatch, rel.TagName, arc.Manifest.Version)
	}

	compatible := true
	incompatReason := ""
	if hv := strings.TrimSpace(c.HostVersion); hv != "" && arc.Manifest.MinHostVersion != "" {
		if cmp, err := CompareSemver(hv, arc.Manifest.MinHostVersion); err != nil || cmp < 0 {
			compatible = false
			incompatReason = fmt.Sprintf("requires host >= %s (current %s)", arc.Manifest.MinHostVersion, hv)
		}
	}

	canonical, _ := ParseRepository(repo.FullName)
	if canonical == "" {
		canonical = repo.FullName
	}
	owner := repo.Owner.Login
	if owner == "" {
		if o, _, ok := strings.Cut(canonical, "/"); ok {
			owner = o
		}
	}
	desc := strings.TrimSpace(arc.Manifest.Description)
	if desc == "" {
		desc = strings.TrimSpace(repo.Description)
	}

	entry := CatalogEntry{
		ID:             arc.Manifest.ID,
		Name:           arc.Manifest.Name,
		Kind:           arc.Manifest.Kind,
		Description:    desc,
		Repo:           canonical,
		RepoID:         repo.ID,
		Owner:          owner,
		HTMLURL:        repo.HTMLURL,
		Stars:          repo.Stars,
		UpdatedAt:      repo.UpdatedAt,
		LatestVersion:  arc.Manifest.Version,
		TagName:        strings.TrimSpace(rel.TagName),
		ReleaseID:      rel.ID,
		AssetID:        asset.ID,
		AssetName:      asset.Name,
		DownloadURL:    strings.TrimSpace(asset.BrowserDownloadURL),
		SHA256:         actualSHA,
		Prerelease:     rel.Prerelease,
		MinHostVersion: arc.Manifest.MinHostVersion,
		Permissions:    arc.Manifest.Permissions,
		Compatible:     compatible,
		IncompatReason: incompatReason,
	}

	if key := inspectCacheKey(canonical, rel.ID, asset.ID); key != "" {
		c.mu.Lock()
		if c.inspectCache == nil {
			c.inspectCache = make(map[string]CatalogEntry)
		}
		c.inspectCache[key] = entry
		c.mu.Unlock()
	}
	return entry, nil
}

func (c *CatalogClient) fetchRepoLatestRelease(ctx context.Context, repo string) (githubRelease, bool, error) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok {
		return githubRelease{}, false, ErrInvalidRepository
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/releases/latest",
		c.apiBase(), url.PathEscape(owner), url.PathEscape(name))
	var rel githubRelease
	found, err := c.fetchGitHubJSON(ctx, endpoint, &rel)
	return rel, found, err
}

func (c *CatalogClient) fetchRepoReleasesPage(ctx context.Context, repo string, page int) ([]githubRelease, bool, error) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok {
		return nil, false, ErrInvalidRepository
	}
	if page < 1 {
		page = 1
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/releases?per_page=%d&page=%d",
		c.apiBase(), url.PathEscape(owner), url.PathEscape(name), releasePageSize, page)
	var releases []githubRelease
	found, err := c.fetchGitHubJSON(ctx, endpoint, &releases)
	return releases, found, err
}

// resolvePluginRelease selects the newest published release containing a matching zip asset.
// When preferPrerelease is false, it first queries /releases/latest and then paginates /releases
// so a burst of recent prereleases never hides an older stable release. Only when fallbackPrerelease
// is true AND all release pages are exhausted with no stable plugin release does it fall back to the
// newest prerelease (e.g. during v0.4.0-rc.* prerelease-only development).
func (c *CatalogClient) resolvePluginRelease(ctx context.Context, repo, preferredAsset string, preferPrerelease, fallbackPrerelease bool) (githubRelease, githubReleaseAsset, bool, error) {
	target := strings.TrimSpace(preferredAsset)
	if target == "" {
		target = "plugin.zip"
	}

	var stableFallbackRel githubRelease
	var stableFallbackAsset githubReleaseAsset
	var hasStableFallback bool

	if !preferPrerelease {
		latest, found, err := c.fetchRepoLatestRelease(ctx, repo)
		if err != nil {
			return githubRelease{}, githubReleaseAsset{}, false, err
		}
		if found && !latest.Draft && !latest.Prerelease {
			if asset, exact, ok := selectReleaseAsset(latest.Assets, target); ok {
				if exact {
					return latest, asset, true, nil
				}
				stableFallbackRel = latest
				stableFallbackAsset = asset
				hasStableFallback = true
			}
		}
	}

	var preExactRel githubRelease
	var preExactAsset githubReleaseAsset
	var hasPreExact bool
	var preFallbackRel githubRelease
	var preFallbackAsset githubReleaseAsset
	var hasPreFallback bool

	pickFallback := func() (githubRelease, githubReleaseAsset, bool) {
		if preferPrerelease {
			if hasPreFallback {
				return preFallbackRel, preFallbackAsset, true
			}
			return githubRelease{}, githubReleaseAsset{}, false
		}
		if fallbackPrerelease && hasPreExact {
			return preExactRel, preExactAsset, true
		}
		if hasStableFallback {
			return stableFallbackRel, stableFallbackAsset, true
		}
		if fallbackPrerelease && hasPreFallback {
			return preFallbackRel, preFallbackAsset, true
		}
		return githubRelease{}, githubReleaseAsset{}, false
	}

	for page := 1; page <= maxReleasePages; page++ {
		releases, found, err := c.fetchRepoReleasesPage(ctx, repo, page)
		if err != nil {
			return githubRelease{}, githubReleaseAsset{}, false, err
		}
		if !found || len(releases) == 0 {
			rel, asset, ok := pickFallback()
			return rel, asset, ok, nil
		}

		for _, rel := range releases {
			if rel.Draft {
				continue
			}
			asset, exact, ok := selectReleaseAsset(rel.Assets, target)
			if !ok {
				continue
			}
			if preferPrerelease {
				if exact {
					return rel, asset, true, nil
				}
				if !hasPreFallback {
					preFallbackRel = rel
					preFallbackAsset = asset
					hasPreFallback = true
				}
				continue
			}
			if !rel.Prerelease {
				if exact {
					return rel, asset, true, nil
				}
				if !hasStableFallback {
					stableFallbackRel = rel
					stableFallbackAsset = asset
					hasStableFallback = true
				}
				continue
			}
			if fallbackPrerelease {
				if exact && !hasPreExact {
					preExactRel = rel
					preExactAsset = asset
					hasPreExact = true
				} else if !exact && !hasPreFallback {
					preFallbackRel = rel
					preFallbackAsset = asset
					hasPreFallback = true
				}
			}
		}

		if len(releases) < releasePageSize {
			rel, asset, ok := pickFallback()
			return rel, asset, ok, nil
		}
	}

	if hasStableFallback {
		return stableFallbackRel, stableFallbackAsset, true, nil
	}
	return githubRelease{}, githubReleaseAsset{}, false, nil
}

func (c *CatalogClient) fetchGitHubReleaseMeta(ctx context.Context, repo, tag, preferredAsset string, preferPrerelease, fallbackPrerelease bool) (githubRelease, error) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok {
		return githubRelease{}, ErrInvalidRepository
	}
	if tag != "" {
		endpoint := fmt.Sprintf("%s/repos/%s/%s/releases/tags/%s",
			c.apiBase(), url.PathEscape(owner), url.PathEscape(name), url.PathEscape(tag))
		var rel githubRelease
		found, err := c.fetchGitHubJSON(ctx, endpoint, &rel)
		if err != nil {
			return githubRelease{}, err
		}
		if !found {
			return githubRelease{}, fmt.Errorf("plugin: GitHub release %s for %s not found", tag, repo)
		}
		return rel, nil
	}

	rel, _, matched, err := c.resolvePluginRelease(ctx, repo, preferredAsset, preferPrerelease, fallbackPrerelease)
	if err != nil {
		return githubRelease{}, err
	}
	if !matched {
		return githubRelease{}, fmt.Errorf("%w: %s", ErrNoOfficialRelease, repo)
	}
	return rel, nil
}

func selectReleaseAsset(assets []githubReleaseAsset, preferredAsset string) (asset githubReleaseAsset, exact bool, ok bool) {
	var fallback githubReleaseAsset
	var hasFallback bool
	for _, a := range assets {
		if strings.TrimSpace(a.BrowserDownloadURL) == "" {
			continue
		}
		if a.Name == preferredAsset {
			return a, true, true
		}
		if !hasFallback && strings.HasSuffix(strings.ToLower(a.Name), ".zip") {
			fallback = a
			hasFallback = true
		}
	}
	return fallback, false, hasFallback
}

func (c *CatalogClient) resolveExpectedSHA256(ctx context.Context, rel githubRelease, selected githubReleaseAsset) string {
	if after, ok := strings.CutPrefix(strings.TrimSpace(selected.Digest), "sha256:"); ok && len(after) == 64 {
		return after
	}
	var exactSHAURL, sumsTxtURL, sumsURL string
	for _, a := range rel.Assets {
		switch a.Name {
		case selected.Name + ".sha256":
			exactSHAURL = a.BrowserDownloadURL
		case "SHA256SUMS.txt":
			sumsTxtURL = a.BrowserDownloadURL
		case "SHA256SUMS":
			sumsURL = a.BrowserDownloadURL
		}
	}
	for _, shaURL := range []string{exactSHAURL, sumsTxtURL, sumsURL} {
		if shaURL == "" {
			continue
		}
		if digest, err := c.fetchSHA256Text(ctx, shaURL, selected.Name); err == nil && digest != "" {
			return digest
		}
	}
	return ""
}

func (c *CatalogClient) resolveGitHubRelease(ctx context.Context, repo, tag, assetName string, preferPrerelease, fallbackPrerelease bool) (*ResolvedSource, error) {
	asset := strings.TrimSpace(assetName)
	if asset == "" {
		asset = "plugin.zip"
	}
	rel, err := c.fetchGitHubReleaseMeta(ctx, repo, tag, asset, preferPrerelease, fallbackPrerelease)
	if err != nil {
		return nil, err
	}
	selected, _, ok := selectReleaseAsset(rel.Assets, asset)
	if !ok {
		return nil, fmt.Errorf("plugin: release %s of %s has no %s asset", rel.TagName, repo, asset)
	}
	expectedSHA := c.resolveExpectedSHA256(ctx, rel, selected)

	archivePath, cleanup, err := c.downloadToStaging(ctx, selected.BrowserDownloadURL)
	if err != nil {
		return nil, err
	}
	return &ResolvedSource{
		ArchivePath:    archivePath,
		Source:         "github:" + strings.ToLower(repo),
		AssetName:      selected.Name,
		TagName:        strings.TrimSpace(rel.TagName),
		ExpectedSHA256: expectedSHA,
		Cleanup:        cleanup,
	}, nil
}

func (c *CatalogClient) fetchGitHubJSON(ctx context.Context, endpoint string, dst any) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, err
	}
	c.setGitHubHeaders(req)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return false, fmt.Errorf("plugin: github request %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if err := checkGitHubResponse(resp); err != nil {
		return false, err
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(dst); err != nil {
		return false, fmt.Errorf("plugin: decode github json: %w", err)
	}
	return true, nil
}

func (c *CatalogClient) setGitHubHeaders(req *http.Request) {
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "bazaar-compute-node")
	token := strings.TrimSpace(c.GitHubToken)
	if token == "" && strings.EqualFold(req.URL.Host, "api.github.com") {
		if envTok := strings.TrimSpace(os.Getenv("GITHUB_TOKEN")); envTok != "" {
			token = envTok
		} else if envTok := strings.TrimSpace(os.Getenv("GH_TOKEN")); envTok != "" {
			token = envTok
		}
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

func checkGitHubResponse(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusTooManyRequests ||
		(resp.StatusCode == http.StatusForbidden && strings.TrimSpace(resp.Header.Get("X-RateLimit-Remaining")) == "0") {
		rl := &RateLimitError{}
		if resetRaw := strings.TrimSpace(resp.Header.Get("X-RateLimit-Reset")); resetRaw != "" {
			if sec, err := strconv.ParseInt(resetRaw, 10, 64); err == nil && sec > 0 {
				rl.ResetAt = time.Unix(sec, 0)
			}
		}
		if retryRaw := strings.TrimSpace(resp.Header.Get("Retry-After")); retryRaw != "" {
			if sec, err := strconv.Atoi(retryRaw); err == nil && sec > 0 {
				rl.RetryAfter = time.Duration(sec) * time.Second
			}
		}
		return rl
	}
	return fmt.Errorf("plugin: github api status HTTP %d", resp.StatusCode)
}

func isFatalGitHubErr(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := errors.AsType[*RateLimitError](err); ok {
		return true
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func hasNextLink(linkHeader string) bool {
	if linkHeader == "" {
		return false
	}
	for part := range strings.SplitSeq(linkHeader, ",") {
		if strings.Contains(part, `rel="next"`) {
			return true
		}
	}
	return false
}

func (c *CatalogClient) fetchSHA256Text(ctx context.Context, shaURL, assetName string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, shaURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "bazaar-compute-node")
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if err := checkGitHubResponse(resp); err != nil {
		return "", err
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", err
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 1 && len(fields[0]) == 64 {
			return fields[0], nil
		}
		if len(fields) >= 2 && len(fields[0]) == 64 {
			name := strings.TrimPrefix(fields[1], "*")
			if name == assetName {
				return fields[0], nil
			}
		}
	}
	return "", errors.New("sha256 digest not found")
}

func (c *CatalogClient) downloadBytes(ctx context.Context, targetURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "bazaar-compute-node")
	resp, err := c.downloadHTTPClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("plugin: download %s: %w", targetURL, err)
	}
	defer resp.Body.Close()
	if err := checkGitHubResponse(resp); err != nil {
		return nil, err
	}
	limit := c.MaxZipBytes
	if limit <= 0 {
		limit = DefaultArchiveLimits().MaxZipBytes
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("plugin: downloaded archive exceeds limit (%d bytes)", limit)
	}
	return data, nil
}

func (c *CatalogClient) downloadToStaging(ctx context.Context, targetURL string) (string, func(), error) {
	dir := c.StagingDir
	if dir == "" {
		dir = os.TempDir()
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", nil, err
	}
	req.Header.Set("User-Agent", "bazaar-compute-node")
	resp, err := c.downloadHTTPClient().Do(req)
	if err != nil {
		return "", nil, fmt.Errorf("plugin: download %s: %w", targetURL, err)
	}
	defer resp.Body.Close()
	if err := checkGitHubResponse(resp); err != nil {
		return "", nil, err
	}

	tmp, err := os.CreateTemp(dir, "download-*.zip")
	if err != nil {
		return "", nil, err
	}
	tmpPath := tmp.Name()
	limit := c.MaxZipBytes
	if limit <= 0 {
		limit = DefaultArchiveLimits().MaxZipBytes
	}
	n, err := io.Copy(tmp, io.LimitReader(resp.Body, limit+1))
	if err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return "", nil, err
	}
	if n > limit {
		tmp.Close()
		os.Remove(tmpPath)
		return "", nil, fmt.Errorf("plugin: downloaded archive exceeds limit (%d bytes)", limit)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return "", nil, err
	}
	return tmpPath, func() { _ = os.Remove(tmpPath) }, nil
}

func (c *CatalogClient) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return &http.Client{Timeout: 30 * time.Second}
}

// downloadHTTPClient avoids imposing a short whole-body Timeout on archive downloads while
// refusing HTTPS -> HTTP downgrade redirects.
func (c *CatalogClient) downloadHTTPClient() *http.Client {
	base := c.httpClient()
	cp := *base
	cp.Timeout = 0
	origRedirect := base.CheckRedirect
	cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("plugin: stopped after 10 redirects")
		}
		if len(via) > 0 && via[0].URL != nil && strings.EqualFold(via[0].URL.Scheme, "https") && !strings.EqualFold(req.URL.Scheme, "https") {
			return fmt.Errorf("plugin: refusing HTTPS to %s redirect to %s", req.URL.Scheme, req.URL.Host)
		}
		if origRedirect != nil {
			return origRedirect(req, via)
		}
		return nil
	}
	return &cp
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return h == "localhost" || h == "127.0.0.1" || h == "::1"
}
