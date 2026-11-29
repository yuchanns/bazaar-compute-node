package upgrade

import (
	"archive/tar"
	"archive/zip"
	"cmp"
	"compress/gzip"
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
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	DefaultRepo        = "yuchanns/bazaar-compute-node"
	DefaultModulePath  = "github.com/yuchanns/bazaar-compute-node/cmd/bcn"
	DefaultTagPrefix   = "cmd/bcn/"
	DefaultGoProxy     = "https://proxy.golang.org"
	DefaultReleaseBase = "https://github.com"
	DefaultGitHubAPI   = "https://api.github.com"
	maxArchiveBytes    = 256 << 20 // 256 MiB safety cap
	maxBinaryBytes     = 256 << 20
	maxReleasePages    = 20
)

var (
	semverTagRe     = regexp.MustCompile(`^v?\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)
	pseudoVersionRe = regexp.MustCompile(`(?:[-.]0\.|-)\d{14}-[0-9a-f]{12}$`)
)

var (
	ErrChecksumMissing  = errors.New("upgrade: release checksum not found (refusing unverified download)")
	ErrChecksumMismatch = errors.New("upgrade: archive SHA-256 mismatch")
	ErrAssetNotFound    = errors.New("upgrade: no release archive found for current platform")
)

// ReleaseInfo describes a discovered host release asset.
type ReleaseInfo struct {
	Version     string `json:"version"`
	TagName     string `json:"tagName"`
	AssetName   string `json:"assetName"`
	DownloadURL string `json:"downloadUrl"`
	SHA256      string `json:"sha256"`
}

// Options controls check and upgrade execution.
type Options struct {
	CurrentVersion      string
	Repo                string
	ModulePath          string // Go module path for GOPROXY discovery (defaults to DefaultModulePath for DefaultRepo, else github.com/<Repo>)
	TagPrefix           string // optional Git tag prefix for submodule releases (e.g. "cmd/bcn/"); inferred from ModulePath when omitted
	GoProxy             string // GOPROXY list (defaults to $GOPROXY or https://proxy.golang.org)
	ReleaseDownloadBase string // direct release download base (defaults to https://github.com)
	GitHubAPIBase       string // optional explicit GitHub Releases API base (used when set or when GOPROXY=off)
	IncludePrerelease   bool   // include prerelease tags (auto-enabled when CurrentVersion is a prerelease)
	TargetTag           string // empty = latest release
	LocalFile           string // optional local archive or raw binary path
	ExpectedSHA256      string // optional explicit SHA-256 for LocalFile
	TargetPath          string // executable path to replace (defaults to BCN_BINARY_PATH or os.Executable)
	GOOS                string
	GOARCH              string
	SkipVerify          bool // skip running `<staged> version` (useful for cross-arch tests)
	HTTPClient          *http.Client
}

// Result summarizes an upgrade or version check.
type Result struct {
	CurrentVersion string      `json:"currentVersion"`
	LatestVersion  string      `json:"latestVersion"`
	UpToDate       bool        `json:"upToDate"`
	Applied        bool        `json:"applied"`
	TargetPath     string      `json:"targetPath,omitempty"`
	Release        ReleaseInfo `json:"release"`
}

// Check queries GitHub Releases for the latest (or requested) host release matching OS/arch.
func Check(ctx context.Context, opts Options) (*Result, error) {
	opts = opts.withDefaults()
	rel, err := resolveRelease(ctx, opts)
	if err != nil {
		return nil, err
	}
	upToDate := CompareVersions(opts.CurrentVersion, rel.Version) >= 0 && opts.TargetTag == ""
	return &Result{
		CurrentVersion: opts.CurrentVersion,
		LatestVersion:  rel.Version,
		UpToDate:       upToDate,
		Release:        rel,
	}, nil
}

// Apply downloads (or reads LocalFile), verifies SHA-256, extracts the single bcn binary,
// runs a smoke check, and atomically replaces TargetPath.
func Apply(ctx context.Context, opts Options) (*Result, error) {
	opts = opts.withDefaults()

	targetPath := strings.TrimSpace(opts.TargetPath)
	if targetPath == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("upgrade: resolve current executable: %w", err)
		}
		if resolved, err := filepath.EvalSymlinks(exe); err == nil {
			exe = resolved
		}
		// When running under the Windows system service wrapper, os.Executable() points to the
		// ephemeral bcn.running.exe copy while BCN_BINARY_PATH holds the real installed binary path.
		if strings.HasPrefix(strings.ToLower(filepath.Base(exe)), "bcn.running") {
			if realBin := strings.TrimSpace(os.Getenv("BCN_BINARY_PATH")); realBin != "" {
				exe = realBin
			}
		}
		targetPath = exe
	}
	if strings.HasPrefix(strings.ToLower(filepath.Base(targetPath)), "bcn.running") {
		return nil, fmt.Errorf("upgrade: refusing to overwrite ephemeral runtime copy %q; pass --target pointing to the installed bcn binary", targetPath)
	}

	var srcPath string
	var cleanupSrc func()
	var res Result
	res.CurrentVersion = opts.CurrentVersion
	res.TargetPath = targetPath

	if opts.LocalFile != "" {
		srcPath = opts.LocalFile
		cleanupSrc = func() {}
		if opts.ExpectedSHA256 != "" {
			got, err := fileSHA256(srcPath)
			if err != nil {
				return nil, err
			}
			if !strings.EqualFold(got, strings.TrimSpace(opts.ExpectedSHA256)) {
				return nil, fmt.Errorf("%w: got %s, want %s", ErrChecksumMismatch, got, opts.ExpectedSHA256)
			}
		}
		localVer := ""
		if strings.TrimSpace(opts.TargetTag) != "" {
			_, localVer = formatGitTag(opts.TagPrefix, opts.TargetTag)
		}
		res.Release = ReleaseInfo{
			Version:   localVer,
			AssetName: filepath.Base(srcPath),
			SHA256:    opts.ExpectedSHA256,
		}
		res.LatestVersion = res.Release.Version
	} else {
		rel, err := resolveRelease(ctx, opts)
		if err != nil {
			return nil, err
		}
		res.Release = rel
		res.LatestVersion = rel.Version
		if opts.TargetTag == "" && CompareVersions(opts.CurrentVersion, rel.Version) >= 0 {
			res.UpToDate = true
			return &res, nil
		}
		if rel.SHA256 == "" {
			return nil, fmt.Errorf("%w for %s", ErrChecksumMissing, rel.AssetName)
		}
		dlPath, dlCleanup, gotSHA, err := downloadAsset(ctx, opts.httpClient(), rel.DownloadURL, rel.AssetName)
		if err != nil {
			return nil, err
		}
		srcPath = dlPath
		cleanupSrc = dlCleanup
		if !strings.EqualFold(gotSHA, rel.SHA256) {
			cleanupSrc()
			return nil, fmt.Errorf("%w: got %s, want %s", ErrChecksumMismatch, gotSHA, rel.SHA256)
		}
	}
	defer cleanupSrc()

	// Stage the extracted executable inside TargetPath's directory so rename is atomic on the same filesystem.
	targetDir := filepath.Dir(targetPath)
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return nil, fmt.Errorf("upgrade: create target dir: %w", err)
	}
	stagedPath, err := extractOrCopyBinary(srcPath, targetDir, opts.GOOS)
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(stagedPath)
		}
	}()

	if !opts.SkipVerify && opts.GOOS == runtime.GOOS && opts.GOARCH == runtime.GOARCH {
		detectedVer, err := verifyStagedBinary(ctx, stagedPath)
		if err != nil {
			return nil, err
		}
		if res.LatestVersion == "" && detectedVer != "" {
			res.LatestVersion = detectedVer
		}
	}

	if err := replaceBinary(stagedPath, targetPath); err != nil {
		return nil, fmt.Errorf("upgrade: atomic binary swap: %w", err)
	}
	committed = true
	res.Applied = true
	return &res, nil
}

// ExpectedAssetName returns the canonical release archive filename for goos/goarch.
func ExpectedAssetName(goos, goarch string) string {
	ext := ".tar.gz"
	if goos == "windows" {
		ext = ".zip"
	}
	return fmt.Sprintf("bcn_%s_%s%s", goos, goarch, ext)
}

func (o Options) withDefaults() Options {
	if o.Repo == "" {
		o.Repo = DefaultRepo
	}
	if o.ModulePath == "" {
		if o.Repo == DefaultRepo {
			o.ModulePath = DefaultModulePath
		} else {
			o.ModulePath = "github.com/" + strings.TrimPrefix(o.Repo, "/")
		}
	}
	if o.TagPrefix == "" {
		repoPrefix := "github.com/" + strings.TrimPrefix(o.Repo, "/") + "/"
		if sub, ok := strings.CutPrefix(o.ModulePath, repoPrefix); ok {
			sub = strings.Trim(sub, "/")
			if sub != "" {
				o.TagPrefix = sub + "/"
			}
		}
	} else {
		o.TagPrefix = strings.Trim(o.TagPrefix, "/")
		if o.TagPrefix != "" {
			o.TagPrefix += "/"
		}
	}
	if o.ReleaseDownloadBase == "" {
		o.ReleaseDownloadBase = DefaultReleaseBase
	}
	if o.GOOS == "" {
		o.GOOS = runtime.GOOS
	}
	if o.GOARCH == "" {
		o.GOARCH = runtime.GOARCH
	}
	if !o.IncludePrerelease && parseSemver(o.CurrentVersion).pre != "" {
		o.IncludePrerelease = true
	}
	return o
}

func (o Options) httpClient() *http.Client {
	if o.HTTPClient != nil {
		return o.HTTPClient
	}
	return &http.Client{Timeout: 60 * time.Second}
}

type githubReleaseResp struct {
	TagName    string `json:"tag_name"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
	Assets     []struct {
		Name               string `json:"name"`
		BrowserDownloadURL string `json:"browser_download_url"`
		Digest             string `json:"digest"`
	} `json:"assets"`
}

func resolveRelease(ctx context.Context, opts Options) (ReleaseInfo, error) {
	// Explicit GitHubAPIBase takes precedence (backwards-compatible for tests & explicit API overrides).
	if strings.TrimSpace(opts.GitHubAPIBase) != "" {
		return resolveReleaseViaGitHubAPI(ctx, opts)
	}

	// Explicit TargetTag downloads directly from GitHub Releases without touching api.github.com.
	if strings.TrimSpace(opts.TargetTag) != "" {
		return resolveDirectRelease(ctx, opts, opts.TargetTag)
	}

	// Default zero-quota discovery: resolve latest tag via GOPROXY, then fetch SHA256SUMS + archive directly.
	rawProxy := strings.TrimSpace(opts.GoProxy)
	if rawProxy == "" {
		if envProxy := strings.TrimSpace(os.Getenv("GOPROXY")); envProxy != "" {
			rawProxy = envProxy
		} else {
			rawProxy = DefaultGoProxy
		}
	}
	proxies := parseGoProxyList(rawProxy)
	if len(proxies) == 0 {
		// GOPROXY explicitly set to "off" or "direct" -> fall back to GitHub Releases API.
		opts.GitHubAPIBase = DefaultGitHubAPI
		return resolveReleaseViaGitHubAPI(ctx, opts)
	}

	tag, err := resolveLatestTagViaGoProxy(ctx, opts, proxies)
	if err != nil {
		return ReleaseInfo{}, err
	}
	return resolveDirectRelease(ctx, opts, tag)
}

func parseGoProxyList(raw string) []string {
	var out []string
	fields := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '|'
	})
	for _, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		lower := strings.ToLower(f)
		if lower == "off" {
			break
		}
		if lower == "direct" {
			continue
		}
		if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
			out = append(out, strings.TrimRight(f, "/"))
		}
	}
	return out
}

// encodeModulePath encodes a Go module path per the GOPROXY protocol (uppercase letters X -> !x).
func encodeModulePath(modPath string) string {
	var b strings.Builder
	b.Grow(len(modPath))
	for _, r := range modPath {
		if r >= 'A' && r <= 'Z' {
			b.WriteByte('!')
			b.WriteRune(unicode.ToLower(r))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// IsReleaseTag reports whether v is a valid semantic version tag (excluding Go pseudo-versions).
func IsReleaseTag(v string) bool {
	v = strings.TrimSpace(v)
	if !semverTagRe.MatchString(v) {
		return false
	}
	return !pseudoVersionRe.MatchString(v)
}

func resolveLatestTagViaGoProxy(ctx context.Context, opts Options, proxies []string) (string, error) {
	escapedMod := encodeModulePath(opts.ModulePath)
	hc := opts.httpClient()
	var lastErr error

	for _, proxyBase := range proxies {
		if opts.IncludePrerelease {
			tag, err := queryGoProxyVersionList(ctx, hc, proxyBase, escapedMod)
			if err == nil && tag != "" {
				return tag, nil
			}
			if err != nil {
				lastErr = err
			}
		}
		tag, err := queryGoProxyLatest(ctx, hc, proxyBase, escapedMod)
		if err == nil && tag != "" {
			return tag, nil
		}
		if err != nil {
			lastErr = err
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no release versions published on GOPROXY")
	}
	return "", fmt.Errorf("upgrade: query GOPROXY for %s: %w", opts.ModulePath, lastErr)
}

func queryGoProxyLatest(ctx context.Context, hc *http.Client, proxyBase, escapedMod string) (string, error) {
	endpoint := fmt.Sprintf("%s/%s/@latest", proxyBase, escapedMod)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "bazaar-compute-node")
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET %s returned HTTP %d", endpoint, resp.StatusCode)
	}
	var payload struct {
		Version string `json:"Version"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256<<10)).Decode(&payload); err != nil {
		return "", fmt.Errorf("decode %s: %w", endpoint, err)
	}
	ver := strings.TrimSpace(payload.Version)
	if !IsReleaseTag(ver) {
		return "", fmt.Errorf("GOPROXY @latest returned non-release version %q", ver)
	}
	if !strings.HasPrefix(ver, "v") {
		ver = "v" + ver
	}
	return ver, nil
}

func queryGoProxyVersionList(ctx context.Context, hc *http.Client, proxyBase, escapedMod string) (string, error) {
	endpoint := fmt.Sprintf("%s/%s/@v/list", proxyBase, escapedMod)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "bazaar-compute-node")
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET %s returned HTTP %d", endpoint, resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	best := ""
	for line := range strings.SplitSeq(string(raw), "\n") {
		cand := strings.TrimSpace(line)
		if !IsReleaseTag(cand) {
			continue
		}
		if best == "" || CompareVersions(cand, best) > 0 {
			best = cand
		}
	}
	if best == "" {
		return "", errors.New("empty release version list")
	}
	if !strings.HasPrefix(best, "v") {
		best = "v" + best
	}
	return best, nil
}

func formatGitTag(tagPrefix, raw string) (gitTag, version string) {
	s := strings.TrimSpace(raw)
	if tagPrefix != "" {
		s = strings.TrimPrefix(s, tagPrefix)
	}
	version = strings.TrimPrefix(s, "v")
	if version == "" {
		return "", ""
	}
	return tagPrefix + "v" + version, version
}

func parseGitTagVersion(tagPrefix, gitTag string) (string, bool) {
	s := strings.TrimSpace(gitTag)
	if tagPrefix != "" {
		rest, ok := strings.CutPrefix(s, tagPrefix)
		if !ok {
			return "", false
		}
		s = rest
	}
	if !IsReleaseTag(s) {
		return "", false
	}
	return strings.TrimPrefix(s, "v"), true
}

func resolveDirectRelease(ctx context.Context, opts Options, verOrTag string) (ReleaseInfo, error) {
	gitTag, version := formatGitTag(opts.TagPrefix, verOrTag)
	if gitTag == "" {
		return ReleaseInfo{}, fmt.Errorf("upgrade: invalid target version %q", verOrTag)
	}
	wantAsset := ExpectedAssetName(opts.GOOS, opts.GOARCH)
	base := strings.TrimRight(opts.ReleaseDownloadBase, "/")
	escTag := url.PathEscape(gitTag)
	dlURL := fmt.Sprintf("%s/%s/releases/download/%s/%s", base, opts.Repo, escTag, url.PathEscape(wantAsset))
	sumsURL := fmt.Sprintf("%s/%s/releases/download/%s/SHA256SUMS", base, opts.Repo, escTag)
	exactSHAURL := fmt.Sprintf("%s/%s/releases/download/%s/%s.sha256", base, opts.Repo, escTag, url.PathEscape(wantAsset))

	var shaDigest string
	if d, err := fetchChecksum(ctx, opts.httpClient(), sumsURL, wantAsset, false); err == nil {
		shaDigest = d
	} else if d2, err2 := fetchChecksum(ctx, opts.httpClient(), exactSHAURL, wantAsset, true); err2 == nil {
		shaDigest = d2
	} else {
		return ReleaseInfo{}, fmt.Errorf("%w: release %s checksum unavailable (%v)", ErrChecksumMissing, gitTag, err)
	}

	return ReleaseInfo{
		Version:     version,
		TagName:     gitTag,
		AssetName:   wantAsset,
		DownloadURL: dlURL,
		SHA256:      shaDigest,
	}, nil
}

func resolveReleaseViaGitHubAPI(ctx context.Context, opts Options) (ReleaseInfo, error) {
	base := strings.TrimRight(opts.GitHubAPIBase, "/")
	listMode := false
	endpoint := fmt.Sprintf("%s/repos/%s/releases/latest", base, opts.Repo)
	if opts.TargetTag != "" {
		gitTag, _ := formatGitTag(opts.TagPrefix, opts.TargetTag)
		if gitTag == "" {
			return ReleaseInfo{}, fmt.Errorf("upgrade: invalid target version %q", opts.TargetTag)
		}
		endpoint = fmt.Sprintf("%s/repos/%s/releases/tags/%s", base, opts.Repo, url.PathEscape(gitTag))
	} else if opts.IncludePrerelease || opts.TagPrefix != "" {
		listMode = true
		endpoint = fmt.Sprintf("%s/repos/%s/releases?per_page=100", base, opts.Repo)
	}

	var rel githubReleaseResp
	var relVer string
	if listMode {
		found := false
		nextURL := endpoint
		for page := 0; page < maxReleasePages && nextURL != ""; page++ {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, nextURL, nil)
			if err != nil {
				return ReleaseInfo{}, err
			}
			req.Header.Set("Accept", "application/vnd.github+json")
			req.Header.Set("User-Agent", "bazaar-compute-node")

			resp, err := opts.httpClient().Do(req)
			if err != nil {
				return ReleaseInfo{}, fmt.Errorf("upgrade: query release %s: %w", nextURL, err)
			}
			if resp.StatusCode != http.StatusOK {
				_ = resp.Body.Close()
				return ReleaseInfo{}, fmt.Errorf("upgrade: release query returned HTTP %d", resp.StatusCode)
			}
			var list []githubReleaseResp
			decErr := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&list)
			linkHeader := resp.Header.Get("Link")
			_ = resp.Body.Close()
			if decErr != nil {
				return ReleaseInfo{}, fmt.Errorf("upgrade: decode release list: %w", decErr)
			}
			for _, item := range list {
				if item.Draft {
					continue
				}
				ver, ok := parseGitTagVersion(opts.TagPrefix, item.TagName)
				if !ok {
					continue
				}
				if !opts.IncludePrerelease && (item.Prerelease || parseSemver(ver).pre != "") {
					continue
				}
				if !found || CompareVersions(ver, relVer) > 0 {
					rel = item
					relVer = ver
					found = true
				}
			}
			nextURL = parseNextLink(nextURL, linkHeader)
		}
		if !found {
			return ReleaseInfo{}, fmt.Errorf("%w: no eligible releases returned by %s", ErrAssetNotFound, endpoint)
		}
	} else {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return ReleaseInfo{}, err
		}
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("User-Agent", "bazaar-compute-node")

		resp, err := opts.httpClient().Do(req)
		if err != nil {
			return ReleaseInfo{}, fmt.Errorf("upgrade: query release %s: %w", endpoint, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return ReleaseInfo{}, fmt.Errorf("upgrade: release query returned HTTP %d", resp.StatusCode)
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&rel); err != nil {
			return ReleaseInfo{}, fmt.Errorf("upgrade: decode release metadata: %w", err)
		}
		if ver, ok := parseGitTagVersion(opts.TagPrefix, rel.TagName); ok {
			relVer = ver
		} else {
			_, relVer = formatGitTag(opts.TagPrefix, rel.TagName)
		}
	}

	wantAsset := ExpectedAssetName(opts.GOOS, opts.GOARCH)
	var downloadURL, shaDigest, exactSHAURL, sumsURL string
	for _, a := range rel.Assets {
		if a.Name == wantAsset {
			downloadURL = a.BrowserDownloadURL
			if after, ok := strings.CutPrefix(a.Digest, "sha256:"); ok {
				shaDigest = after
			} else {
				shaDigest = ""
			}
		}
		switch a.Name {
		case wantAsset + ".sha256":
			exactSHAURL = a.BrowserDownloadURL
		case "SHA256SUMS":
			sumsURL = a.BrowserDownloadURL
		}
	}
	if downloadURL == "" {
		return ReleaseInfo{}, fmt.Errorf("%w: expected %s in release %s", ErrAssetNotFound, wantAsset, rel.TagName)
	}
	if shaDigest == "" {
		if exactSHAURL != "" {
			if d, err := fetchChecksum(ctx, opts.httpClient(), exactSHAURL, wantAsset, true); err == nil {
				shaDigest = d
			}
		}
		if shaDigest == "" && sumsURL != "" {
			if d, err := fetchChecksum(ctx, opts.httpClient(), sumsURL, wantAsset, false); err == nil {
				shaDigest = d
			}
		}
	}
	return ReleaseInfo{
		Version:     relVer,
		TagName:     rel.TagName,
		AssetName:   wantAsset,
		DownloadURL: downloadURL,
		SHA256:      shaDigest,
	}, nil
}

func parseNextLink(currentURL, linkHeader string) string {
	if strings.TrimSpace(linkHeader) == "" {
		return ""
	}
	baseURL, err := url.Parse(currentURL)
	if err != nil {
		return ""
	}
	for part := range strings.SplitSeq(linkHeader, ",") {
		sections := strings.Split(strings.TrimSpace(part), ";")
		if len(sections) < 2 {
			continue
		}
		rawLink := strings.TrimSpace(sections[0])
		if !strings.HasPrefix(rawLink, "<") || !strings.HasSuffix(rawLink, ">") {
			continue
		}
		isNext := false
		for _, param := range sections[1:] {
			k, v, ok := strings.Cut(strings.TrimSpace(param), "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "rel") && strings.EqualFold(strings.Trim(strings.TrimSpace(v), `"`), "next") {
				isNext = true
				break
			}
		}
		if !isNext {
			continue
		}
		nextParsed, err := baseURL.Parse(strings.TrimSpace(rawLink[1 : len(rawLink)-1]))
		if err != nil || !strings.EqualFold(nextParsed.Scheme, baseURL.Scheme) || !strings.EqualFold(nextParsed.Host, baseURL.Host) {
			return ""
		}
		return nextParsed.String()
	}
	return ""
}

func fetchChecksum(ctx context.Context, hc *http.Client, sumsURL, assetName string, allowBareHash bool) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sumsURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "bazaar-compute-node")
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 128<<10))
	if err != nil {
		return "", err
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		fields := strings.Fields(line)
		if allowBareHash && len(fields) == 1 && isValidSHA256Hex(fields[0]) {
			return strings.ToLower(fields[0]), nil
		}
		if len(fields) >= 2 && isValidSHA256Hex(fields[0]) {
			name := filepath.Base(strings.TrimPrefix(fields[1], "*"))
			if name == assetName {
				return strings.ToLower(fields[0]), nil
			}
		}
	}
	return "", ErrChecksumMissing
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func downloadAsset(ctx context.Context, hc *http.Client, dlURL, assetName string) (string, func(), string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
	if err != nil {
		return "", nil, "", err
	}
	req.Header.Set("User-Agent", "bazaar-compute-node")
	dlClient := *hc
	dlClient.Timeout = 0 // Avoid aborting slow binary downloads on a short whole-body timeout.
	resp, err := dlClient.Do(req)
	if err != nil {
		return "", nil, "", fmt.Errorf("upgrade: download %s: %w", dlURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", nil, "", fmt.Errorf("upgrade: download returned HTTP %d", resp.StatusCode)
	}

	ext := ".bin"
	lowerName := strings.ToLower(assetName)
	switch {
	case strings.HasSuffix(lowerName, ".tar.gz"):
		ext = ".tar.gz"
	case strings.HasSuffix(lowerName, ".tgz"):
		ext = ".tgz"
	case strings.HasSuffix(lowerName, ".zip"):
		ext = ".zip"
	}
	tmp, err := os.CreateTemp("", "bcn-dl-*"+ext)
	if err != nil {
		return "", nil, "", err
	}
	tmpPath := tmp.Name()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(resp.Body, maxArchiveBytes+1))
	closeErr := tmp.Close()
	if err != nil {
		_ = os.Remove(tmpPath)
		return "", nil, "", err
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return "", nil, "", closeErr
	}
	if n > maxArchiveBytes {
		_ = os.Remove(tmpPath)
		return "", nil, "", fmt.Errorf("upgrade: downloaded archive exceeds %d byte limit", maxArchiveBytes)
	}
	return tmpPath, func() { _ = os.Remove(tmpPath) }, hex.EncodeToString(h.Sum(nil)), nil
}

func extractOrCopyBinary(srcPath, targetDir, goos string) (string, error) {
	wantBin := "bcn"
	if goos == "windows" {
		wantBin = "bcn.exe"
	}

	tmp, err := os.CreateTemp(targetDir, ".bcn-upgrade-*")
	if err != nil {
		return "", fmt.Errorf("upgrade: create staging file: %w", err)
	}
	stagedPath := tmp.Name()
	cleanup := func() {
		tmp.Close()
		_ = os.Remove(stagedPath)
	}

	lower := strings.ToLower(srcPath)
	switch {
	case strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz"):
		f, err := os.Open(srcPath)
		if err != nil {
			cleanup()
			return "", err
		}
		defer f.Close()
		gz, err := gzip.NewReader(f)
		if err != nil {
			cleanup()
			return "", fmt.Errorf("upgrade: open gzip archive: %w", err)
		}
		defer gz.Close()
		tr := tar.NewReader(gz)
		found := false
		for {
			hdr, err := tr.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				cleanup()
				return "", fmt.Errorf("upgrade: read tar archive: %w", err)
			}
			if hdr.Typeflag != tar.TypeReg {
				continue
			}
			if filepath.Base(hdr.Name) == wantBin {
				n, err := io.Copy(tmp, io.LimitReader(tr, maxBinaryBytes+1))
				if err != nil {
					cleanup()
					return "", err
				}
				if n > maxBinaryBytes {
					cleanup()
					return "", errors.New("upgrade: extracted binary exceeds size limit")
				}
				found = true
				break
			}
		}
		if !found {
			cleanup()
			return "", fmt.Errorf("upgrade: archive %s does not contain %s", filepath.Base(srcPath), wantBin)
		}
	case strings.HasSuffix(lower, ".zip"):
		zr, err := zip.OpenReader(srcPath)
		if err != nil {
			cleanup()
			return "", fmt.Errorf("upgrade: open zip archive: %w", err)
		}
		defer zr.Close()
		found := false
		for _, f := range zr.File {
			if f.FileInfo().IsDir() || !f.Mode().IsRegular() {
				continue
			}
			if filepath.Base(f.Name) == wantBin {
				rc, err := f.Open()
				if err != nil {
					cleanup()
					return "", err
				}
				n, err := io.Copy(tmp, io.LimitReader(rc, maxBinaryBytes+1))
				_ = rc.Close()
				if err != nil {
					cleanup()
					return "", err
				}
				if n > maxBinaryBytes {
					cleanup()
					return "", errors.New("upgrade: extracted binary exceeds size limit")
				}
				found = true
				break
			}
		}
		if !found {
			cleanup()
			return "", fmt.Errorf("upgrade: archive %s does not contain %s", filepath.Base(srcPath), wantBin)
		}
	default:
		f, err := os.Open(srcPath)
		if err != nil {
			cleanup()
			return "", err
		}
		defer f.Close()
		n, err := io.Copy(tmp, io.LimitReader(f, maxBinaryBytes+1))
		if err != nil {
			cleanup()
			return "", err
		}
		if n > maxBinaryBytes {
			cleanup()
			return "", errors.New("upgrade: binary exceeds size limit")
		}
	}

	if err := tmp.Chmod(0o755); err != nil {
		cleanup()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(stagedPath)
		return "", err
	}
	return stagedPath, nil
}

func verifyStagedBinary(ctx context.Context, stagedPath string) (string, error) {
	vctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(vctx, stagedPath, "version").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("upgrade: staged binary smoke test failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	text := strings.TrimSpace(string(out))
	if !strings.Contains(strings.ToLower(text), "bcn") {
		return "", fmt.Errorf("upgrade: staged binary returned unexpected version output: %q", text)
	}
	fields := strings.Fields(text)
	if len(fields) >= 2 {
		return strings.TrimPrefix(fields[1], "v"), nil
	}
	return "", nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// CompareVersions compares two semver strings (ignoring leading "v"), returning -1, 0, or 1.
func CompareVersions(a, b string) int {
	pa := parseSemver(a)
	pb := parseSemver(b)
	for i := range 3 {
		if c := cmp.Compare(pa.nums[i], pb.nums[i]); c != 0 {
			return c
		}
	}
	switch {
	case pa.pre == "" && pb.pre == "":
		return 0
	case pa.pre == "":
		return 1 // release > prerelease
	case pb.pre == "":
		return -1
	default:
		return comparePrerelease(pa.pre, pb.pre)
	}
}

func comparePrerelease(a, b string) int {
	ap := strings.Split(a, ".")
	bp := strings.Split(b, ".")
	for i := range min(len(bp), len(ap)) {
		if ap[i] == bp[i] {
			continue
		}
		ai, aErr := strconv.Atoi(ap[i])
		bi, bErr := strconv.Atoi(bp[i])
		switch {
		case aErr == nil && bErr == nil:
			return cmp.Compare(ai, bi)
		case aErr == nil:
			return -1 // numeric identifiers always have lower precedence than non-numeric (SemVer 2.0.0 §11.4.3)
		case bErr == nil:
			return 1
		default:
			return strings.Compare(ap[i], bp[i])
		}
	}
	return cmp.Compare(len(ap), len(bp))
}

type semver struct {
	nums [3]int
	pre  string
}

func parseSemver(raw string) semver {
	s := strings.TrimPrefix(strings.TrimSpace(raw), "v")
	if plus := strings.IndexByte(s, '+'); plus >= 0 {
		s = s[:plus]
	}
	var sv semver
	if dash := strings.IndexByte(s, '-'); dash >= 0 {
		sv.pre = s[dash+1:]
		s = s[:dash]
	}
	parts := strings.Split(s, ".")
	for i := range min(3, len(parts)) {
		sv.nums[i], _ = strconv.Atoi(parts[i])
	}
	return sv
}
