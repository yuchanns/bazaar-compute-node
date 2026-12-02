// Package upgrade discovers published cmd/bcn/v* releases on GitHub, verifies
// SHA256SUMS, and streams an atomic in-place binary replacement for cmd/bcn.
package upgrade

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"golang.org/x/mod/semver"
)

const (
	DefaultRepo = "yuchanns/bazaar-compute-node"
	DefaultAPI  = "https://api.github.com"
	TagPrefix   = "cmd/bcn/v"

	checksumAssetName = "SHA256SUMS"
	maxChecksumsBytes = 64 << 10  // 64 KiB
	maxArchiveBytes   = 256 << 20 // 256 MiB
	maxBinaryBytes    = 256 << 20 // 256 MiB
	installTimeout    = 10 * time.Minute
	checkTimeout      = 30 * time.Second
)

var strictVersionPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.(0|[1-9][0-9]*))?$`)

// CheckResult describes the outcome of checking published cmd/bcn releases.
type CheckResult struct {
	Current   string
	Latest    string
	AssetName string
	UpToDate  bool
}

// InstallResult describes the outcome of installing a cmd/bcn release.
type InstallResult struct {
	Current    string
	Installed  string
	TargetPath string
	UpToDate   bool
}

// CleanupOldExecutable removes leftover <exe>.old or <exe>.*.old files from a
// prior Windows self-upgrade. Safe to call on every startup.
func CleanupOldExecutable() {
	if runtime.GOOS != "windows" {
		return
	}
	exe, err := os.Executable()
	if err != nil {
		return
	}
	cleanupOldBinaries(exe)
	if resolved, err := filepath.EvalSymlinks(exe); err == nil && resolved != exe {
		cleanupOldBinaries(resolved)
	}
}

func cleanupOldBinaries(targetPath string) {
	_ = os.Chmod(targetPath+".old", 0o600)
	_ = os.Remove(targetPath + ".old")
	dir := filepath.Dir(targetPath)
	base := filepath.Base(targetPath)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	prefix := strings.ToLower(base + ".")
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		lower := strings.ToLower(entry.Name())
		if strings.HasPrefix(lower, prefix) && strings.HasSuffix(lower, ".old") {
			p := filepath.Join(dir, entry.Name())
			_ = os.Chmod(p, 0o600)
			_ = os.Remove(p)
		}
	}
}

// AssetName returns the GitHub release asset filename for goos/goarch.
func AssetName(goos, goarch string) string {
	if goos == "windows" {
		return fmt.Sprintf("bcn_%s_%s.zip", goos, goarch)
	}
	return fmt.Sprintf("bcn_%s_%s.tar.gz", goos, goarch)
}

// BinaryName returns the executable filename inside a release archive for goos.
func BinaryName(goos string) string {
	if goos == "windows" {
		return "bcn.exe"
	}
	return "bcn"
}

// NormalizeVersion strips an optional cmd/bcn/v or v prefix from raw.
func NormalizeVersion(raw string) string {
	v := strings.TrimSpace(raw)
	v = strings.TrimPrefix(v, TagPrefix)
	v = strings.TrimPrefix(v, "v")
	return v
}

type githubAsset struct {
	Name string `json:"name"`
	URL  string `json:"browser_download_url"`
}

type githubRelease struct {
	Tag        string        `json:"tag_name"`
	Draft      bool          `json:"draft"`
	Prerelease bool          `json:"prerelease"`
	Assets     []githubAsset `json:"assets"`
}

func (r githubRelease) version() (string, bool) {
	v, ok := strings.CutPrefix(r.Tag, TagPrefix)
	if !ok || !strictVersionPattern.MatchString(v) {
		return "", false
	}
	return v, true
}

func (r githubRelease) assetURL(name string) (string, bool) {
	for _, a := range r.Assets {
		if a.Name == name && a.URL != "" {
			return a.URL, true
		}
	}
	return "", false
}

// Manager discovers cmd/bcn/v* releases and performs streaming in-place upgrades.
type Manager struct {
	Running           string
	Repo              string
	API               string
	Client            *http.Client
	GOOS              string
	GOARCH            string
	Executable        string
	IncludePrerelease bool
	Logger            *slog.Logger
}

func (m *Manager) repo() string {
	if m.Repo != "" {
		return m.Repo
	}
	return DefaultRepo
}

func (m *Manager) apiBase() string {
	if m.API != "" {
		return strings.TrimRight(m.API, "/")
	}
	return DefaultAPI
}

func (m *Manager) client() *http.Client {
	if m.Client != nil {
		return m.Client
	}
	return http.DefaultClient
}

func (m *Manager) platform() (string, string) {
	goos := m.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := m.GOARCH
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	return goos, goarch
}

func (m *Manager) logger() *slog.Logger {
	if m.Logger != nil {
		return m.Logger
	}
	return slog.Default()
}

func (m *Manager) targetExecutable() (string, error) {
	if m.Executable != "" {
		return m.Executable, nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("upgrade: resolve executable: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		return resolved, nil
	}
	return exe, nil
}

// Check queries GitHub releases for cmd/bcn/v* and reports whether a newer release
// exists for this platform. Pre-release running builds (or IncludePrerelease) include
// pre-releases; stable running builds only consider stable releases.
func (m *Manager) Check(ctx context.Context) (CheckResult, error) {
	running := NormalizeVersion(m.Running)
	validRunning := strictVersionPattern.MatchString(running)
	includePre := m.IncludePrerelease || (validRunning && semver.Prerelease("v"+running) != "")

	releases, err := m.listReleases(ctx)
	if err != nil {
		return CheckResult{}, err
	}
	goos, goarch := m.platform()
	assetName := AssetName(goos, goarch)
	best := ""
	for _, r := range releases {
		if r.Draft {
			continue
		}
		ver, ok := r.version()
		if !ok {
			continue
		}
		if (r.Prerelease || semver.Prerelease("v"+ver) != "") && !includePre {
			continue
		}
		if _, ok := r.assetURL(assetName); !ok {
			continue
		}
		if _, ok := r.assetURL(checksumAssetName); !ok {
			continue
		}
		if best == "" || semver.Compare("v"+ver, "v"+best) > 0 {
			best = ver
		}
	}
	current := m.Running
	if validRunning {
		current = running
	}
	if best == "" || (validRunning && semver.Compare("v"+best, "v"+running) <= 0) {
		return CheckResult{
			Current:   current,
			Latest:    best,
			AssetName: assetName,
			UpToDate:  true,
		}, nil
	}
	return CheckResult{
		Current:   current,
		Latest:    best,
		AssetName: assetName,
		UpToDate:  false,
	}, nil
}

// Watch checks for newer releases on startup and every interval until ctx is done,
// invoking onUpdate with the latest newer version (or "" when up to date).
// Development builds whose Running version is not a strict SemVer skip polling.
func (m *Manager) Watch(ctx context.Context, interval time.Duration, onUpdate func(latest string)) {
	if interval <= 0 || onUpdate == nil {
		return
	}
	if !strictVersionPattern.MatchString(NormalizeVersion(m.Running)) {
		return
	}
	runCheck := func() {
		checkCtx, cancel := context.WithTimeout(ctx, checkTimeout)
		res, err := m.Check(checkCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				m.logger().Debug("upgrade version check failed", "error", err)
			}
			return
		}
		if !res.UpToDate && res.Latest != "" {
			onUpdate(res.Latest)
			return
		}
		onUpdate("")
	}
	runCheck()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runCheck()
		}
	}
}

// Install downloads, SHA-256 verifies, streams extraction, and atomically replaces
// the target executable with targetVersion (or the latest release when empty).
func (m *Manager) Install(ctx context.Context, targetVersion string) (InstallResult, error) {
	installCtx, cancel := context.WithTimeout(ctx, installTimeout)
	defer cancel()

	target := NormalizeVersion(targetVersion)
	if target == "" {
		res, err := m.Check(installCtx)
		if err != nil {
			return InstallResult{}, err
		}
		if res.UpToDate || res.Latest == "" {
			return InstallResult{
				Current:   res.Current,
				Installed: res.Latest,
				UpToDate:  true,
			}, nil
		}
		target = res.Latest
	}
	if !strictVersionPattern.MatchString(target) {
		return InstallResult{}, fmt.Errorf("invalid release version: %q", targetVersion)
	}

	targetExe, err := m.targetExecutable()
	if err != nil {
		return InstallResult{}, err
	}
	goos, goarch := m.platform()
	assetName := AssetName(goos, goarch)
	binaryName := BinaryName(goos)

	rel, err := m.findRelease(installCtx, target)
	if err != nil {
		return InstallResult{}, err
	}
	assetURL, ok := rel.assetURL(assetName)
	if !ok {
		return InstallResult{}, fmt.Errorf("release %s%s has no asset %s", TagPrefix, target, assetName)
	}
	checksumsURL, ok := rel.assetURL(checksumAssetName)
	if !ok {
		return InstallResult{}, fmt.Errorf("release %s%s has no %s asset", TagPrefix, target, checksumAssetName)
	}

	expectedHash, err := m.fetchExpectedSHA256(installCtx, checksumsURL, assetName)
	if err != nil {
		return InstallResult{}, err
	}

	archiveFile, err := os.CreateTemp("", "bcn-upgrade-archive-*")
	if err != nil {
		return InstallResult{}, fmt.Errorf("create temp archive: %w", err)
	}
	archivePath := archiveFile.Name()
	defer os.Remove(archivePath)

	if err := m.downloadAndVerify(installCtx, assetURL, archiveFile, expectedHash); err != nil {
		_ = archiveFile.Close()
		return InstallResult{}, err
	}
	if err := archiveFile.Close(); err != nil {
		return InstallResult{}, err
	}

	destDir := filepath.Dir(targetExe)
	stagedPath, err := extractBinary(archivePath, goos, binaryName, destDir, filepath.Base(targetExe))
	if err != nil {
		return InstallResult{}, err
	}
	defer os.Remove(stagedPath)

	if err := replaceExecutable(stagedPath, targetExe, goos); err != nil {
		return InstallResult{}, err
	}
	return InstallResult{
		Current:    m.Running,
		Installed:  target,
		TargetPath: targetExe,
	}, nil
}

func (m *Manager) apiHost() string {
	u, err := url.Parse(m.apiBase())
	if err != nil {
		return ""
	}
	return u.Host
}

func (m *Manager) doGet(ctx context.Context, rawURL string, acceptJSON bool) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "bcn")
	if acceptJSON {
		req.Header.Set("Accept", "application/vnd.github+json")
	}
	if token := os.Getenv("GITHUB_TOKEN"); token != "" {
		if req.URL.Host == m.apiHost() {
			req.Header.Set("Authorization", "Bearer "+token)
		}
	}
	resp, err := m.client().Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("github: %s answered %d: %s", rawURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return resp, nil
}

func (m *Manager) listReleases(ctx context.Context) ([]githubRelease, error) {
	var all []githubRelease
	for page := 1; ; page++ {
		endpoint := fmt.Sprintf("%s/repos/%s/releases?per_page=100&page=%d", m.apiBase(), m.repo(), page)
		resp, err := m.doGet(ctx, endpoint, true)
		if err != nil {
			return nil, err
		}
		var batch []githubRelease
		err = json.UnmarshalRead(resp.Body, &batch)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		all = append(all, batch...)
		if len(batch) < 100 {
			break
		}
	}
	return all, nil
}

func (m *Manager) findRelease(ctx context.Context, target string) (githubRelease, error) {
	tag := TagPrefix + target
	endpoint := fmt.Sprintf("%s/repos/%s/releases/tags/%s", m.apiBase(), m.repo(), tag)
	resp, err := m.doGet(ctx, endpoint, true)
	if err == nil {
		var rel githubRelease
		decErr := json.UnmarshalRead(resp.Body, &rel)
		_ = resp.Body.Close()
		if decErr != nil {
			return githubRelease{}, decErr
		}
		if !rel.Draft {
			return rel, nil
		}
	}
	releases, listErr := m.listReleases(ctx)
	if listErr != nil {
		if err != nil {
			return githubRelease{}, err
		}
		return githubRelease{}, listErr
	}
	for _, r := range releases {
		if !r.Draft && r.Tag == tag {
			return r, nil
		}
	}
	return githubRelease{}, fmt.Errorf("release %s not found in %s", tag, m.repo())
}

func (m *Manager) fetchExpectedSHA256(ctx context.Context, checksumsURL, assetName string) ([]byte, error) {
	resp, err := m.doGet(ctx, checksumsURL, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxChecksumsBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxChecksumsBytes {
		return nil, errors.New("SHA256SUMS exceeds size limit")
	}
	return parseSHA256Sums(string(data), assetName)
}

func parseSHA256Sums(content, assetName string) ([]byte, error) {
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := strings.TrimPrefix(fields[1], "*")
		name = strings.TrimPrefix(name, "./")
		if name != assetName {
			continue
		}
		digest, err := hex.DecodeString(strings.ToLower(fields[0]))
		if err != nil || len(digest) != sha256.Size {
			return nil, fmt.Errorf("invalid SHA256SUMS digest for %s", assetName)
		}
		return digest, nil
	}
	return nil, fmt.Errorf("SHA256SUMS has no entry for %s", assetName)
}

func (m *Manager) downloadAndVerify(ctx context.Context, assetURL string, dst *os.File, expected []byte) error {
	resp, err := m.doGet(ctx, assetURL, false)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(resp.Body, maxArchiveBytes+1))
	if err != nil {
		return err
	}
	if n > maxArchiveBytes {
		return errors.New("release archive exceeds size limit")
	}
	got := h.Sum(nil)
	if subtle.ConstantTimeCompare(got, expected) != 1 {
		return fmt.Errorf("SHA256SUMS mismatch: got %x, want %x", got, expected)
	}
	return nil
}

func extractBinary(archivePath, goos, binaryName, destDir, baseName string) (string, error) {
	if goos == "windows" {
		return extractFromZip(archivePath, binaryName, destDir, baseName)
	}
	return extractFromTarGz(archivePath, binaryName, destDir, baseName)
}

func writeStagedBinary(r io.Reader, destDir, baseName string) (string, error) {
	staged, err := os.CreateTemp(destDir, "."+baseName+".new.*")
	if err != nil {
		return "", err
	}
	stagedPath := staged.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(stagedPath)
		}
	}()
	n, err := io.Copy(staged, io.LimitReader(r, maxBinaryBytes+1))
	if err != nil {
		_ = staged.Close()
		return "", err
	}
	if n == 0 {
		_ = staged.Close()
		return "", errors.New("release binary is empty")
	}
	if n > maxBinaryBytes {
		_ = staged.Close()
		return "", errors.New("release binary exceeds size limit")
	}
	if err := staged.Sync(); err != nil {
		_ = staged.Close()
		return "", err
	}
	if err := staged.Close(); err != nil {
		return "", err
	}
	cleanup = false
	return stagedPath, nil
}

func matchArchiveEntry(entryName, binaryName string) bool {
	cleaned := path.Clean(strings.ReplaceAll(entryName, `\`, "/"))
	return cleaned == binaryName
}

func extractFromTarGz(archivePath, binaryName, destDir, baseName string) (string, error) {
	f, err := os.Open(archivePath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return "", err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if matchArchiveEntry(hdr.Name, binaryName) {
			return writeStagedBinary(tr, destDir, baseName)
		}
	}
	return "", fmt.Errorf("release archive does not contain %s", binaryName)
}

func extractFromZip(archivePath, binaryName, destDir, baseName string) (string, error) {
	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return "", err
	}
	defer zr.Close()
	for _, f := range zr.File {
		if f.FileInfo().IsDir() || !f.Mode().IsRegular() {
			continue
		}
		if matchArchiveEntry(f.Name, binaryName) {
			rc, err := f.Open()
			if err != nil {
				return "", err
			}
			stagedPath, extractErr := writeStagedBinary(rc, destDir, baseName)
			_ = rc.Close()
			return stagedPath, extractErr
		}
	}
	return "", fmt.Errorf("release archive does not contain %s", binaryName)
}

func replaceExecutable(stagedPath, targetExe, goos string) error {
	if goos == "windows" {
		cleanupOldBinaries(targetExe)
		oldPath := fmt.Sprintf("%s.%d.%d.old", targetExe, os.Getpid(), time.Now().UnixNano())
		_ = os.Remove(oldPath)
		hadTarget := false
		if _, err := os.Stat(targetExe); err == nil {
			hadTarget = true
			_ = os.Chmod(targetExe, 0o600)
			if err := os.Rename(targetExe, oldPath); err != nil {
				return fmt.Errorf("rename current executable: %w", err)
			}
		}
		if err := os.Rename(stagedPath, targetExe); err != nil {
			if hadTarget {
				_ = os.Rename(oldPath, targetExe)
			}
			return fmt.Errorf("install replacement executable: %w", err)
		}
		_ = os.Remove(oldPath)
		return nil
	}
	mode := os.FileMode(0o755)
	if info, err := os.Stat(targetExe); err == nil {
		mode = info.Mode().Perm() | 0o700
	}
	if err := os.Chmod(stagedPath, mode); err != nil {
		return err
	}
	if err := os.Rename(stagedPath, targetExe); err != nil {
		return fmt.Errorf("replace executable: %w", err)
	}
	return nil
}
