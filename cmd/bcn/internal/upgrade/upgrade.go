// Package upgrade discovers published cmd/bcn/v* releases on GitHub, verifies
// SHA256SUMS, replaces the bcn executable in place, and serves the node IPC remote.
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
	"sync"
	"time"

	"golang.org/x/mod/semver"

	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

const (
	DefaultRepo = "yuchanns/bazaar-compute-node"
	DefaultAPI  = "https://api.github.com"
	TagPrefix   = "cmd/bcn/v"

	checksumAssetName = "SHA256SUMS"
	maxChecksumsBytes = 1 << 20   // 1 MiB
	maxArchiveBytes   = 256 << 20 // 256 MiB
	maxBinaryBytes    = 256 << 20 // 256 MiB
	installTimeout    = 10 * time.Minute
	checkTimeout      = 30 * time.Second
)

// ErrUnsupportedUpgrade indicates this process cannot replace its own binary while running.
var ErrUnsupportedUpgrade = errors.New("This node runs in the foreground and cannot upgrade automatically.")

var strictVersionPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.(0|[1-9][0-9]*))?$`)

// Foreground reports whether Windows runs this process outside the managed system service.
func Foreground() bool {
	return runtime.GOOS == "windows" && os.Getenv("BCN_SYSTEM_SERVICE") != "1"
}

// CleanupOldExecutable removes a leftover <exe>.old file from a prior Windows upgrade.
func CleanupOldExecutable() {
	if runtime.GOOS != "windows" {
		return
	}
	exe, err := os.Executable()
	if err != nil {
		return
	}
	removeOld := func(p string) {
		old := p + ".old"
		_ = os.Chmod(old, 0o600)
		_ = os.Remove(old)
	}
	removeOld(exe)
	if resolved, err := filepath.EvalSymlinks(exe); err == nil && resolved != exe {
		removeOld(resolved)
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

type installJob struct {
	version string
	done    chan struct{}
	err     error
}

// Manager tracks the running host version, checks GitHub releases, and performs in-place upgrades.
type Manager struct {
	Running         string
	Repo            string
	API             string
	Client          *http.Client
	GOOS            string
	GOARCH          string
	Executable      string
	ForegroundCheck func() bool
	Logger          *slog.Logger

	mu       sync.Mutex
	latest   string
	inFlight *installJob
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

func (m *Manager) isForeground() bool {
	if m.ForegroundCheck != nil {
		return m.ForegroundCheck()
	}
	return Foreground()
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

// Version returns the version this running process reports.
func (m *Manager) Version() string {
	return m.Running
}

// Available returns the latest newer release discovered by Check, or empty string if none.
func (m *Manager) Available() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.latest
}

// Check queries GitHub releases for cmd/bcn/v* and updates Available if a newer
// release exists for this platform. Pre-release running builds (e.g. 0.4.0-rc.1)
// include pre-releases; stable running builds only announce stable releases.
func (m *Manager) Check(ctx context.Context) (string, error) {
	running := strings.TrimPrefix(strings.TrimSpace(m.Running), "v")
	if !strictVersionPattern.MatchString(running) {
		m.mu.Lock()
		m.latest = ""
		m.mu.Unlock()
		return "", nil
	}
	includePre := semver.Prerelease("v"+running) != ""
	releases, err := m.listReleases(ctx)
	if err != nil {
		return "", err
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
		if semver.Compare("v"+ver, "v"+running) <= 0 {
			continue
		}
		if best == "" || semver.Compare("v"+ver, "v"+best) > 0 {
			best = ver
		}
	}
	m.mu.Lock()
	m.latest = best
	m.mu.Unlock()
	return best, nil
}

// Watch runs Check immediately and then once per interval until ctx is canceled.
func (m *Manager) Watch(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Hour
	}
	runCheck := func() {
		checkCtx, cancel := context.WithTimeout(ctx, checkTimeout)
		defer cancel()
		if _, err := m.Check(checkCtx); err != nil && ctx.Err() == nil {
			m.logger().Warn("node.upgrade.check_failed", "error", err)
		}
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

// Install downloads, SHA256SUMS-verifies, and swaps in targetVersion (or Available
// when targetVersion is empty). An in-flight install runs to completion even if the
// caller cancels its context, matching 0.3's shielded upgrade task.
func (m *Manager) Install(ctx context.Context, targetVersion string) (string, error) {
	target := strings.TrimPrefix(strings.TrimSpace(targetVersion), "v")
	if target == "" {
		target = m.Available()
	}
	if target == "" {
		return "", errors.New("no newer bcn release is available")
	}
	if !strictVersionPattern.MatchString(target) {
		return "", fmt.Errorf("invalid release version: %s", target)
	}
	if m.isForeground() {
		return "", ErrUnsupportedUpgrade
	}

	m.mu.Lock()
	if job := m.inFlight; job != nil {
		if job.version != target {
			other := job.version
			m.mu.Unlock()
			return "", fmt.Errorf("upgrade to %s is already in progress", other)
		}
		m.mu.Unlock()
		select {
		case <-job.done:
			return job.version, job.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	job := &installJob{version: target, done: make(chan struct{})}
	m.inFlight = job
	m.mu.Unlock()

	go func() {
		defer func() {
			m.mu.Lock()
			if m.inFlight == job {
				m.inFlight = nil
			}
			m.mu.Unlock()
			close(job.done)
		}()
		runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), installTimeout)
		defer cancel()
		m.logger().Info("node.upgrade", "phase", "started", "version", target)
		if err := m.apply(runCtx, target); err != nil {
			m.logger().Warn("node.upgrade", "phase", "failed", "version", target, "error", err)
			job.err = err
			return
		}
		m.logger().Info("node.upgrade", "phase", "installed", "version", target)
	}()

	select {
	case <-job.done:
		return job.version, job.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (m *Manager) apply(ctx context.Context, target string) error {
	targetExe, err := m.targetExecutable()
	if err != nil {
		return err
	}
	release, err := m.findRelease(ctx, target)
	if err != nil {
		return err
	}
	goos, goarch := m.platform()
	assetName := AssetName(goos, goarch)
	assetURL, ok := release.assetURL(assetName)
	if !ok {
		return fmt.Errorf("release %s does not include %s", release.Tag, assetName)
	}
	checksumsURL, ok := release.assetURL(checksumAssetName)
	if !ok {
		return fmt.Errorf("release %s does not include %s", release.Tag, checksumAssetName)
	}
	expectedHash, err := m.fetchExpectedSHA256(ctx, checksumsURL, assetName)
	if err != nil {
		return err
	}

	tmpArchive, err := os.CreateTemp("", "bcn-upgrade-archive-*")
	if err != nil {
		return err
	}
	archivePath := tmpArchive.Name()
	defer os.Remove(archivePath)
	if err := m.downloadAndVerify(ctx, assetURL, tmpArchive, expectedHash); err != nil {
		_ = tmpArchive.Close()
		return err
	}
	if err := tmpArchive.Close(); err != nil {
		return err
	}

	binaryName := BinaryName(goos)
	stagedPath, err := extractBinary(archivePath, goos, binaryName, filepath.Dir(targetExe), filepath.Base(targetExe))
	if err != nil {
		return err
	}
	defer os.Remove(stagedPath)

	return replaceExecutable(stagedPath, targetExe, goos)
}

// Handle serves the "node" IPC remote ("version", "available", "install").
func (m *Manager) Handle(ctx context.Context, r ipc.Request) (any, error) {
	switch r.Method {
	case "version":
		if len(r.Args) > 0 || len(r.Kwargs) > 0 {
			return nil, &ipc.RemoteError{Type: "TypeError", Message: "node.version takes no arguments"}
		}
		return m.Version(), nil
	case "available":
		if len(r.Args) > 0 || len(r.Kwargs) > 0 {
			return nil, &ipc.RemoteError{Type: "TypeError", Message: "node.available takes no arguments"}
		}
		avail := m.Available()
		if avail == "" {
			return nil, nil
		}
		return avail, nil
	case "install":
		var target string
		if len(r.Args) > 1 {
			return nil, &ipc.RemoteError{Type: "TypeError", Message: "node.install accepts at most one version argument"}
		}
		if len(r.Args) == 1 && r.Args[0] != nil {
			s, ok := r.Args[0].(string)
			if !ok {
				return nil, &ipc.RemoteError{Type: "TypeError", Message: "version must be a string"}
			}
			target = s
		}
		if r.Kwargs != nil {
			for k, v := range r.Kwargs {
				if k != "version" {
					return nil, &ipc.RemoteError{Type: "TypeError", Message: fmt.Sprintf("unexpected keyword argument: %s", k)}
				}
				if target != "" {
					return nil, &ipc.RemoteError{Type: "TypeError", Message: "multiple values for argument: version"}
				}
				if v != nil {
					s, ok := v.(string)
					if !ok {
						return nil, &ipc.RemoteError{Type: "TypeError", Message: "version must be a string"}
					}
					target = s
				}
			}
		}
		installed, err := m.Install(ctx, target)
		if err != nil {
			if errors.Is(err, ErrUnsupportedUpgrade) {
				return nil, &ipc.RemoteError{Type: "UnsupportedUpgrade", Message: err.Error()}
			}
			return nil, &ipc.RemoteError{Type: "ManagementError", Message: err.Error()}
		}
		return map[string]any{"version": installed}, nil
	default:
		return nil, &ipc.RemoteError{Type: "LookupError", Message: fmt.Sprintf("unknown node.%s", r.Method)}
	}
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
	// Fallback to listing releases if the tag endpoint is unavailable or escaped differently.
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
		oldPath := targetExe + ".old"
		_ = os.Chmod(oldPath, 0o600)
		_ = os.Remove(oldPath)
		_ = os.Chmod(targetExe, 0o600)
		if err := os.Rename(targetExe, oldPath); err != nil {
			return fmt.Errorf("rename current executable: %w", err)
		}
		if err := os.Rename(stagedPath, targetExe); err != nil {
			_ = os.Rename(oldPath, targetExe)
			return fmt.Errorf("install replacement executable: %w", err)
		}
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
