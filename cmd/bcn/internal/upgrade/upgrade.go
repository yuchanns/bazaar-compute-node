// Package upgrade discovers published cmd/bcn/v* releases via go-github, verifies
// SHA256SUMS, extracts the platform binary, and applies replacement with rollback
// via github.com/minio/selfupdate.
package upgrade

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/minio/selfupdate"
	"golang.org/x/mod/semver"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/ghclient"
)

const (
	TagPrefix = "cmd/bcn/v"

	checksumAssetName = "SHA256SUMS"
	maxChecksumsBytes = 64 << 10  // 64 KiB
	maxArchiveBytes   = 256 << 20 // 256 MiB
	maxBinaryBytes    = 256 << 20 // 256 MiB
	installTimeout    = 10 * time.Minute
	checkTimeout      = 30 * time.Second
)

// DefaultRepo is the GitHub owner/repo derived from this package's Go module path.
var DefaultRepo = defaultRepoFromPkgPath(reflect.TypeFor[Manager]().PkgPath())

func defaultRepoFromPkgPath(pkgPath string) string {
	rest, ok := strings.CutPrefix(pkgPath, "github.com/")
	if !ok {
		return ""
	}
	parts := strings.Split(rest, "/")
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return ""
	}
	return parts[0] + "/" + parts[1]
}

var strictVersionPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(alpha|beta|rc)\.(0|[1-9][0-9]*))?$`)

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

// CleanupOldExecutable removes the hidden .<exe>.old file left behind by
// minio/selfupdate on Windows after a prior upgrade. Safe to call on startup.
func CleanupOldExecutable() {
	if runtime.GOOS != "windows" {
		return
	}
	exe, err := os.Executable()
	if err != nil {
		return
	}
	removeOld := func(target string) {
		oldPath := filepath.Join(filepath.Dir(target), "."+filepath.Base(target)+".old")
		_ = os.Chmod(oldPath, 0o600)
		_ = os.Remove(oldPath)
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

// NormalizeVersion strips an optional cmd/bcn/v or v prefix from raw.
func NormalizeVersion(raw string) string {
	v := strings.TrimSpace(raw)
	v = strings.TrimPrefix(v, TagPrefix)
	v = strings.TrimPrefix(v, "v")
	return v
}

// Manager discovers cmd/bcn/v* releases and applies in-place binary upgrades.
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

func (m *Manager) followClient() *http.Client {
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

func releaseVersion(rel *github.RepositoryRelease) (string, bool) {
	v, ok := strings.CutPrefix(rel.GetTagName(), TagPrefix)
	if !ok || !strictVersionPattern.MatchString(v) {
		return "", false
	}
	return v, true
}

func findAsset(rel *github.RepositoryRelease, name string) (*github.ReleaseAsset, bool) {
	for _, a := range rel.Assets {
		if a.GetName() == name && a.GetID() != 0 {
			return a, true
		}
	}
	return nil, false
}

// Check queries GitHub releases for cmd/bcn/v* and reports whether a newer release
// exists for this platform. Pre-release running builds (or IncludePrerelease) include
// pre-releases; stable running builds only consider stable releases.
func (m *Manager) Check(ctx context.Context) (CheckResult, error) {
	owner, name, err := ghclient.SplitRepo(m.repo())
	if err != nil {
		return CheckResult{}, err
	}
	client, err := ghclient.New(m.API, m.Client)
	if err != nil {
		return CheckResult{}, err
	}
	releases, err := ghclient.ListReleases(ctx, client, owner, name)
	if err != nil {
		return CheckResult{}, err
	}

	running := NormalizeVersion(m.Running)
	validRunning := strictVersionPattern.MatchString(running)
	includePre := m.IncludePrerelease || (validRunning && semver.Prerelease("v"+running) != "")

	goos, goarch := m.platform()
	assetName := AssetName(goos, goarch)
	best := ""
	for _, r := range releases {
		if r.GetDraft() {
			continue
		}
		ver, ok := releaseVersion(r)
		if !ok {
			continue
		}
		if (r.GetPrerelease() || semver.Prerelease("v"+ver) != "") && !includePre {
			continue
		}
		if _, ok := findAsset(r, assetName); !ok {
			continue
		}
		if _, ok := findAsset(r, checksumAssetName); !ok {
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
// invoking onUpdate whenever a newer non-empty version differs from the last
// reported version. Development builds whose Running version is not a strict SemVer
// skip polling.
func (m *Manager) Watch(ctx context.Context, interval time.Duration, onUpdate func(latest string)) {
	if interval <= 0 || onUpdate == nil {
		return
	}
	if !strictVersionPattern.MatchString(NormalizeVersion(m.Running)) {
		return
	}
	last := ""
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
		if res.UpToDate || slices.Contains([]string{"", last}, res.Latest) {
			return
		}
		last = res.Latest
		onUpdate(res.Latest)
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

// Install downloads, SHA-256 verifies, extracts, and replaces the target executable
// with rollback via github.com/minio/selfupdate for targetVersion (or the latest
// release when empty).
func (m *Manager) Install(ctx context.Context, targetVersion string) (InstallResult, error) {
	installCtx, cancel := context.WithTimeout(ctx, installTimeout)
	defer cancel()

	owner, name, err := ghclient.SplitRepo(m.repo())
	if err != nil {
		return InstallResult{}, err
	}
	client, err := ghclient.New(m.API, m.Client)
	if err != nil {
		return InstallResult{}, err
	}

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

	tag := TagPrefix + target
	rel, _, err := client.Repositories.GetReleaseByTag(installCtx, owner, name, tag)
	if err != nil {
		return InstallResult{}, err
	}
	if rel.GetDraft() {
		return InstallResult{}, fmt.Errorf("release %s is a draft", tag)
	}
	asset, ok := findAsset(rel, assetName)
	if !ok {
		return InstallResult{}, fmt.Errorf("release %s has no asset %s", tag, assetName)
	}
	checksumsAsset, ok := findAsset(rel, checksumAssetName)
	if !ok {
		return InstallResult{}, fmt.Errorf("release %s has no %s asset", tag, checksumAssetName)
	}

	expectedHash, err := m.fetchExpectedSHA256(installCtx, client, owner, name, checksumsAsset.GetID(), assetName)
	if err != nil {
		return InstallResult{}, err
	}

	archiveFile, err := os.CreateTemp("", "bcn-upgrade-archive-*")
	if err != nil {
		return InstallResult{}, fmt.Errorf("create temp archive: %w", err)
	}
	archivePath := archiveFile.Name()
	defer os.Remove(archivePath)

	if err := m.downloadAndVerify(installCtx, client, owner, name, asset.GetID(), archiveFile, expectedHash); err != nil {
		_ = archiveFile.Close()
		return InstallResult{}, err
	}
	if err := archiveFile.Close(); err != nil {
		return InstallResult{}, err
	}

	if err := applyFromArchive(archivePath, goos, binaryName, targetExe); err != nil {
		return InstallResult{}, err
	}
	return InstallResult{
		Current:    m.Running,
		Installed:  target,
		TargetPath: targetExe,
	}, nil
}

func (m *Manager) fetchExpectedSHA256(ctx context.Context, client *github.Client, owner, repo string, assetID int64, assetName string) ([]byte, error) {
	rc, _, err := client.Repositories.DownloadReleaseAsset(ctx, owner, repo, assetID, m.followClient())
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, maxChecksumsBytes+1))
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

func (m *Manager) downloadAndVerify(ctx context.Context, client *github.Client, owner, repo string, assetID int64, dst *os.File, expected []byte) error {
	rc, _, err := client.Repositories.DownloadReleaseAsset(ctx, owner, repo, assetID, m.followClient())
	if err != nil {
		return err
	}
	defer rc.Close()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(rc, maxArchiveBytes+1))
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

func matchArchiveEntry(entryName, binaryName string) bool {
	cleaned := path.Clean(strings.ReplaceAll(entryName, `\`, "/"))
	return cleaned == binaryName
}

func applyFromArchive(archivePath, goos, binaryName, targetExe string) error {
	mode := os.FileMode(0o755)
	if info, err := os.Stat(targetExe); err == nil {
		mode = info.Mode().Perm() | 0o700
	}
	apply := func(r io.Reader) error {
		bounded := &boundedNonEmptyReader{r: r, limit: maxBinaryBytes}
		err := selfupdate.Apply(bounded, selfupdate.Options{
			TargetPath: targetExe,
			TargetMode: mode,
		})
		if err != nil {
			if rerr := selfupdate.RollbackError(err); rerr != nil {
				return fmt.Errorf("replace executable failed (%w); rollback also failed: %v", err, rerr)
			}
			return err
		}
		return nil
	}
	if goos == "windows" {
		zr, err := zip.OpenReader(archivePath)
		if err != nil {
			return err
		}
		defer zr.Close()
		for _, f := range zr.File {
			if f.FileInfo().IsDir() || !f.Mode().IsRegular() {
				continue
			}
			if matchArchiveEntry(f.Name, binaryName) {
				rc, err := f.Open()
				if err != nil {
					return err
				}
				err = apply(rc)
				_ = rc.Close()
				return err
			}
		}
		return fmt.Errorf("release archive does not contain %s", binaryName)
	}
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if matchArchiveEntry(hdr.Name, binaryName) {
			return apply(tr)
		}
	}
	return fmt.Errorf("release archive does not contain %s", binaryName)
}

type boundedNonEmptyReader struct {
	r     io.Reader
	limit int64
	read  int64
}

func (b *boundedNonEmptyReader) Read(p []byte) (int, error) {
	if b.read > b.limit {
		return 0, errors.New("release binary exceeds size limit")
	}
	n, err := b.r.Read(p)
	b.read += int64(n)
	if b.read > b.limit {
		return 0, errors.New("release binary exceeds size limit")
	}
	if errors.Is(err, io.EOF) && b.read == 0 {
		return 0, errors.New("release binary is empty")
	}
	return n, err
}
