// Package systemservice registers, drives, and inspects the user-level host
// service that runs bcn on Linux (systemd), macOS (launchd), and Windows
// (Task Scheduler).
package systemservice

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

const (
	SystemdUnitName = "bcn.service"
	LaunchdLabel    = "io.github.yuchanns.bazaar-compute-node"
	WindowsTaskName = `\BazaarComputeNode`
	ManagedMarker   = "Managed by bazaar-compute-node."

	NotInstalled = "system service is not installed; run `bcn system-service install` first"

	readyWaitTimeout   = 5 * time.Minute
	readyPollInterval  = 50 * time.Millisecond
	healthCheckTimeout = 500 * time.Millisecond
	stopWaitTimeout    = 15 * time.Second
)

// Context holds resolved paths used to render one user-level system service.
type Context struct {
	Executable string
	HomeDir    string
	DataDir    string
	EnvFile    string
	LogPath    string
	User       string
}

func (c Context) homeDir() string {
	if c.HomeDir != "" {
		return c.HomeDir
	}
	if c.DataDir == "" {
		return ""
	}
	return filepath.Dir(filepath.Clean(c.DataDir))
}

// NativeStatus describes the OS-level service registration and run state.
type NativeStatus struct {
	Installed bool
	Enabled   *bool
	Active    *bool
	Detail    string
}

// IsActive reports whether the native service manager definitively reports the service active.
func (s NativeStatus) IsActive() bool {
	return s.Active != nil && *s.Active
}

// Options configures a system-service action.
type Options struct {
	Home    string
	EnvFile string
	Force   bool
}

func boolPtr(v bool) *bool { return &v }

func yesNo(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}

func yesNoPtr(v *bool) string {
	if v != nil && *v {
		return "yes"
	}
	return "no"
}

// DefaultEnvFile returns the platform-default environment file path
// (~/.config/bcn/runtime.env on Unix, ~/.config/bcn/runtime.ps1 on Windows).
func DefaultEnvFile() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot resolve user home directory: %w", err)
	}
	name := "runtime.env"
	if runtime.GOOS == "windows" {
		name = "runtime.ps1"
	}
	return cleanResolvedPath(filepath.Join(home, ".config", "bcn", name))
}

// ResolveDirs resolves the parent BCN home directory and its .bcn data directory
// from home (or $BCN_HOME, or ~).
func ResolveDirs(home string) (homeDir, dataDir string, err error) {
	home = strings.TrimSpace(home)
	if home == "" {
		home = strings.TrimSpace(os.Getenv("BCN_HOME"))
	}
	if home == "" {
		home, err = os.UserHomeDir()
		if err != nil {
			return "", "", fmt.Errorf("cannot resolve user home directory: %w", err)
		}
	}
	expanded, err := expandTilde(home)
	if err != nil {
		return "", "", err
	}
	homeDir, err = cleanResolvedPath(expanded)
	if err != nil {
		return "", "", err
	}
	return homeDir, filepath.Join(homeDir, ".bcn"), nil
}

// ResolveDataDir resolves the node data directory (<home>/.bcn) from home
// (or $BCN_HOME, or ~).
func ResolveDataDir(home string) (string, error) {
	_, dataDir, err := ResolveDirs(home)
	return dataDir, err
}

// ResolveServiceDataDir returns the data directory registered in an installed managed
// service when registered is true, falling back to ResolveDataDir(home).
func ResolveServiceDataDir(ctx context.Context, home string, registered bool) (string, error) {
	if registered {
		if dir, ok := registeredDataDir(ctx); ok && dir != "" {
			return dir, nil
		}
	}
	return ResolveDataDir(home)
}

func expandTilde(path string) (string, error) {
	if path == "~" || strings.HasPrefix(path, "~/") || strings.HasPrefix(path, `~\`) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("cannot resolve user home directory: %w", err)
		}
		if path == "~" {
			return home, nil
		}
		return filepath.Join(home, path[2:]), nil
	}
	return path, nil
}

// cleanResolvedPath returns an absolute path with symlinks resolved along its
// longest existing ancestor so paths that do not yet exist still normalize
// macOS /var -> /private/var and /tmp -> /private/tmp.
func cleanResolvedPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	var suffix []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, 1+len(suffix))
			parts = append(parts, resolved)
			for i := len(suffix) - 1; i >= 0; i-- {
				parts = append(parts, suffix[i])
			}
			return filepath.Join(parts...), nil
		}
	}
}

// resolveExecutable finds the bcn executable path without resolving its symlink,
// so upgrades replacing or retargeting the installed entrypoint take effect on restart.
func resolveExecutable() (string, error) {
	var candidates []string
	if len(os.Args) > 0 && os.Args[0] != "" {
		arg0 := os.Args[0]
		if filepath.Base(arg0) != arg0 {
			candidates = append(candidates, arg0)
		}
		if found, err := exec.LookPath(arg0); err == nil {
			candidates = append(candidates, found)
		}
	}
	if found, err := exec.LookPath("bcn"); err == nil {
		candidates = append(candidates, found)
	}
	if exe, err := os.Executable(); err == nil {
		candidates = append(candidates, exe)
	}
	for _, candidate := range candidates {
		abs, err := filepath.Abs(candidate)
		if err != nil {
			continue
		}
		if info, err := os.Stat(abs); err == nil && info.Mode().IsRegular() {
			return abs, nil
		}
	}
	return "", errors.New("cannot resolve the bcn executable; run this command through the installed bcn CLI")
}

func resolveCurrentUser(ctx context.Context) (string, error) {
	if cur, err := user.Current(); err == nil && cur.Username != "" {
		return cur.Username, nil
	}
	if runtime.GOOS == "windows" {
		res, err := runNativeCommand(ctx, false, "whoami")
		if err == nil && res.ExitCode == 0 {
			if name := strings.TrimSpace(res.Stdout); name != "" {
				return name, nil
			}
		}
		return "", errors.New("cannot resolve the current Windows user")
	}
	return "", errors.New("cannot resolve the current user")
}

func buildContext(ctx context.Context, opts Options, requireExe bool) (Context, error) {
	var executable string
	var err error
	if requireExe {
		executable, err = resolveExecutable()
		if err != nil {
			return Context{}, err
		}
	}
	var homeDir, dataDir string
	if requireExe {
		homeDir, dataDir, err = ResolveDirs(opts.Home)
	} else {
		dataDir, err = ResolveServiceDataDir(ctx, opts.Home, true)
		if err == nil {
			homeDir = filepath.Dir(filepath.Clean(dataDir))
		}
	}
	if err != nil {
		return Context{}, err
	}
	envFile := opts.EnvFile
	if envFile == "" {
		envFile, err = DefaultEnvFile()
		if err != nil {
			return Context{}, err
		}
	} else {
		expanded, err := expandTilde(envFile)
		if err != nil {
			return Context{}, err
		}
		envFile, err = cleanResolvedPath(expanded)
		if err != nil {
			return Context{}, err
		}
	}
	var currentUser string
	if requireExe {
		currentUser, err = resolveCurrentUser(ctx)
		if err != nil {
			return Context{}, err
		}
	}
	return Context{
		Executable: executable,
		HomeDir:    homeDir,
		DataDir:    dataDir,
		EnvFile:    envFile,
		LogPath:    filepath.Join(dataDir, "system-service.log"),
		User:       currentUser,
	}, nil
}

// WriteManagedFile atomically writes content to path with mode, refusing to overwrite
// an existing file that does not carry ManagedMarker unless force is true.
func WriteManagedFile(path string, content []byte, mode os.FileMode, force bool) error {
	if info, err := os.Stat(path); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("managed service path is not a file: %s", path)
		}
		if !force {
			existing, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if !containsManagedMarker(existing) {
				return fmt.Errorf("refusing to overwrite unmanaged file: %s; use --force to replace it", path)
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(content); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(tmpPath, mode); err != nil {
			return err
		}
	}
	if err := os.Rename(tmpPath, path); err != nil {
		if runtime.GOOS == "windows" {
			_ = os.Chmod(path, 0o600)
			if retryErr := os.Rename(tmpPath, path); retryErr == nil {
				err = nil
			}
		}
		if err != nil {
			return err
		}
	}
	cleanup = false
	if runtime.GOOS != "windows" {
		if err := os.Chmod(path, mode); err != nil {
			return err
		}
	}
	return nil
}

func requireManaged(paths ...string) error {
	for _, path := range paths {
		info, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("managed service path is not a file: %s", path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !containsManagedMarker(data) {
			return fmt.Errorf("refusing to remove unmanaged file: %s", path)
		}
	}
	return nil
}

// RemoveManagedFile removes path only if it carries ManagedMarker (or does not exist).
func RemoveManagedFile(path string) error {
	if err := requireManaged(path); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func isManaged(path string) bool {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	data, err := os.ReadFile(path)
	return err == nil && containsManagedMarker(data)
}

// Health queries the running node's readiness over IPC: "ready", "not-ready",
// "unhealthy", or "unreachable".
func Health(ctx context.Context, dataDir string) string {
	callCtx, cancel := context.WithTimeout(ctx, healthCheckTimeout)
	defer cancel()
	val, err := ipc.Call(callCtx, ipc.Endpoint(dataDir), ipc.Request{
		Service: "system-service-readiness",
		Method:  "ready",
	})
	if err != nil {
		var re *ipc.RemoteError
		if errors.As(err, &re) {
			return "unhealthy"
		}
		return "unreachable"
	}
	if ready, ok := val.(bool); ok && ready {
		return "ready"
	}
	return "not-ready"
}

// WaitUntilReady polls Health every 50ms up to 5 minutes until the node reports "ready".
func WaitUntilReady(ctx context.Context, dataDir string) string {
	deadline := time.Now().Add(readyWaitTimeout)
	for time.Now().Before(deadline) {
		if health := Health(ctx, dataDir); health == "ready" {
			return health
		}
		timer := time.NewTimer(readyPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return Health(context.Background(), dataDir)
		case <-timer.C:
		}
	}
	return Health(ctx, dataDir)
}

func checkEndpointConflict(ctx context.Context, status NativeStatus, dataDir string) string {
	if status.IsActive() {
		return ""
	}
	switch health := Health(ctx, dataDir); health {
	case "ready":
		return "endpoint is healthy while the native service is inactive"
	case "not-ready", "unhealthy":
		return fmt.Sprintf("endpoint is already serving (%s) while the native service is inactive", health)
	default:
		return ""
	}
}

func waitForManagedHealth(ctx context.Context, dataDir string) (string, error) {
	health := WaitUntilReady(ctx, dataDir)
	if health != "ready" {
		return health, nil
	}
	finalStatus, err := NativeStatusQuery(ctx)
	if err != nil {
		return "", err
	}
	if !finalStatus.IsActive() {
		return fmt.Sprintf("native service is not active (%s)", finalStatus.Detail), nil
	}
	return health, nil
}

func waitForStop(ctx context.Context, dataDir string) {
	deadline := time.Now().Add(stopWaitTimeout)
	for time.Now().Before(deadline) {
		status, err := NativeStatusQuery(ctx)
		if err == nil && !status.IsActive() && Health(ctx, dataDir) == "unreachable" {
			return
		}
		timer := time.NewTimer(readyPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// Install registers the platform's user-level service and writes its managed files.
func Install(ctx context.Context, opts Options) ([]string, error) {
	sctx, err := buildContext(ctx, opts, true)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(sctx.DataDir, 0o700); err != nil {
		return nil, err
	}
	return platformInstall(ctx, sctx, opts.Force)
}

// Start starts (or restarts) the installed native service and waits until ready.
func Start(ctx context.Context, opts Options) ([]string, error) {
	return startOrRestart(ctx, opts, "start", "started")
}

// Restart restarts the installed native service and waits until ready.
func Restart(ctx context.Context, opts Options) ([]string, error) {
	return startOrRestart(ctx, opts, "restart", "restarted")
}

func startOrRestart(ctx context.Context, opts Options, action, done string) ([]string, error) {
	sctx, err := buildContext(ctx, opts, false)
	if err != nil {
		return nil, err
	}
	status, err := NativeStatusQuery(ctx)
	if err != nil {
		return nil, err
	}
	if !status.Installed {
		return nil, errors.New(NotInstalled)
	}
	if conflict := checkEndpointConflict(ctx, status, sctx.DataDir); conflict != "" {
		return nil, fmt.Errorf("system service did not %s: %s", action, conflict)
	}
	// A running service starts over so the current executable and configuration take effect.
	if err := platformRestart(ctx, sctx); err != nil {
		return nil, err
	}
	health, err := waitForManagedHealth(ctx, sctx.DataDir)
	if err != nil {
		return nil, err
	}
	if health != "ready" {
		return nil, fmt.Errorf("system service did not become ready: %s", health)
	}
	return []string{fmt.Sprintf("system service %s platform=%s health=ready", done, runtime.GOOS)}, nil
}

// Stop stops the installed native service.
func Stop(ctx context.Context, opts Options) ([]string, error) {
	sctx, err := buildContext(ctx, opts, false)
	if err != nil {
		return nil, err
	}
	status, err := NativeStatusQuery(ctx)
	if err != nil {
		return nil, err
	}
	if !status.Installed {
		return nil, errors.New(NotInstalled)
	}
	if err := platformStop(ctx, sctx); err != nil {
		return nil, err
	}
	if runtime.GOOS != "windows" {
		waitForStop(ctx, sctx.DataDir)
	}
	return []string{fmt.Sprintf("system service stopped platform=%s", runtime.GOOS)}, nil
}

// Uninstall removes the registered host service and its managed files.
func Uninstall(ctx context.Context, opts Options) ([]string, error) {
	sctx, err := buildContext(ctx, opts, false)
	if err != nil {
		return nil, err
	}
	return platformUninstall(ctx, sctx)
}

// Status reports host service registration and node health.
func Status(ctx context.Context, opts Options) ([]string, error) {
	sctx, err := buildContext(ctx, opts, false)
	if err != nil {
		return nil, err
	}
	status, err := NativeStatusQuery(ctx)
	if err != nil {
		return nil, err
	}
	health := Health(ctx, sctx.DataDir)
	return []string{fmt.Sprintf(
		"platform=%s installed=%s enabled=%s active=%s health=%s detail=%s",
		runtime.GOOS,
		yesNo(status.Installed),
		yesNoPtr(status.Enabled),
		yesNoPtr(status.Active),
		health,
		status.Detail,
	)}, nil
}
