//go:build unix

package ipc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func listenLocal(homeDir string) (net.Listener, string, error) {
	runtimeDir := filepath.Join(homeDir, "runtime")
	if err := os.MkdirAll(runtimeDir, 0o700); err != nil {
		return nil, "", fmt.Errorf("ipc: create runtime dir: %w", err)
	}
	sockPath := filepath.Join(runtimeDir, "bcn.sock")
	// macOS limits sun_path to 104 bytes (108 on Linux). Fall back to a private 0700 short temp directory when needed.
	if len(sockPath) > 96 {
		sum := sha256.Sum256([]byte(homeDir))
		base := os.TempDir()
		if len(base) > 64 {
			base = "/tmp"
		}
		shortDir := filepath.Join(base, fmt.Sprintf("bcn-%d-%s", os.Getuid(), hex.EncodeToString(sum[:6])))
		if err := os.MkdirAll(shortDir, 0o700); err != nil {
			return nil, "", fmt.Errorf("ipc: create short socket dir: %w", err)
		}
		if err := os.Chmod(shortDir, 0o700); err != nil {
			return nil, "", fmt.Errorf("ipc: chmod short socket dir: %w", err)
		}
		sockPath = filepath.Join(shortDir, "s.sock")
	}

	// Stale socket check (N-MG-33): refuse if a live node holds the socket, otherwise clean up safely.
	if _, err := os.Stat(sockPath); err == nil {
		probe, dialErr := net.DialTimeout("unix", sockPath, 300*time.Millisecond)
		if dialErr == nil {
			_ = probe.Close()
			return nil, "", fmt.Errorf("ipc: another live node is already listening on %s", sockPath)
		}
		if rmErr := os.Remove(sockPath); rmErr != nil {
			return nil, "", fmt.Errorf("ipc: remove stale socket %s: %w", sockPath, rmErr)
		}
	}

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, "", fmt.Errorf("ipc: listen unix %s: %w", sockPath, err)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(sockPath)
		return nil, "", fmt.Errorf("ipc: chmod unix socket: %w", err)
	}
	return ln, sockPath, nil
}

func dialLocal(ctx context.Context, endpoint string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "unix", endpoint)
}

func cleanupLocal(_ string, endpoint string) {
	if endpoint != "" {
		_ = os.Remove(endpoint)
	}
}

func probeNodeOwnershipLock(_ string) (held bool, known bool) {
	return false, false
}

func isDefiniteOfflineDialErr(err error) bool {
	if err == nil {
		return false
	}
	return os.IsNotExist(err) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED)
}
