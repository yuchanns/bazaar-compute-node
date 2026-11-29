//go:build windows

package ipc

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/windows"
)

type lockedListener struct {
	net.Listener
	lockFile     *os.File
	endpointFile string
	once         sync.Once
}

func (l *lockedListener) Close() error {
	var err error
	l.once.Do(func() {
		err = l.Listener.Close()
		if l.endpointFile != "" {
			_ = os.Remove(l.endpointFile)
		}
		if l.lockFile != nil {
			var uol windows.Overlapped
			_ = windows.UnlockFileEx(windows.Handle(l.lockFile.Fd()), 0, 1, 0, &uol)
			_ = l.lockFile.Close()
		}
	})
	return err
}

func listenLocal(homeDir string) (net.Listener, string, error) {
	runtimeDir := filepath.Join(homeDir, "runtime")
	if err := os.MkdirAll(runtimeDir, 0o700); err != nil {
		return nil, "", fmt.Errorf("ipc: create runtime dir: %w", err)
	}
	lockPath := filepath.Join(runtimeDir, "bcn.ipc.lock")
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, "", fmt.Errorf("ipc: open ownership lock %s: %w", lockPath, err)
	}
	var ol windows.Overlapped
	flags := uint32(windows.LOCKFILE_EXCLUSIVE_LOCK | windows.LOCKFILE_FAIL_IMMEDIATELY)
	if err := windows.LockFileEx(windows.Handle(lockFile.Fd()), flags, 0, 1, 0, &ol); err != nil {
		_ = lockFile.Close()
		return nil, "", fmt.Errorf("ipc: another bcn node is already running for home %s: %w", homeDir, err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		var uol windows.Overlapped
		_ = windows.UnlockFileEx(windows.Handle(lockFile.Fd()), 0, 1, 0, &uol)
		_ = lockFile.Close()
		return nil, "", fmt.Errorf("ipc: listen loopback: %w", err)
	}
	endpoint := ln.Addr().String()
	endpointFile := filepath.Join(runtimeDir, "bcn.endpoint")
	if err := os.WriteFile(endpointFile, []byte(endpoint), 0o600); err != nil {
		_ = ln.Close()
		var uol windows.Overlapped
		_ = windows.UnlockFileEx(windows.Handle(lockFile.Fd()), 0, 1, 0, &uol)
		_ = lockFile.Close()
		return nil, "", fmt.Errorf("ipc: write endpoint file: %w", err)
	}
	return &lockedListener{
		Listener:     ln,
		lockFile:     lockFile,
		endpointFile: endpointFile,
	}, endpoint, nil
}

func dialLocal(ctx context.Context, endpoint string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", strings.TrimSpace(endpoint))
}

func cleanupLocal(homeDir string, _ string) {
	if homeDir != "" {
		_ = os.Remove(filepath.Join(homeDir, "runtime", "bcn.endpoint"))
	}
}
