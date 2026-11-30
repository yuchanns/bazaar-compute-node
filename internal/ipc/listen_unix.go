//go:build !windows

package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// Endpoint is the node's socket under home.
func Endpoint(home string) string { return filepath.Join(home, "bcn.sock") }

type lockedListener struct {
	net.Listener
	endpoint string
	lock     *os.File
	once     sync.Once
}

func (l *lockedListener) Close() error {
	var err error
	l.once.Do(func() {
		err = l.Listener.Close()
		_ = os.Remove(l.endpoint)
		_ = syscall.Flock(int(l.lock.Fd()), syscall.LOCK_UN)
		_ = l.lock.Close()
	})
	return err
}

func tryFlock(f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

// listen serializes Unix socket ownership with a non-blocking flock held for the
// listener's lifetime, replacing a stale socket no node answers on and refusing one
// another node still owns or serves.
func listen(endpoint string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(endpoint), 0o700); err != nil {
		return nil, err
	}
	lockFile, err := os.OpenFile(endpoint+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := tryFlock(lockFile); err != nil {
		lockFile.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%s is served by another node", endpoint)
		}
		return nil, err
	}
	release := func() {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
	}
	if conn, err := net.Dial("unix", endpoint); err == nil {
		conn.Close()
		release()
		return nil, fmt.Errorf("%s is served by another node", endpoint)
	}
	if err := os.Remove(endpoint); err != nil && !errors.Is(err, os.ErrNotExist) {
		release()
		return nil, err
	}
	l, err := net.Listen("unix", endpoint)
	if err != nil {
		release()
		return nil, err
	}
	if err := os.Chmod(endpoint, 0o600); err != nil {
		l.Close()
		release()
		return nil, err
	}
	return &lockedListener{Listener: l, endpoint: endpoint, lock: lockFile}, nil
}

func dial(ctx context.Context, endpoint string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "unix", endpoint)
}
