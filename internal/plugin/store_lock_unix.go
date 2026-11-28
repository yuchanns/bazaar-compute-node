//go:build unix

package plugin

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// lockStore acquires an exclusive inter-process file lock protecting receipts.json
// and package mutations under s.Root.
func (s *PackageStore) lockStore() (func(), error) {
	if err := os.MkdirAll(s.Root, 0o700); err != nil {
		return nil, fmt.Errorf("plugin: create store root: %w", err)
	}
	lockPath := filepath.Join(s.Root, ".store.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("plugin: open store lock: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("plugin: acquire store lock: %w", err)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}
