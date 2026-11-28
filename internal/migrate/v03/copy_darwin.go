//go:build darwin

package v03

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// tryCloneFile attempts a zero-copy APFS copy-on-write clone on macOS so copying
// multi-gigabyte 0.3 workspaces into a 0.4 directory completes in seconds with
// minimal extra disk usage while keeping source and destination fully isolated.
func tryCloneFile(src, dst string, mode os.FileMode) (bool, error) {
	if err := unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW); err != nil {
		if errors.Is(err, unix.EEXIST) {
			return false, os.ErrExist
		}
		return false, nil
	}
	if err := os.Chmod(dst, mode); err != nil {
		_ = os.Remove(dst)
		return false, err
	}
	return true, nil
}
