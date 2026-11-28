//go:build unix

package host

import (
	"errors"
	"os"
	"syscall"
)

// openRegularFileReadOnly opens resolved without blocking on FIFOs/special files
// and rejects directories or non-regular targets on the opened descriptor.
func openRegularFileReadOnly(resolved string) (*os.File, error) {
	f, err := os.OpenFile(resolved, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if info.IsDir() {
		_ = f.Close()
		return nil, errors.New("host.fs.readFile: target is a directory")
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, errors.New("host.fs.readFile: target is not a regular file")
	}
	return f, nil
}
