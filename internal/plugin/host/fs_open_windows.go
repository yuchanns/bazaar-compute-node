//go:build windows

package host

import (
	"errors"
	"os"
)

// openRegularFileReadOnly verifies the path refers to a regular file before and after opening
// so special files / named pipes cannot block host.fs.readFile.
func openRegularFileReadOnly(resolved string) (*os.File, error) {
	linfo, err := os.Lstat(resolved)
	if err != nil {
		return nil, err
	}
	if linfo.IsDir() {
		return nil, errors.New("host.fs.readFile: target is a directory")
	}
	if !linfo.Mode().IsRegular() {
		return nil, errors.New("host.fs.readFile: target is not a regular file")
	}
	f, err := os.Open(resolved)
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
