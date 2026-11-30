//go:build windows

package bcc

import "os"

func openNoFollow(path string) (*os.File, error) {
	return os.Open(path)
}
