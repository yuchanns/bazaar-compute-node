//go:build !darwin

package v03

import "os"

func tryCloneFile(src, dst string, mode os.FileMode) (bool, error) {
	return false, nil
}
