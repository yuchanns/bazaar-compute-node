//go:build unix

package upgrade

import "os"

func replaceBinary(stagedPath, targetPath string) error {
	if err := os.Chmod(stagedPath, 0o755); err != nil {
		return err
	}
	return os.Rename(stagedPath, targetPath)
}
