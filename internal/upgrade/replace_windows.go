//go:build windows

package upgrade

import (
	"fmt"
	"os"
)

func replaceBinary(stagedPath, targetPath string) error {
	oldPath := targetPath + ".old"
	_ = os.Remove(oldPath)

	hadTarget := false
	if _, err := os.Stat(targetPath); err == nil {
		hadTarget = true
		if err := os.Rename(targetPath, oldPath); err != nil {
			return fmt.Errorf("upgrade: move existing binary aside: %w", err)
		}
	}
	if err := os.Rename(stagedPath, targetPath); err != nil {
		if hadTarget {
			_ = os.Rename(oldPath, targetPath)
		}
		return fmt.Errorf("upgrade: install new binary: %w", err)
	}
	_ = os.Remove(oldPath)
	return nil
}
