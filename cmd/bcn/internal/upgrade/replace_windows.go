//go:build windows

package upgrade

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func replaceBinary(stagedPath, targetPath string) error {
	cleanupStaleOldBinaries(targetPath)

	oldPath := fmt.Sprintf("%s.%d.%d.old", targetPath, os.Getpid(), time.Now().UnixNano())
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

func cleanupStaleOldBinaries(targetPath string) {
	_ = os.Remove(targetPath + ".old")
	dir := filepath.Dir(targetPath)
	base := filepath.Base(targetPath)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	prefix := strings.ToLower(base + ".")
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		lower := strings.ToLower(entry.Name())
		if strings.HasPrefix(lower, prefix) && strings.HasSuffix(lower, ".old") {
			_ = os.Remove(filepath.Join(dir, entry.Name()))
		}
	}
}
