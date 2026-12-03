package ipc

import (
	"path/filepath"
	"strings"

	"golang.org/x/text/cases"

	"github.com/yuchanns/bazaar-compute-node/internal/ids"
)

// pipeName derives the Windows named pipe endpoint for home from the UUIDv5 of its
// resolved, case-folded path, so one home always maps to one pipe.
func pipeName(home string) string {
	if abs, err := filepath.Abs(home); err == nil {
		home = abs
	}
	if resolved, err := filepath.EvalSymlinks(home); err == nil {
		home = resolved
	}
	return `\\.\pipe\bcn-` + strings.ReplaceAll(ids.V5(ids.URL, cases.Fold().String(home)), "-", "")
}
