package ipc

import (
	"path/filepath"
	"strings"

	"golang.org/x/text/cases"

	"github.com/yuchanns/bazaar-compute-node/internal/ids"
)

// pipeName is 0.3's Windows endpoint name for home: the uuid5 of its resolved,
// case-folded path, so one home always has one pipe.
func pipeName(home string) string {
	if abs, err := filepath.Abs(home); err == nil {
		home = abs
	}
	if resolved, err := filepath.EvalSymlinks(home); err == nil {
		home = resolved
	}
	return `\\.\pipe\bcn-` + strings.ReplaceAll(ids.V5(ids.URL, cases.Fold().String(home)), "-", "")
}
