package version

import (
	"runtime/debug"
	"slices"
	"strings"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

// Resolve determines a CLI binary's semantic version: an explicit -ldflags value
// wins, followed by Go's main-module build info (including VCS pseudo-versions),
// falling back to bcn.Version+"+devel" when build info reports (devel).
func Resolve(raw string) string {
	if v := strings.TrimPrefix(strings.TrimSpace(raw), "v"); v != "" {
		return v
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		v := strings.TrimSpace(info.Main.Version)
		if !slices.Contains([]string{"", "(devel)"}, v) {
			return strings.TrimPrefix(v, "v")
		}
	}
	if strings.Contains(bcn.Version, "+") {
		return bcn.Version
	}
	return bcn.Version + "+devel"
}
