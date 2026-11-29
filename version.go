package bcn

import (
	"regexp"
	"runtime/debug"
	"strings"
)

const (
	defaultVersion = "0.4.0"
	modulePath     = "github.com/yuchanns/bazaar-compute-node"
)

var releaseTagPattern = regexp.MustCompile(`^v?\d+\.\d+\.\d+(?:-(?:alpha|beta|rc)\.\d+)?$`)

// Version is the semver version reported by this BCN runtime for plugin min_host_version checks
// and node metadata. Release builds may override it via:
//
//	-ldflags "-X github.com/yuchanns/bazaar-compute-node.Version=0.4.1"
//
// When not overridden via ldflags, init detects a tagged release module version from Go build info.
var Version = defaultVersion

func init() {
	if Version != defaultVersion {
		return
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return
	}
	if info.Main.Path == modulePath || strings.HasPrefix(info.Main.Path, modulePath+"/") {
		if v := extractReleaseVersion(info.Main.Version); v != "" {
			Version = v
			return
		}
	}
	for _, dep := range info.Deps {
		if dep == nil || dep.Path != modulePath {
			continue
		}
		ver := dep.Version
		if dep.Replace != nil {
			ver = dep.Replace.Version
		}
		if v := extractReleaseVersion(ver); v != "" {
			Version = v
			return
		}
	}
}

func extractReleaseVersion(raw string) string {
	v := strings.TrimSpace(raw)
	if !strings.HasPrefix(v, "v") || strings.Contains(v, "+dirty") || !releaseTagPattern.MatchString(v) {
		return ""
	}
	return strings.TrimPrefix(v, "v")
}
