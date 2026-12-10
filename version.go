package bcn

import (
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
)

// defaultVersion is the baseline SDK semantic version used when Go build info
// does not carry a module version (for example in local go.work or go test builds).
// release.yml verifies that this matches the tag being cut when releasing the SDK.
const defaultVersion = "0.5.0-alpha.10"

// Version is the kernel version reported by this Bazaar Compute Node build.
// Tagged Go module builds detect it automatically from Go build info; builds may
// also override it with -ldflags "-X github.com/yuchanns/bazaar-compute-node.Version=...".
var Version = ""

func init() {
	if v := strings.TrimPrefix(strings.TrimSpace(Version), "v"); v != "" {
		Version = v
		return
	}
	if v := detectBuildVersion(); v != "" {
		Version = v
		return
	}
	Version = defaultVersion
}

func detectBuildVersion() string {
	modPath := reflect.TypeFor[Node]().PkgPath()
	if modPath == "" {
		return ""
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	if info.Main.Path == modPath {
		if v := cleanBuildVersion(info.Main.Version); v != "" {
			return v
		}
	}
	for _, dep := range info.Deps {
		if dep == nil || dep.Path != modPath {
			continue
		}
		ver := dep.Version
		if dep.Replace != nil {
			ver = dep.Replace.Version
		}
		if v := cleanBuildVersion(ver); v != "" {
			return v
		}
	}
	return ""
}

func cleanBuildVersion(raw string) string {
	v := strings.TrimSpace(raw)
	if slices.Contains([]string{"", "(devel)"}, v) {
		return ""
	}
	return strings.TrimPrefix(v, "v")
}
