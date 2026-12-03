package lualib

import (
	"errors"
	"net/url"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/yuchanns/moelua"
)

func pathFields() map[string]any {
	return map[string]any{
		"join":        moelua.GoFunc1(pathJoin),
		"clean":       stringTransform(func(v string) (string, error) { return filepath.Clean(v), nil }),
		"base":        stringTransform(func(v string) (string, error) { return filepath.Base(v), nil }),
		"dir":         stringTransform(func(v string) (string, error) { return filepath.Dir(v), nil }),
		"ext":         stringTransform(func(v string) (string, error) { return filepath.Ext(v), nil }),
		"to_file_uri": stringTransform(pathToFileURI),
	}
}

func pathJoin(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	if len(args) == 0 {
		return s.TryString("")
	}
	parts := make([]string, len(args))
	for i := range args {
		part, err := ArgString(s, args, i)
		if err != nil {
			return moelua.Nil(), err
		}
		parts[i] = part
	}
	return s.TryString(filepath.Join(parts...))
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// pathToFileURI converts an absolute POSIX, Windows drive, or UNC filesystem path
// into an RFC 8089 file:// URI with percent-encoded path segments.
func pathToFileURI(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("bcn.path.to_file_uri: path must be absolute")
	}
	// Windows UNC path: \\server\share\... (all platforms) or //server/share/... (Windows).
	if strings.HasPrefix(raw, `\\`) || (runtime.GOOS == "windows" && strings.HasPrefix(raw, "//")) {
		slash := strings.ReplaceAll(raw, `\`, "/")
		rest := strings.TrimPrefix(slash, "//")
		host, tail, ok := strings.Cut(rest, "/")
		if !ok || host == "" || tail == "" {
			return "", errors.New("bcn.path.to_file_uri: invalid UNC path")
		}
		u := url.URL{Scheme: "file", Host: host, Path: "/" + tail}
		return u.String(), nil
	}
	// Windows drive-letter path: C:\... or C:/...
	if len(raw) >= 3 && isASCIIAlpha(raw[0]) && raw[1] == ':' && (raw[2] == '\\' || raw[2] == '/') {
		slash := strings.ReplaceAll(raw, `\`, "/")
		u := url.URL{Path: "/" + slash}
		return "file://" + u.EscapedPath(), nil
	}
	// POSIX absolute path: /...
	if strings.HasPrefix(raw, "/") {
		u := url.URL{Path: raw}
		return "file://" + u.EscapedPath(), nil
	}
	return "", errors.New("bcn.path.to_file_uri: path must be absolute")
}
