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
		return s.NewString("")
	}
	parts := make([]string, len(args))
	for i := range args {
		part, err := ArgStringView(s, args, i)
		if err != nil {
			return moelua.Nil(), err
		}
		parts[i] = part
	}
	return s.NewString(filepath.Join(parts...))
}

func pathToFileURI(raw string) (string, error) {
	if strings.HasPrefix(raw, `\\`) || (runtime.GOOS == "windows" && strings.HasPrefix(raw, "//")) {
		rest := strings.TrimPrefix(strings.ReplaceAll(raw, `\`, "/"), "//")
		host, tail, ok := strings.Cut(rest, "/")
		if !ok || host == "" || tail == "" {
			return "", errors.New("bcn.path.to_file_uri: invalid UNC path")
		}
		return (&url.URL{Scheme: "file", Host: host, Path: "/" + tail}).String(), nil
	}
	if len(raw) >= 3 && ((raw[0] >= 'a' && raw[0] <= 'z') || (raw[0] >= 'A' && raw[0] <= 'Z')) && raw[1] == ':' && (raw[2] == '\\' || raw[2] == '/') {
		u := url.URL{Path: "/" + strings.ReplaceAll(raw, `\`, "/")}
		return "file://" + u.EscapedPath(), nil
	}
	if strings.HasPrefix(raw, "/") {
		u := url.URL{Path: raw}
		return "file://" + u.EscapedPath(), nil
	}
	return "", errors.New("bcn.path.to_file_uri: path must be absolute")
}
