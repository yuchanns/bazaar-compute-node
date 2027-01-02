package web

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/BurntSushi/toml"
)

// Theme represents a parsed Bazaar theme palette (e.g. day.toml / night.toml).
type Theme struct {
	Name   string            `toml:"name"`
	Scheme string            `toml:"scheme"`
	Styles string            `toml:"styles"`
	Labels map[string]string `toml:"labels"`
	Tokens map[string]string `toml:"tokens"`
}

func (t Theme) Label(lang string) string {
	if lbl, ok := t.Labels[lang]; ok && lbl != "" {
		return lbl
	}
	if lbl, ok := t.Labels["en"]; ok && lbl != "" {
		return lbl
	}
	return t.Name
}

// ThemeCatalog stores all loaded themes and pre-renders /theme.css.
type ThemeCatalog struct {
	Themes []Theme
	ByName map[string]Theme
	CSS    string
}

func LoadThemes() (*ThemeCatalog, error) {
	entries, err := fs.ReadDir(themesFS, ".")
	if err != nil {
		return nil, fmt.Errorf("read themes dir: %w", err)
	}
	cat := &ThemeCatalog{
		ByName: make(map[string]Theme),
	}
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".toml") {
			continue
		}
		raw, err := fs.ReadFile(themesFS, ent.Name())
		if err != nil {
			return nil, fmt.Errorf("read theme %s: %w", ent.Name(), err)
		}
		var th Theme
		if _, err := toml.Decode(string(raw), &th); err != nil {
			return nil, fmt.Errorf("decode theme %s: %w", ent.Name(), err)
		}
		if th.Name == "" {
			th.Name = strings.TrimSuffix(ent.Name(), ".toml")
		}
		cat.Themes = append(cat.Themes, th)
		cat.ByName[th.Name] = th
	}
	slices.SortFunc(cat.Themes, func(a, b Theme) int {
		return strings.Compare(a.Name, b.Name)
	})
	cat.CSS = buildThemeCSS(cat.Themes)
	return cat, nil
}

func buildThemeCSS(themes []Theme) string {
	var b strings.Builder
	for _, th := range themes {
		fmt.Fprintf(&b, ":root[data-theme=%q] {\n", th.Name)
		if th.Scheme != "" {
			fmt.Fprintf(&b, "  color-scheme: %s;\n", th.Scheme)
		}
		keys := make([]string, 0, len(th.Tokens))
		for k := range th.Tokens {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			cssKey := strings.ReplaceAll(k, "_", "-")
			fmt.Fprintf(&b, "  --%s: %s;\n", cssKey, th.Tokens[k])
		}
		if strings.TrimSpace(th.Styles) != "" {
			b.WriteString(strings.TrimRight(th.Styles, "\n"))
			b.WriteByte('\n')
		}
		b.WriteString("}\n\n")
	}
	return b.String()
}

// ResolveDataTheme picks the initial data-theme attribute for SSR (day or night).
func (c *ThemeCatalog) ResolveDataTheme(mode, dayTheme, nightTheme string) (themeName, day, night string) {
	day = dayTheme
	if _, ok := c.ByName[day]; !ok {
		day = "day"
	}
	night = nightTheme
	if _, ok := c.ByName[night]; !ok {
		night = "night"
	}
	switch mode {
	case "light":
		return day, day, night
	case "dark":
		return night, day, night
	default:
		return night, day, night
	}
}
