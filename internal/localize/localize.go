// Package localize owns language selection and immutable translation catalogs.
// Package installation and discovery remain the embedding application's job.
package localize

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	locale "github.com/jeandeaual/go-locale"
	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"
)

//go:embed en.json zh-CN.json
var builtins embed.FS

// Resolve uses an explicit setting, otherwise the operating system's language.
// An unavailable system preference falls back to English.
func Resolve(preferred string) (string, error) {
	if strings.TrimSpace(preferred) == "" {
		preferred, _ = locale.GetLocale()
	}
	if preferred == "" || preferred == "C" || preferred == "POSIX" {
		return "en", nil
	}
	tag, err := language.Parse(preferred)
	if err != nil {
		return "", fmt.Errorf("language %q: %w", preferred, err)
	}
	return tag.String(), nil
}

type Catalog struct {
	bundle    *i18n.Bundle
	localizer *i18n.Localizer
}

func New(lang string) *Catalog {
	bundle := i18n.NewBundle(language.English)
	bundle.RegisterUnmarshalFunc("json", json.Unmarshal)
	return &Catalog{bundle: bundle, localizer: i18n.NewLocalizer(bundle, lang, "en")}
}

func Builtin(lang string) (*Catalog, error) {
	c := New(lang)
	return c, c.Add(builtins, map[string]string{"en": "en.json", "zh-CN": "zh-CN.json"})
}

// Add loads a package's language -> JSON path map before the catalog is published.
// Stable ordering keeps language matching deterministic; the bundle starts in English.
func (c *Catalog) Add(files fs.FS, locales map[string]string) error {
	keys := make([]string, 0, len(locales))
	for key := range locales {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, lang := range keys {
		if _, err := language.Parse(lang); err != nil {
			return err
		}
		name := locales[lang]
		if !fs.ValidPath(name) {
			return fmt.Errorf("locale: invalid package path %q", name)
		}
		data, err := fs.ReadFile(files, name)
		if err != nil {
			return err
		}
		if _, err := c.bundle.ParseMessageFileBytes(data, lang+".json"); err != nil {
			return fmt.Errorf("locale %s: %w", name, err)
		}
	}
	return nil
}

func (c *Catalog) Text(key, fallback string, data any, count any) (string, error) {
	cfg := &i18n.LocalizeConfig{MessageID: key, TemplateData: data, PluralCount: count}
	if fallback != "" {
		cfg.DefaultMessage = &i18n.Message{ID: key, Other: fallback}
	}
	text, err := c.localizer.Localize(cfg)
	// go-i18n returns usable English fallback alongside a missing-language error.
	var missing *i18n.MessageNotFoundErr
	if text != "" && (err == nil || errors.As(err, &missing)) {
		return text, nil
	}
	return "", err
}

func IsMissing(err error) bool { var missing *i18n.MessageNotFoundErr; return errors.As(err, &missing) }
