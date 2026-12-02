package plugins

import (
	"github.com/yuchanns/bazaar-compute-node/internal/localize"
	"maps"
)

// Localized returns display text in the node's language. Option names, defaults,
// requirements and permissions remain the original machine-readable contract.
func (p *Package) Localized(preferred string) (Manifest, error) {
	lang, err := localize.Resolve(preferred)
	if err != nil {
		return Manifest{}, err
	}
	catalog := localize.New(lang)
	if err := catalog.Add(p.Files, p.Manifest.Locales); err != nil {
		return Manifest{}, err
	}
	m := p.Manifest
	m.Options = maps.Clone(m.Options)
	text := func(key, fallback string) string {
		out, err := catalog.Text(key, fallback, nil, nil)
		if err != nil {
			return fallback
		}
		return out
	}
	m.Description = text("plugin.description", m.Description)
	for name, opt := range m.Options {
		opt.Description = text("options."+name+".description", opt.Description)
		m.Options[name] = opt
	}
	return m, nil
}
