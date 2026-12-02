package plugin

import (
	"fmt"
	"slices"

	"github.com/yuchanns/bazaar-compute-node/internal/localize"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/moelua"
)

type catalogs struct {
	language string
	common   *localize.Catalog
	plugins  map[string]*localize.Catalog
}

func buildCatalogs(list []Plugin, lang string) (*catalogs, error) {
	lang, err := localize.Resolve(lang)
	if err != nil {
		return nil, err
	}
	common, err := localize.Builtin(lang)
	if err != nil {
		return nil, err
	}
	out := &catalogs{language: lang, common: common, plugins: map[string]*localize.Catalog{}}
	ordered := slices.Clone(list)
	slices.SortFunc(ordered, func(a, b Plugin) int {
		if a.base().name < b.base().name {
			return -1
		}
		if a.base().name > b.base().name {
			return 1
		}
		return 0
	})
	for _, p := range ordered {
		lua := p.base().lua
		if lua == nil {
			continue
		}
		catalog := common
		if lua.Manifest.Kind != Locale {
			catalog = localize.New(lang)
			out.plugins[lua.Manifest.Name] = catalog
		}
		if err := catalog.Add(lua.Files, lua.Manifest.Locales); err != nil {
			return nil, fmt.Errorf("plugin %s: %w", lua.Manifest.Name, err)
		}
	}
	return out, nil
}

func localeAPI(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	i, reg, _, err := lookupActor(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	return lualib.Namespace(s, map[string]any{
		"current": moelua.GoFunc1(func(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			return s.TryString(reg.catalogs.Load().language)
		}),
		"t": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			key, err := lualib.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			data, err := lualib.ToGo(s, lualib.Arg(args, 1))
			if err != nil {
				return moelua.Nil(), err
			}
			count, err := lualib.ToGo(s, lualib.Arg(args, 2))
			if err != nil {
				return moelua.Nil(), err
			}
			catalogs := reg.catalogs.Load()
			if own := catalogs.plugins[i.Plugin]; own != nil {
				if text, err := own.Text(key, "", data, count); err == nil {
					return s.TryString(text)
				} else if !localize.IsMissing(err) {
					return moelua.Nil(), err
				}
			}
			text, err := catalogs.common.Text(key, "", data, count)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(text)
		}),
	})
}
