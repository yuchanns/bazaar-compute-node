package plugin

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

var hostModuleNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]*(\.[a-z0-9_-]+)*$`)

var reservedLuaModuleNames = map[string]struct{}{
	"_G":        {},
	"bazaar":    {},
	"coroutine": {},
	"debug":     {},
	"io":        {},
	"math":      {},
	"os":        {},
	"package":   {},
	"string":    {},
	"table":     {},
	"utf8":      {},
}

// PluginInfo identifies the plugin instance invoking a host-injected Lua module function.
type PluginInfo struct {
	ID         string
	Kind       Kind
	InstanceID string
}

// HostSyncFunc executes synchronously on the plugin actor's SpaceNet Lua worker.
// Use only for fast, non-blocking operations; use HostAsyncFunc for any blocking I/O or channel waits.
type HostSyncFunc func(ctx context.Context, info PluginInfo, args []any) (any, error)

// HostAsyncFunc executes on a goroutine while suspending the calling Lua coroutine cooperatively
// via luatask so SpaceNet workers are never blocked. ctx is canceled when the plugin call times
// out or the plugin instance stops.
type HostAsyncFunc func(ctx context.Context, info PluginInfo, args []any) (any, error)

// HostModule defines a custom Go-backed Lua module exposed via require("<name>") inside
// authorized sandboxed Lua plugin VMs.
type HostModule struct {
	// AllowedPlugins restricts access to the listed plugin IDs.
	// When empty and Allow is nil, all plugins may require this module.
	AllowedPlugins []string
	// Allow optionally decides dynamically whether info may require this module.
	// When both AllowedPlugins and Allow are set, both checks must pass.
	Allow func(info PluginInfo) bool
	// Sync registers non-blocking Go functions exposed as fields on the module table.
	Sync map[string]HostSyncFunc
	// Async registers coroutine-suspending Go functions exposed as fields on the module table.
	Async map[string]HostAsyncFunc
}

// Permits reports whether info is authorized to require this HostModule.
func (m HostModule) Permits(info PluginInfo) bool {
	if len(m.AllowedPlugins) > 0 && !slices.Contains(m.AllowedPlugins, info.ID) {
		return false
	}
	if m.Allow != nil && !m.Allow(info) {
		return false
	}
	return true
}

// Clone returns a shallow copy of m with cloned maps and slices.
func (m HostModule) Clone() HostModule {
	out := HostModule{
		AllowedPlugins: slices.Clone(m.AllowedPlugins),
		Allow:          m.Allow,
	}
	if len(m.Sync) > 0 {
		out.Sync = make(map[string]HostSyncFunc, len(m.Sync))
		maps.Copy(out.Sync, m.Sync)
	}
	if len(m.Async) > 0 {
		out.Async = make(map[string]HostAsyncFunc, len(m.Async))
		maps.Copy(out.Async, m.Async)
	}
	return out
}

// ValidateHostModuleName checks that name is a valid, non-reserved custom host module name.
func ValidateHostModuleName(name string) error {
	if name == "" {
		return errors.New("plugin: host module name must not be empty")
	}
	if strings.HasPrefix(name, "bazaar.") || name == "bazaar" {
		return fmt.Errorf("plugin: host module name %q uses reserved bazaar.* namespace", name)
	}
	if _, reserved := reservedLuaModuleNames[name]; reserved {
		return fmt.Errorf("plugin: host module name %q is reserved", name)
	}
	if !hostModuleNamePattern.MatchString(name) {
		return fmt.Errorf("plugin: invalid host module name %q (expected dotted lowercase identifiers)", name)
	}
	return nil
}

// ValidateHostModule checks that name and all registered Sync/Async functions are valid.
func ValidateHostModule(name string, mod HostModule) error {
	if err := ValidateHostModuleName(name); err != nil {
		return err
	}
	for fnName, fn := range mod.Sync {
		if strings.TrimSpace(fnName) == "" {
			return fmt.Errorf("plugin: host module %q has empty sync function name", name)
		}
		if fn == nil {
			return fmt.Errorf("plugin: host module %q sync function %q is nil", name, fnName)
		}
	}
	for fnName, fn := range mod.Async {
		if strings.TrimSpace(fnName) == "" {
			return fmt.Errorf("plugin: host module %q has empty async function name", name)
		}
		if fn == nil {
			return fmt.Errorf("plugin: host module %q async function %q is nil", name, fnName)
		}
		if _, dup := mod.Sync[fnName]; dup {
			return fmt.Errorf("plugin: host module %q defines %q in both Sync and Async", name, fnName)
		}
	}
	return nil
}

// AuthorizedHostModules validates every entry in modules and returns only the subset permitted for info.
func AuthorizedHostModules(modules map[string]HostModule, info PluginInfo) (map[string]HostModule, map[string]struct{}, error) {
	if len(modules) == 0 {
		return nil, nil, nil
	}
	permitted := make(map[string]HostModule)
	names := make(map[string]struct{})
	for name, mod := range modules {
		if err := ValidateHostModule(name, mod); err != nil {
			return nil, nil, err
		}
		if mod.Permits(info) {
			permitted[name] = mod
			names[name] = struct{}{}
		}
	}
	return permitted, names, nil
}

// CandidateHostModuleNames validates every entry in modules and returns the module names
// statically permitted for pluginID (checking AllowedPlugins without evaluating instance-specific
// Allow callbacks, which are enforced against the real InstanceID in startArchiveInstance).
func CandidateHostModuleNames(modules map[string]HostModule, pluginID string) (map[string]struct{}, error) {
	if len(modules) == 0 {
		return nil, nil
	}
	names := make(map[string]struct{}, len(modules))
	for name, mod := range modules {
		if err := ValidateHostModule(name, mod); err != nil {
			return nil, err
		}
		if len(mod.AllowedPlugins) == 0 || slices.Contains(mod.AllowedPlugins, pluginID) {
			names[name] = struct{}{}
		}
	}
	return names, nil
}

func registerHostModule(loop *luatask.Loop, state *moelua.State, info PluginInfo, modName string, mod HostModule) error {
	modCopy := mod.Clone()
	return luatask.WrapError(state.Preload(modName, func(st *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := st.TryNewTable(0, len(modCopy.Sync)+len(modCopy.Async))
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		tblVal := tbl.Value()
		tblPin := st.Pin(tblVal)
		defer tblPin.Release()

		syncNames := make([]string, 0, len(modCopy.Sync))
		for k := range modCopy.Sync {
			syncNames = append(syncNames, k)
		}
		slices.Sort(syncNames)
		for _, fnName := range syncNames {
			fn := modCopy.Sync[fnName]
			luaFn, err := st.TryNewFunc1(modName+"."+fnName, func(cs *moelua.State, args []moelua.Value) (moelua.Value, error) {
				goArgs, convErr := luaArgsToGo(cs, args)
				if convErr != nil {
					return moelua.Nil(), luatask.WrapError(convErr)
				}
				res, callErr := fn(loop.CurrentCallContext(), info, goArgs)
				if callErr != nil {
					return moelua.Nil(), callErr
				}
				v, convErr := luatask.FromGo(cs, res)
				if convErr != nil {
					return moelua.Nil(), luatask.WrapError(convErr)
				}
				return v, nil
			})
			if err != nil {
				return nil, luatask.WrapError(err)
			}
			if err := tbl.SetString(fnName, luaFn); err != nil {
				return nil, luatask.WrapError(err)
			}
		}

		asyncNames := make([]string, 0, len(modCopy.Async))
		for k := range modCopy.Async {
			asyncNames = append(asyncNames, k)
		}
		slices.Sort(asyncNames)
		for _, fnName := range asyncNames {
			fn := modCopy.Async[fnName]
			if err := loop.SetSimpleAsyncMethod(tbl, fnName, modName+"."+fnName, func(cs *moelua.State, args []moelua.Value) (int64, error) {
				goArgs, convErr := luaArgsToGo(cs, args)
				if convErr != nil {
					return 0, luatask.WrapError(convErr)
				}
				callCtx := loop.CurrentCallContext()
				opID, resolve := loop.NewAsyncOp()
				go func() {
					res, callErr := fn(callCtx, info, goArgs)
					if callErr != nil {
						luatask.ResolveErr(resolve, callErr)
						return
					}
					luatask.ResolveValue(resolve, func(rs *moelua.State) (moelua.Value, error) {
						return luatask.FromGo(rs, res)
					})
				}()
				return opID, nil
			}); err != nil {
				return nil, err
			}
		}

		return []moelua.Value{tblVal}, nil
	}))
}

func luaArgsToGo(s *moelua.State, args []moelua.Value) ([]any, error) {
	if len(args) == 0 {
		return nil, nil
	}
	out := make([]any, len(args))
	for i, a := range args {
		v, err := luatask.ToGo(s, a)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}
