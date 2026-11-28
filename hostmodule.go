package bcn

import (
	"context"
	"slices"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// PluginKind classifies a Lua plugin's domain contract and sandbox permission boundaries.
type PluginKind string

const (
	KindChannel   PluginKind = PluginKind(plugin.KindChannel)
	KindHarness   PluginKind = PluginKind(plugin.KindHarness)
	KindBridge    PluginKind = PluginKind(plugin.KindBridge)
	KindTheme     PluginKind = PluginKind(plugin.KindTheme)
	KindAuth      PluginKind = PluginKind(plugin.KindAuth)
	KindExtension PluginKind = PluginKind(plugin.KindExtension)
	KindRelay     PluginKind = PluginKind(plugin.KindRelay)
)

// PluginInfo identifies the sandboxed Lua plugin instance invoking a HostModule function.
type PluginInfo struct {
	ID         string
	Kind       PluginKind
	InstanceID string
}

// HostSyncFunc executes synchronously on the plugin actor's Lua worker.
// Use only for fast, non-blocking calls; use HostAsyncFunc for any blocking I/O or channel waits.
type HostSyncFunc func(ctx context.Context, info PluginInfo, args []any) (any, error)

// HostAsyncFunc executes on a dedicated goroutine while suspending the calling Lua coroutine
// cooperatively via BCN's scheduler so SpaceNet workers are never blocked.
// ctx is canceled when the plugin call times out or the plugin instance stops.
type HostAsyncFunc func(ctx context.Context, info PluginInfo, args []any) (any, error)

// HostModule defines a custom Go-backed Lua module exposed via require("<name>") inside
// authorized sandboxed Lua plugin VMs (registered via WithHostModule).
type HostModule struct {
	// AllowedPlugins restricts require("<name>") access to the listed plugin IDs.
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

func toInternalHostModule(m HostModule) plugin.HostModule {
	out := plugin.HostModule{
		AllowedPlugins: slices.Clone(m.AllowedPlugins),
	}
	if m.Allow != nil {
		allowFn := m.Allow
		out.Allow = func(info plugin.PluginInfo) bool {
			return allowFn(PluginInfo{
				ID:         info.ID,
				Kind:       PluginKind(info.Kind),
				InstanceID: info.InstanceID,
			})
		}
	}
	if len(m.Sync) > 0 {
		out.Sync = make(map[string]plugin.HostSyncFunc, len(m.Sync))
		for k, fn := range m.Sync {
			if fn == nil {
				out.Sync[k] = nil
				continue
			}
			f := fn
			out.Sync[k] = func(ctx context.Context, info plugin.PluginInfo, args []any) (any, error) {
				return f(ctx, PluginInfo{
					ID:         info.ID,
					Kind:       PluginKind(info.Kind),
					InstanceID: info.InstanceID,
				}, args)
			}
		}
	}
	if len(m.Async) > 0 {
		out.Async = make(map[string]plugin.HostAsyncFunc, len(m.Async))
		for k, fn := range m.Async {
			if fn == nil {
				out.Async[k] = nil
				continue
			}
			f := fn
			out.Async[k] = func(ctx context.Context, info plugin.PluginInfo, args []any) (any, error) {
				return f(ctx, PluginInfo{
					ID:         info.ID,
					Kind:       PluginKind(info.Kind),
					InstanceID: info.InstanceID,
				}, args)
			}
		}
	}
	return out
}
