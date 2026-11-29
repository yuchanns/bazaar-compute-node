package bcn

import (
	"context"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

// PluginKind classifies a Lua plugin's domain contract.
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

// PluginInfo identifies the sandboxed Lua plugin instance performing an action or invoking a HostModule.
type PluginInfo struct {
	ID         string
	Kind       PluginKind
	InstanceID string
}

// AccessAction identifies the category of plugin action evaluated by an AccessChecker.
type AccessAction string

const (
	AccessStartup     AccessAction = AccessAction(host.AccessStartup)
	AccessModule      AccessAction = AccessAction(host.AccessModule)
	AccessNetworkHost AccessAction = AccessAction(host.AccessNetworkHost)
	AccessPrivateIP   AccessAction = AccessAction(host.AccessPrivateIP)
	AccessExec        AccessAction = AccessAction(host.AccessExec)
	AccessFSRead      AccessAction = AccessAction(host.AccessFSRead)
	AccessHostAPI     AccessAction = AccessAction(host.AccessHostAPI)
	AccessWebhook     AccessAction = AccessAction(host.AccessWebhook)
	AccessEnv         AccessAction = AccessAction(host.AccessEnv)
)

// AccessRequest describes one plugin startup, module import, or runtime resource access.
type AccessRequest struct {
	Plugin    PluginInfo
	Action    AccessAction
	Target    string
	Host      string
	Workspace string
}

// AccessChecker decides whether a plugin action is permitted.
// Returning nil permits the action; returning a non-nil error rejects it.
// When omitted from bcn.New, all plugin actions are permitted by default.
type AccessChecker func(req AccessRequest) error

func toInternalAccessChecker(fn AccessChecker) host.AccessChecker {
	if fn == nil {
		return nil
	}
	return func(req host.AccessRequest) error {
		return fn(AccessRequest{
			Plugin: PluginInfo{
				ID:         req.PluginID,
				Kind:       PluginKind(req.PluginKind),
				InstanceID: req.InstanceID,
			},
			Action:    AccessAction(req.Action),
			Target:    req.Target,
			Host:      req.Host,
			Workspace: req.Workspace,
		})
	}
}

// HostSyncFunc executes synchronously on the plugin actor's Lua worker.
// Use only for fast, non-blocking calls; use HostAsyncFunc for any blocking I/O or channel waits.
type HostSyncFunc func(ctx context.Context, info PluginInfo, args []any) (any, error)

// HostAsyncFunc executes on a dedicated goroutine while suspending the calling Lua coroutine
// cooperatively via BCN's scheduler so SpaceNet workers are never blocked.
// ctx is canceled when the plugin call times out or the plugin instance stops.
type HostAsyncFunc func(ctx context.Context, info PluginInfo, args []any) (any, error)

// HostModule defines a custom Go-backed Lua module exposed via require("<name>") inside
// sandboxed Lua plugin VMs (registered via WithHostModule).
// Access control, if needed, is configured uniformly via WithAccessChecker (AccessModule)
// or checked directly inside the Go callbacks using info.
type HostModule struct {
	// Sync registers non-blocking Go functions exposed as fields on the module table.
	Sync map[string]HostSyncFunc
	// Async registers coroutine-suspending Go functions exposed as fields on the module table.
	Async map[string]HostAsyncFunc
}

func toInternalHostModule(m HostModule) plugin.HostModule {
	var out plugin.HostModule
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
