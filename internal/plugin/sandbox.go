package plugin

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// SandboxModule is what the plugin service requires to set up an instance's sandbox;
// the plugin's own code never reaches it.
const SandboxModule = "bcn.sandbox"

// memoryLimit caps the memory a plugin instance's Lua VM may hold.
const memoryLimit = 64 << 20

func sandbox(s *moelua.State, _ []moelua.Value, modules map[string]moelua.GoFunc) ([]moelua.Value, error) {
	names := make(map[string]any, len(modules))
	for name := range modules {
		names[name] = name
	}
	module, err := lualib.Namespace(s, map[string]any{
		"modules":    names,
		"spec":       moelua.GoFunc1(spec),
		"locale":     moelua.GoFunc1(localeAPI),
		"source":     moelua.GoFunc1(source),
		"asset_path": moelua.GoFunc1(assetPath),
		"module":     moelua.GoFunc1(module),
		"call":       moelua.GoFunc1(callCheck),
	})
	if err != nil {
		return nil, err
	}
	return []moelua.Value{module}, nil
}

func lookupActor(s *moelua.State, args []moelua.Value) (*instance, *Registry, *runtime.Actor, error) {
	id, err := lualib.ArgString(s, args, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, nil, nil, err
	}
	reg, ok := From(actor.Node())
	if !ok {
		return nil, nil, nil, errors.New("plugins: .plugins is not running")
	}
	v, ok := reg.instances.Load(id)
	if !ok {
		return nil, nil, nil, fmt.Errorf("plugins: unknown instance %s", id)
	}
	return v.(*instance), reg, actor, nil
}

func lookup(s *moelua.State, args []moelua.Value) (*instance, error) {
	i, _, _, err := lookupActor(s, args)
	return i, err
}

// spec(id) describes the instance and the package file it runs; before plugin code
// executes it caps the VM's memory and registers the service address so startup
// callbacks can use .io.
func spec(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	i, reg, actor, err := lookupActor(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	s.SetMemoryLimit(memoryLimit)
	h := actor.Handle()
	i.handle.Store(h)
	reg.handles.Store(h, i)
	return lualib.Namespace(s, map[string]any{
		"plugin":    i.Plugin,
		"version":   i.plugin.base().lua.Manifest.Version,
		"kind":      string(i.Kind),
		"id":        i.ID,
		"agent":     i.Agent,
		"workspace": i.Workspace,
		"main":      i.plugin.base().lua.Manifest.Main,
	})
}

// source(id, path) is the content of a package file, or nil when there is none.
func source(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	i, err := lookup(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	path, err := lualib.ArgString(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	data, err := fs.ReadFile(i.plugin.base().lua.Files, path)
	if errors.Is(err, fs.ErrNotExist) {
		return moelua.Nil(), nil
	}
	if err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(string(data))
}

// assetPath(id, name) returns the absolute read-only path of a declared package asset.
func assetPath(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	i, err := lookup(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	name, err := lualib.ArgString(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	b := i.plugin.base()
	if b.lua == nil {
		return moelua.Nil(), errors.New("plugin has no Lua manifest")
	}
	p, err := ResolveAssetPath(i.assetDir, b.lua.Manifest.Assets, name)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(p)
}

// module(id, name) is nil when the instance may require host module name, and the
// reason otherwise.
func module(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	i, err := lookup(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	name, err := lualib.ArgString(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if i.grant == nil {
		return moelua.Nil(), nil
	}
	if err := i.grant.Module(name); err != nil {
		return s.TryString(err.Error())
	}
	return moelua.Nil(), nil
}

// callCheck(id, address, cmd, ...) is nil when the instance's grant allows sending or
// calling (address, cmd, ...), and the denial reason otherwise.
func callCheck(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	i, err := lookup(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	if i.grant == nil {
		return moelua.Nil(), nil
	}
	if len(args) < 2 {
		return s.TryString("sandbox: missing target address")
	}
	var addr string
	switch v := args[1]; {
	case v.IsString():
		addr, _ = s.ToString(v)
	case v.IsInt():
		addr = fmt.Sprintf(":%08x", uint32(v.Int()))
	case v.IsNumber():
		addr = fmt.Sprintf(":%08x", uint32(v.Float()))
	default:
		return s.TryString("sandbox: invalid target address")
	}
	if addr == "" {
		return s.TryString("sandbox: invalid target address")
	}
	if len(args) < 3 || !args[2].IsString() {
		return s.TryString("sandbox: missing command")
	}
	cmd, _ := s.ToString(args[2])
	if cmd == "" {
		return s.TryString("sandbox: missing command")
	}

	// Channel and harness instances may invoke their own agent's plugin callbacks
	// without requiring host_api approval.
	if i.Agent != "" && addr == ".agent."+i.Agent {
		if (i.Kind == Channel && slices.Contains([]string{"inbound", "channel_session"}, cmd)) ||
			(i.Kind == Harness && slices.Contains([]string{"request_approval", "turn_event", "harness_expire"}, cmd)) {
			return moelua.Nil(), nil
		}
	}

	// Starlink instances may cancel their own in-flight .ipc calls during shutdown.
	if i.Kind == Starlink && addr == ".ipc" && cmd == "cancel" {
		return moelua.Nil(), nil
	}

	service, method := strings.TrimPrefix(addr, "."), cmd
	if (addr == ".supervisor" && cmd == "remote") || (addr == ".ipc" && cmd == "call") {
		if len(args) < 5 || !args[3].IsString() || !args[4].IsString() {
			return s.TryString("sandbox: malformed remote call")
		}
		service, _ = s.ToString(args[3])
		method, _ = s.ToString(args[4])
		if service == "" || method == "" {
			return s.TryString("sandbox: malformed remote call")
		}
	}
	if err := i.grant.Call(service, method); err != nil {
		return s.TryString(err.Error())
	}
	return moelua.Nil(), nil
}
