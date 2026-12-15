// Package plugin hosts the channel, harness and starlink plugins an embedder hands the
// node: Lua packages run in a sandboxed service, Go implementations in a native one,
// and the agent services talk to both with the same messages.
package plugin

import (
	"context"
	"io/fs"
	"net/netip"
)

type Kind string

const (
	Channel  Kind = "channel"
	Harness  Kind = "harness"
	Starlink Kind = "starlink"
	Locale   Kind = "locale"
)

// Plugin is a *Lua or a *Go, or a value embedding one of them; the embedding value may
// add Grant to restrict what the plugin does.
type Plugin interface {
	base() base
}

type base struct {
	name, revision string
	kind           Kind
	lua            *Lua
	native         *Go
}

// Manifest is what the node needs to run a Lua package.
type Manifest struct {
	Name    string
	Version string
	Kind    Kind
	// Main is the package file the service runs, such as "main.lua".
	Main string
	// Locales maps BCP 47 languages to package-owned JSON message catalogs.
	Locales map[string]string
	// Assets are package-relative regular file paths unpacked read-only for the plugin.
	Assets []string
}

// Lua is a plugin written in Lua: its manifest and its files. Apply restarts the
// instances of a plugin whose Revision changed.
type Lua struct {
	Manifest Manifest
	Files    fs.FS
	// AssetDir is an optional host-managed read-only directory containing Manifest.Assets.
	// When empty and Manifest.Assets is non-empty, the plugin service unpacks declared
	// assets into a private read-only directory for the lifetime of the loaded revision.
	AssetDir string
	Revision string
}

func (p *Lua) base() base {
	return base{name: p.Manifest.Name, revision: p.Revision, kind: p.Manifest.Kind, lua: p}
}

// Go is a plugin implemented in Go. New serves one instance; peer sends to the node's
// services from that instance.
type Go struct {
	Name     string
	Kind     Kind
	Revision string
	New      func(ctx context.Context, instance Instance, peer Peer) (Handler, error)
}

func (p *Go) base() base {
	return base{name: p.Name, revision: p.Revision, kind: p.Kind, native: p}
}

// Handler answers the commands a Lua plugin's bcn.start table would.
type Handler interface {
	Call(ctx context.Context, command string, args []any) ([]any, error)
	Close() error
}

// Peer reaches the node's services as the instance it was given to.
type Peer interface {
	Send(address string, args ...any) error
	Call(ctx context.Context, address string, args ...any) ([]any, error)
}

// Instance is one running copy of a plugin.
type Instance struct {
	Plugin string
	Kind   Kind
	ID     string
	// Agent and Workspace are the agent the instance serves; empty for starlink.
	Agent     string
	Workspace string
}

// Granter is implemented by a plugin value that restricts what its Lua instances do;
// a plugin without it may do anything.
type Granter interface {
	Grant(Instance) (Grant, error)
}

// Grant answers, for one instance, each thing it asks the node to do.
type Grant interface {
	// Module is asked when the instance requires a host module such as bcn.process.
	Module(name string) error
	// Dial is asked for every connection, redirects included, once the host is resolved.
	Dial(Endpoint) error
	Exec(Command) error
	// Read is asked with the absolute path, symbolic links resolved.
	Read(path string) error
	// Call is asked when starlink forwards a call to a node service.
	Call(service, method string) error
	// Env is asked before an option field is filled from the environment variable
	// the user named in field_env.
	Env(field string) error
}

// Endpoint is a connection to Host, at the address it resolved to.
type Endpoint struct {
	Host string
	Addr netip.AddrPort
}

type Command struct {
	Name string
	Args []string
	Dir  string
	Env  []string
}
