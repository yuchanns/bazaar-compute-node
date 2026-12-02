// Package bcn embeds a Bazaar Compute Node in a Go program.
package bcn

import (
	"context"
	"embed"
	"io/fs"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/timer"
)

//go:embed lua
var luaFS embed.FS

// Option configures a Node.
type Option func(*config)

type config struct {
	spacenet []spacenet.Option
}

// Node is a running Bazaar Compute Node.
type Node struct {
	sn *spacenet.Node
}

// New assembles a Node.
func New(opts ...Option) (*Node, error) {
	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}
	services, err := fs.Sub(luaFS, "lua")
	if err != nil {
		return nil, err
	}
	sn, err := spacenet.New(append([]spacenet.Option{
		spacenet.WithFS(services),
		spacenet.WithContrib(timer.Contrib()),
		spacenet.WithStart("bcn"),
	}, cfg.spacenet...)...)
	if err != nil {
		return nil, err
	}
	return &Node{sn: sn}, nil
}

// Run starts the node and blocks until ctx is done.
func (n *Node) Run(ctx context.Context) error {
	if err := n.sn.Start(); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

// Close stops the node.
func (n *Node) Close() error {
	return n.sn.Close()
}
