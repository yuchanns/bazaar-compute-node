// Package bcn embeds a Bazaar Compute Node in a Go program.
package bcn

import (
	"context"
	"embed"
	"io/fs"
	"log/slog"
	"strings"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/audit"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/bazaar-compute-node/internal/timer"
)

//go:embed lua
var luaFS embed.FS

// Option configures a Node.
type Option func(*config)

type config struct {
	logger   *slog.Logger
	resolver Resolver
	dialect  Dialect
}

// Resolver picks the database for each storage operation from the channel metadata
// it carries; a single-tenant embedder returns the same *sql.DB every time.
type Resolver = db.Resolver

// Dialect adapts the node's SQL, written with ? placeholders, to the embedder's
// database.
type Dialect = db.Dialect

// WithDatabase stores data in the databases resolver picks. Creating tables is the
// embedder's job; the node expects 0.3's table shapes.
func WithDatabase(resolver Resolver, dialect Dialect) Option {
	return func(c *config) { c.resolver, c.dialect = resolver, dialect }
}

// WithLogger sends service logs and audit events to logger; slog.Default() otherwise.
func WithLogger(logger *slog.Logger) Option {
	return func(c *config) { c.logger = logger }
}

// Node is a running Bazaar Compute Node.
type Node struct {
	sn *spacenet.Node
}

// New assembles a Node.
func New(opts ...Option) (*Node, error) {
	cfg := config{logger: slog.Default()}
	for _, opt := range opts {
		opt(&cfg)
	}
	contribs, native := services(cfg.logger)
	if cfg.resolver != nil {
		contribs = append(contribs, db.Contrib(cfg.resolver, cfg.dialect, nil))
		native = append(native, db.ServiceName)
	}
	sn, err := spacenet.New(
		spacenet.WithContrib(contribs...),
		spacenet.WithEnv("bcn_native", strings.Join(native, " ")),
		spacenet.WithStart("bcn"),
	)
	if err != nil {
		return nil, err
	}
	return &Node{sn: sn}, nil
}

// services are the template every Lua service starts from with its scripts, and the
// native services the start service launches.
func services(logger *slog.Logger) ([]*contrib.Contrib, []string) {
	scripts, _ := fs.Sub(luaFS, "lua")
	return []*contrib.Contrib{
		contrib.New("bcn", contrib.WithFS(scripts), contrib.WithPreload(lualib.CoreModule, lualib.Core)),
		timer.Contrib(),
		audit.Contrib(logger),
	}, []string{timer.ServiceName, audit.ServiceName}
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
