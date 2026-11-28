package bcn

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// Option configures a Node constructed by New.
type Option func(*nodeOptions) error

type nodeOptions struct {
	homeDir              string
	hostVersion          string
	logger               *slog.Logger
	configSource         ConfigSource
	dbSource             DBSource
	autoMigrate          *bool
	routeEnumerator      func(ctx context.Context) ([]map[string]any, error)
	pluginFS             []fs.FS
	hostModules          map[string]HostModule
	webhookAddr          string
	spaceNet             *spacenet.Node
	spaceNetOptions      []spacenet.Option
	bccBinaryPath        string
	versionCheckInterval time.Duration
	quotaPollInterval    time.Duration
	upgradeRestartFn     func(ctx context.Context, targetVersion string) error
}

// WithHomeDir sets the Node's local working directory (workspaces, attachments, runtime IPC socket, installed plugins).
func WithHomeDir(dir string) Option {
	return func(o *nodeOptions) error {
		o.homeDir = strings.TrimSpace(dir)
		return nil
	}
}

// WithHostVersion sets the host version reported by the Node and checked against plugin min_host_version.
func WithHostVersion(version string) Option {
	return func(o *nodeOptions) error {
		o.hostVersion = strings.TrimSpace(version)
		return nil
	}
}

// WithLogger injects the standard log/slog.Logger used across the orchestrator, audit events, and Lua plugins.
func WithLogger(logger *slog.Logger) Option {
	return func(o *nodeOptions) error {
		o.logger = logger
		return nil
	}
}

// WithConfigSource sets the ConfigSource providing and watching Node business configuration.
func WithConfigSource(src ConfigSource) Option {
	return func(o *nodeOptions) error {
		o.configSource = src
		return nil
	}
}

// WithDBSource sets the DBSource resolving *DB handles (static or dynamically routed via RouteMeta/DBScope).
func WithDBSource(src DBSource) Option {
	return func(o *nodeOptions) error {
		o.dbSource = src
		return nil
	}
}

// WithAutoMigrate controls whether Node.Start runs Dialect.Migrate automatically (default true).
func WithAutoMigrate(enabled bool) Option {
	return func(o *nodeOptions) error {
		v := enabled
		o.autoMigrate = &v
		return nil
	}
}

// WithRouteEnumerator configures an optional multi-tenant route enumerator for background
// unread recovery and reminder scheduling across tenant databases.
func WithRouteEnumerator(fn func(ctx context.Context) ([]map[string]any, error)) Option {
	return func(o *nodeOptions) error {
		o.routeEnumerator = fn
		return nil
	}
}

// WithPluginFS registers one or more compile-time embedded Lua plugins (typically from //go:embed)
// directly in memory without disk installation. May be called multiple times.
// Embedded plugins still undergo full manifest validation, static verification, secret redaction,
// and Lua VM sandboxing.
func WithPluginFS(fsys fs.FS) Option {
	return func(o *nodeOptions) error {
		if fsys == nil {
			return errors.New("bcn: WithPluginFS requires a non-nil fs.FS")
		}
		o.pluginFS = append(o.pluginFS, fsys)
		return nil
	}
}

// WithHostModule registers a custom Go-backed Lua module exposed via require(name) inside
// authorized sandboxed Lua plugin VMs. The reserved "bazaar.*" namespace is rejected.
func WithHostModule(name string, mod HostModule) Option {
	return func(o *nodeOptions) error {
		internalMod := toInternalHostModule(mod)
		if err := plugin.ValidateHostModule(name, internalMod); err != nil {
			return err
		}
		if o.hostModules == nil {
			o.hostModules = make(map[string]HostModule)
		}
		if _, dup := o.hostModules[name]; dup {
			return fmt.Errorf("bcn: duplicate host module %q", name)
		}
		o.hostModules[name] = mod
		return nil
	}
}

// WithWebhookAddr enables an embedded HTTP listener serving channel webhooks at /webhooks/<routeKey>.
func WithWebhookAddr(addr string) Option {
	return func(o *nodeOptions) error {
		o.webhookAddr = strings.TrimSpace(addr)
		return nil
	}
}

// WithSpaceNet attaches an externally managed *spacenet.Node.
// The caller's SpaceNet node must be constructed with all contribs returned by SpaceNetContribs().
func WithSpaceNet(node *spacenet.Node) Option {
	return func(o *nodeOptions) error {
		o.spaceNet = node
		return nil
	}
}

// WithSpaceNetOptions passes extra spacenet.Option values when BCN creates its own SpaceNet node.
func WithSpaceNetOptions(opts ...spacenet.Option) Option {
	return func(o *nodeOptions) error {
		o.spaceNetOptions = append(o.spaceNetOptions, opts...)
		return nil
	}
}

// WithBCCBinaryPath sets the executable path invoked by generated `bcc` shell shims for external CLI harnesses.
func WithBCCBinaryPath(path string) Option {
	return func(o *nodeOptions) error {
		o.bccBinaryPath = strings.TrimSpace(path)
		return nil
	}
}

// WithVersionCheckInterval overrides the host self-update polling interval (negative disables background checks).
func WithVersionCheckInterval(d time.Duration) Option {
	return func(o *nodeOptions) error {
		o.versionCheckInterval = d
		return nil
	}
}

// WithQuotaPollInterval overrides the harness quota polling interval (negative disables background polling).
func WithQuotaPollInterval(d time.Duration) Option {
	return func(o *nodeOptions) error {
		o.quotaPollInterval = d
		return nil
	}
}

// WithUpgradeRestartFunc registers a host-specific callback invoked when `node.upgrade` is requested.
// Embedded hosts have standalone self-upgrade disabled by default unless this callback is supplied.
func WithUpgradeRestartFunc(fn func(ctx context.Context, targetVersion string) error) Option {
	return func(o *nodeOptions) error {
		o.upgradeRestartFn = fn
		return nil
	}
}

// SpaceNetContribs returns the SpaceNet contribs required when supplying a custom *spacenet.Node
// via WithSpaceNet. Pass each returned contrib via spacenet.WithContrib(c).
func SpaceNetContribs() ([]*spacenet.Contrib, error) {
	kernelContrib, err := orchestrator.KernelSpaceNetContrib()
	if err != nil {
		return nil, err
	}
	return []*spacenet.Contrib{
		plugin.SpaceNetContrib(),
		kernelContrib,
	}, nil
}

// AgentSummary is a lightweight runtime status snapshot of one configured agent.
type AgentSummary struct {
	ID        string
	Name      string
	State     string
	Channels  []string
	Harnesses []string
}

// BridgeSummary is a lightweight runtime status snapshot of one configured bridge.
type BridgeSummary struct {
	ID       string
	PluginID string
	State    string
	Error    string
}

// Node is an embeddable Bazaar Compute Node runtime instance.
type Node struct {
	orch        *orchestrator.Orchestrator
	dbSrc       DBSource
	cfgAdapter  *configSourceAdapter
	started     atomic.Bool
	orchStopped atomic.Bool
	closed      atomic.Bool
	stopMu      sync.Mutex
}

// New constructs and validates an embeddable BCN Node without starting background loops yet.
// Call Start(ctx) + Stop(ctx) or Run(ctx), and always release resources with Close().
func New(opts ...Option) (*Node, error) {
	var o nodeOptions
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&o); err != nil {
			return nil, err
		}
	}
	if o.homeDir == "" {
		return nil, errors.New("bcn: HomeDir is required (use bcn.WithHomeDir)")
	}
	if o.configSource == nil {
		return nil, errors.New("bcn: ConfigSource is required (use bcn.WithConfigSource)")
	}
	if o.dbSource == nil {
		return nil, errors.New("bcn: DBSource is required (use bcn.WithDBSource)")
	}

	var internalHostMods map[string]plugin.HostModule
	if len(o.hostModules) > 0 {
		internalHostMods = make(map[string]plugin.HostModule, len(o.hostModules))
		for name, mod := range o.hostModules {
			im := toInternalHostModule(mod)
			if err := plugin.ValidateHostModule(name, im); err != nil {
				return nil, err
			}
			internalHostMods[name] = im
		}
	}

	hostVer := o.hostVersion
	if hostVer == "" {
		hostVer = "0.4.0-dev"
	}
	store := plugin.NewPackageStore(o.homeDir, plugin.HostNode, hostVer)
	for _, fsys := range o.pluginFS {
		if _, err := store.RegisterFS(context.Background(), fsys, internalHostMods); err != nil {
			return nil, fmt.Errorf("bcn: register embedded plugin fs: %w", err)
		}
	}

	verInterval := o.versionCheckInterval
	if verInterval == 0 && o.upgradeRestartFn == nil {
		verInterval = -1
	}
	cfgAdapter := &configSourceAdapter{src: o.configSource}
	orch, err := orchestrator.New(orchestrator.Options{
		HomeDir:              o.homeDir,
		HostVersion:          hostVer,
		BCCBinaryPath:        o.bccBinaryPath,
		Store:                store,
		DBSource:             &dbSourceAdapter{src: o.dbSource},
		AutoMigrate:          o.autoMigrate,
		RouteEnumerator:      o.routeEnumerator,
		ConfigSource:         cfgAdapter,
		HostModules:          internalHostMods,
		SpaceNet:             o.spaceNet,
		SpaceNetOptions:      o.spaceNetOptions,
		WebhookAddr:          o.webhookAddr,
		Logger:               o.logger,
		VersionCheckInterval: verInterval,
		QuotaPollInterval:    o.quotaPollInterval,
		DisableSelfUpgrade:   o.upgradeRestartFn == nil,
		UpgradeRestartFn:     o.upgradeRestartFn,
	})
	if err != nil {
		return nil, err
	}

	return &Node{
		orch:       orch,
		dbSrc:      o.dbSource,
		cfgAdapter: cfgAdapter,
	}, nil
}

func (n *Node) stopOrchestrator(ctx context.Context) error {
	if n == nil || n.orch == nil {
		return nil
	}
	n.stopMu.Lock()
	defer n.stopMu.Unlock()
	if !n.orchStopped.CompareAndSwap(false, true) {
		return nil
	}
	n.started.Store(false)
	return n.orch.Stop(ctx)
}

// Start runs optional schema migration, starts IPC/webhooks/config watching/schedulers,
// reconciles initial agents and bridges, and recovers unread messages.
func (n *Node) Start(ctx context.Context) error {
	if n == nil || n.orch == nil {
		return errors.New("bcn: nil Node")
	}
	if n.closed.Load() {
		return errors.New("bcn: node is closed")
	}
	if err := n.orch.Start(ctx); err != nil {
		return err
	}
	n.started.Store(true)
	return nil
}

// Stop gracefully drains in-flight commands, stops watchers/bridges/agents, and stops the node.
func (n *Node) Stop(ctx context.Context) error {
	if n == nil || n.orch == nil || !n.started.Load() {
		return nil
	}
	return n.stopOrchestrator(ctx)
}

// Run starts the Node, blocks until ctx is canceled, and performs graceful Stop before returning.
func (n *Node) Run(ctx context.Context) error {
	if err := n.Start(ctx); err != nil {
		return err
	}
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return n.Stop(shutdownCtx)
}

// Close stops the Node (if running) and closes its configured DBSource and ConfigSource.
func (n *Node) Close() error {
	if n == nil {
		return nil
	}
	if !n.closed.CompareAndSwap(false, true) {
		return nil
	}
	var firstErr error
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := n.stopOrchestrator(shutdownCtx); err != nil && firstErr == nil {
		firstErr = err
	}
	cancel()
	if n.dbSrc != nil {
		if err := n.dbSrc.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if n.cfgAdapter != nil {
		if err := n.cfgAdapter.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ApplyConfig reconciles nextCfg live without restarting unchanged plugin instances.
func (n *Node) ApplyConfig(ctx context.Context, cfg Config) error {
	if n == nil || n.orch == nil {
		return errors.New("bcn: nil Node")
	}
	return n.orch.ApplyConfig(ctx, toInternalConfig(cfg))
}

// HandleControl invokes a Node control plane method directly in-process (e.g. "reviews.list", "reviews.decide", "node.info").
// Context may carry RouteMeta via WithRouteMeta when operating on a multi-tenant DBSource.
func (n *Node) HandleControl(ctx context.Context, method string, params map[string]any) (any, error) {
	if n == nil || n.orch == nil {
		return nil, errors.New("bcn: nil Node")
	}
	return n.orch.HandleControl(ctx, method, params)
}

// IPCEndpoint returns the local IPC socket or loopback address used by `bcc` sessions.
func (n *Node) IPCEndpoint() string {
	if n == nil || n.orch == nil {
		return ""
	}
	return n.orch.IPCEndpoint()
}

// AdminToken returns the local admin IPC token.
func (n *Node) AdminToken() string {
	if n == nil || n.orch == nil {
		return ""
	}
	return n.orch.AdminToken()
}

// WebhookHandler returns an http.Handler serving channel webhooks at /webhooks/<routeKey>.
func (n *Node) WebhookHandler() http.Handler {
	if n == nil || n.orch == nil {
		return nil
	}
	return n.orch.WebhookHandler()
}

// SpaceNet returns the underlying *spacenet.Node actor runtime.
func (n *Node) SpaceNet() *spacenet.Node {
	if n == nil || n.orch == nil {
		return nil
	}
	return n.orch.SpaceNet()
}

// Agents returns a concise status summary of all running agents.
func (n *Node) Agents(ctx context.Context) []AgentSummary {
	if n == nil || n.orch == nil {
		return nil
	}
	acts := n.orch.SnapshotActivity(ctx, false)
	out := make([]AgentSummary, 0, len(acts))
	for _, a := range acts {
		ch := make([]string, 0, len(a.Channels))
		for _, c := range a.Channels {
			ch = append(ch, c.PluginID)
		}
		h := make([]string, 0, len(a.Runtimes))
		for _, r := range a.Runtimes {
			h = append(h, r.PluginID)
		}
		out = append(out, AgentSummary{
			ID:        a.ID,
			Name:      a.Name,
			State:     a.State,
			Channels:  ch,
			Harnesses: h,
		})
	}
	return out
}

// Bridges returns a concise status summary of all configured bridges.
func (n *Node) Bridges() []BridgeSummary {
	if n == nil || n.orch == nil {
		return nil
	}
	brs := n.orch.SnapshotBridges()
	out := make([]BridgeSummary, 0, len(brs))
	for _, b := range brs {
		out = append(out, BridgeSummary{
			ID:       b.ID,
			PluginID: b.PluginID,
			State:    b.State,
			Error:    b.Error,
		})
	}
	return out
}
