// Package bcn embeds a Bazaar Compute Node in a Go program.
package bcn

import (
	"context"
	"embed"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/agentprompt"
	"github.com/yuchanns/bazaar-compute-node/internal/audit"
	"github.com/yuchanns/bazaar-compute-node/internal/bcc"
	nodeconfig "github.com/yuchanns/bazaar-compute-node/internal/config"
	"github.com/yuchanns/bazaar-compute-node/internal/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/events"
	"github.com/yuchanns/bazaar-compute-node/internal/hostio"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/reminders"
)

//go:embed lua
var luaFS embed.FS

// Option configures a Node.
type Option func(*config)

type config struct {
	logger      *slog.Logger
	resolver    Resolver
	dialect     Dialect
	tablePrefix      string
	background       func(job string) []map[string]string
	reminderDispatch reminders.Dispatcher
	source           ConfigSource
	home        string
	language    string
	modules     map[string]moelua.GoFunc
	plugins     []Plugin
	remotes     map[string]Remote
}

// ConfigSource is where the node's configuration lives; the embedder decides.
type ConfigSource = nodeconfig.Source

// WithConfigSource runs the agents configured in source. A change is saved to source
// before it is applied; a source that cannot store refuses changes by failing Save.
func WithConfigSource(source ConfigSource) Option {
	return func(c *config) { c.source = source }
}

// WithLanguage overrides the configuration language; empty uses config, then the OS.
func WithLanguage(language string) Option { return func(c *config) { c.language = language } }

// WithHome is the node's directory: it stores default agent workspaces under
// home/workspaces and serves bcn and bcc on the endpoint home names (home/bcn.sock,
// or a named pipe on Windows). When omitted or empty, New defaults to ~/.bcn via
// os.UserHomeDir.
func WithHome(home string) Option {
	return func(c *config) { c.home = home }
}

// Resolver picks the database for each storage operation from the channel metadata
// it carries; a single-tenant embedder returns the same *sql.DB every time.
type Resolver = db.Resolver

// Dialect adapts the node's SQL, written with ? placeholders, to the embedder's
// database.
type Dialect = db.Dialect

// TxOptioner is implemented by a Dialect value that chooses the sql.TxOptions
// for each storage transaction (for example, returning nil for proxies that reject
// READ ONLY or SET TRANSACTION). Without it, read operations run in read-only
// transactions and writes in read-write ones.
type TxOptioner = db.TxOptioner

// WithDatabase stores data in the databases resolver picks. Creating tables is the
// embedder's job; the node expects the standard BCN table schema.
func WithDatabase(resolver Resolver, dialect Dialect) Option {
	return func(c *config) { c.resolver, c.dialect = resolver, dialect }
}

// WithTablePrefix prefixes every Core storage table name with prefix (for example,
// "app_" maps "messages" to "app_messages"). An empty prefix keeps the default table
// names. A non-empty prefix must match ^[A-Za-z_][A-Za-z0-9_]*$. Creating tables with
// the matching prefix remains the embedder's responsibility.
func WithTablePrefix(prefix string) Option {
	return func(c *config) { c.tablePrefix = prefix }
}

// WithLogger sends service logs and audit events to logger; slog.Default() otherwise.
func WithLogger(logger *slog.Logger) Option {
	return func(c *config) { c.logger = logger }
}

// WithBackgroundMetadata gives background jobs that scan storage without a channel
// request the metadata sets to cover; each job runs once per set. The jobs are
// reminder.frontier, unread.recover and attachments.reconcile. Without it the hook is
// nil and every job runs once with no metadata.
func WithBackgroundMetadata(sets func(job string) []map[string]string) Option {
	return func(c *config) { c.background = sets }
}

// WithReminderDispatcher delegates due-reminder delivery to dispatch instead of
// calling a local .agent.<agentID> service directly. For each (agentID, metadata)
// with due reminders, .reminder calls dispatch; the embedder routes to the node
// that owns agentID and calls reminder.deliver there. Without it, .reminder
// dispatches due batches to local .agent.<agentID> services directly.
func WithReminderDispatcher(dispatch func(ctx context.Context, agentID string, metadata map[string]string) error) Option {
	return func(c *config) { c.reminderDispatch = dispatch }
}

// Plugin is a *LuaPlugin or a *GoPlugin, or a value of the embedder's that embeds one;
// such a value may implement Granter to restrict what the plugin does.
type Plugin = plugin.Plugin

// LuaPlugin is a plugin written in Lua: its manifest and its files.
type LuaPlugin = plugin.Lua

// Manifest is what the node needs to run a LuaPlugin.
type Manifest = plugin.Manifest

// GoPlugin is a plugin implemented in Go; the node talks to it with the messages a
// LuaPlugin's commands receive.
type GoPlugin = plugin.Go

// IncompatiblePlugin records an installed plugin that was skipped because it is
// incompatible with this host, so start and inspect report the incompatibility
// rather than treating it as missing.
type IncompatiblePlugin = plugin.Incompatible

// PluginAPIVersion is the Lua plugin host protocol version supported by this SDK.
const PluginAPIVersion = plugin.APIVersion

// ErrIncompatible reports that a Lua plugin is incompatible with this host.
var ErrIncompatible = plugin.ErrIncompatible

// PluginCompatibilityCode classifies a plugin compatibility check outcome.
type PluginCompatibilityCode = plugin.CompatibilityCode

const (
	PluginCompatibilityCompatible      = plugin.CompatibilityCompatible
	PluginCompatibilityProtocol        = plugin.CompatibilityProtocol
	PluginCompatibilityBCNVersion      = plugin.CompatibilityBCNVersion
	PluginCompatibilityUnsupportedKind = plugin.CompatibilityUnsupportedKind
	PluginCompatibilityInvalidManifest = plugin.CompatibilityInvalidManifest
)

// PluginCompatibility describes whether a Lua plugin can run on a BCN host.
type PluginCompatibility = plugin.Compatibility

// CheckPluginCompatibility evaluates whether m is compatible with hostVersion.
// Pass bcn.Version to check against the running SDK.
func CheckPluginCompatibility(m Manifest, hostVersion string) PluginCompatibility {
	return plugin.CheckCompatibility(m, hostVersion)
}

// Kind is what a plugin is to an agent: a channel, a harness, or starlink.
type Kind = plugin.Kind

const (
	KindChannel  = plugin.Channel
	KindHarness  = plugin.Harness
	KindStarlink = plugin.Starlink
	KindLocale   = plugin.Locale
)

// Handler serves one instance of a GoPlugin.
type Handler = plugin.Handler

// Peer reaches the node's services as one GoPlugin instance.
type Peer = plugin.Peer

// Instance is one running copy of a plugin.
type Instance = plugin.Instance

// Granter is implemented by a plugin value that restricts its Lua instances: Grant is
// asked when an instance starts, and its answer for everything the instance does.
// Without it a plugin may do anything.
type Granter = plugin.Granter

// Grant decides, for one instance, each host module, connection, process, file read
// or write, and node call it asks for.
type Grant = plugin.Grant

// Endpoint is a connection an instance makes, with the address its host resolved to.
type Endpoint = plugin.Endpoint

// Command is a process an instance starts.
type Command = plugin.Command

// Request is one call bcn or bcc makes to the node.
type Request = ipc.Request

// Remote answers the calls to one service in Go.
type Remote = ipc.Handler

// RemoteError is a typed failure returned by a Remote handler.
type RemoteError = ipc.RemoteError

// WithRemote answers the calls bcn and bcc make to service with handler instead of
// the node's own services.
func WithRemote(service string, handler Remote) Option {
	return func(c *config) {
		if c.remotes == nil {
			c.remotes = map[string]Remote{}
		}
		c.remotes[service] = handler
	}
}

// WithLuaModule exposes a Go-backed Lua module to plugins through require(name).
// The application owns the loader; each plugin's Grant.Module still applies.
func WithLuaModule(name string, loader moelua.GoFunc) Option {
	return func(c *config) {
		if c.modules == nil {
			c.modules = make(map[string]moelua.GoFunc)
		}
		c.modules[name] = loader
	}
}

// WithPlugin gives the node plugins to run; the agents name them in their
// configuration.
func WithPlugin(plugins ...Plugin) Option {
	return func(c *config) { c.plugins = append(c.plugins, plugins...) }
}

const (
	shutdownTimeout   = 15 * time.Second
	auditFlushTimeout = 2 * time.Second
)

type noticeEntry struct {
	text string
	seq  int64
}

// Node is a running Bazaar Compute Node.
type Node struct {
	sn            *spacenet.Node
	native        []string
	hasSupervisor bool
	directCall    atomic.Pointer[func(context.Context, Request) (any, error)]
	noticeMu      sync.Mutex
	noticeReady   bool
	noticeSeq     int64
	notices       map[string]noticeEntry
	started       atomic.Bool
	closing       atomic.Bool
	aborted       atomic.Bool
	closeOnce     sync.Once
	closeErr      error
}

// New assembles a Node.
func New(opts ...Option) (*Node, error) {
	cfg := config{logger: slog.Default()}
	for _, opt := range opts {
		opt(&cfg)
	}
	hostVersion := Version
	if err := plugin.Validate(cfg.plugins, hostVersion); err != nil {
		return nil, err
	}
	tables, err := db.NewTables(cfg.tablePrefix)
	if err != nil {
		return nil, err
	}
	contribs, native := services(cfg.logger, cfg.background)
	home := strings.TrimSpace(cfg.home)
	if home == "" {
		dir, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("bcn: resolve home directory: %w", err)
		}
		home = filepath.Join(dir, ".bcn")
	}
	endpoint := ipc.Endpoint(home)
	workspaces := filepath.Join(home, "workspaces")
	contribs = append(contribs, hostio.Contrib(), bcc.Contrib(endpoint))
	native = append(native, plugin.ServiceName, events.ServiceName, hostio.ServiceName, bcc.ServiceName)
	dbEnabled := "off"
	if cfg.resolver != nil {
		ops := slices.Concat(
			messages.Ops(tables),
			reminders.Ops(tables),
			conversation.Ops(workspaces, tables),
		)
		contribs = append(contribs, db.Contrib(cfg.resolver, cfg.dialect, ops))
		native = append(native, db.ServiceName)
		dbEnabled = "on"
	}
	reminderDispatch := "off"
	if cfg.reminderDispatch != nil {
		contribs = append(contribs, reminders.DispatcherContrib(cfg.reminderDispatch))
		native = append(native, reminders.DispatcherServiceName)
		reminderDispatch = "on"
	}
	supervisor := "off"
	if cfg.source != nil {
		data, _, err := cfg.source.Load(context.Background())
		if err != nil {
			return nil, err
		}
		initial, err := nodeconfig.Parse(data)
		if err != nil {
			return nil, err
		}
		if cfg.language == "" {
			cfg.language = initial.Lang
		}
		contribs = append(contribs, nodeconfig.Contrib(cfg.source, initial, workspaces))
		native, supervisor = append(native, nodeconfig.ServiceName), "on"
	}
	contribs = append(contribs, plugin.Contrib(cfg.plugins, cfg.language, cfg.modules, hostVersion))
	node := &Node{native: native, hasSupervisor: supervisor == "on"}
	ipcOpts := []ipc.ServerOption{
		ipc.WithHTTP(func(invoke ipc.Invoke) http.Handler { return bcc.HTTPHandler(bcc.Invoker(invoke), Version) }),
		ipc.WithInternalRemote("bcc", func(invoke ipc.Invoke) ipc.Handler {
			return func(ctx context.Context, r ipc.Request) (any, error) {
				return bcc.HandleRemote(ctx, r.Method, r.Args, bcc.Invoker(invoke), Version)
			}
		}),
		ipc.WithDirectCall(func(fn func(context.Context, Request) (any, error)) {
			node.directCall.Store(&fn)
		}),
	}
	contribs = append(contribs, ipc.Contrib(endpoint, route, cfg.remotes, ipcOpts...))
	native = append(native, ipc.ServiceName)
	node.native = native
	sn, err := spacenet.New(
		spacenet.WithContrib(contribs...),
		spacenet.WithEnv("bcn_db", dbEnabled),
		spacenet.WithEnv("bcn_reminder_dispatch", reminderDispatch),
		spacenet.WithEnv("bcn_supervisor", supervisor),
		spacenet.WithEnv("bcn_log_level", logLevel(cfg.logger)),
		spacenet.WithStart("bcn"),
	)
	if err != nil {
		return nil, err
	}
	node.sn = sn
	return node, nil
}

// logLevel is the lowest level logger records, named as bcn.log names levels; Lua
// services read it once at start and skip formatting messages below it.
func logLevel(logger *slog.Logger) string {
	ctx := context.Background()
	for _, l := range []struct {
		level slog.Level
		name  string
	}{{slog.LevelDebug, "debug"}, {slog.LevelInfo, "info"}, {slog.LevelWarn, "warning"}, {slog.LevelError, "error"}} {
		if logger.Enabled(ctx, l.level) {
			return l.name
		}
	}
	return "off"
}

// services are the template every Lua service starts from with its scripts, and the
// native services the start service launches.
func services(logger *slog.Logger, background func(job string) []map[string]string) ([]*contrib.Contrib, []string) {
	scripts, _ := fs.Sub(luaFS, "lua")
	return []*contrib.Contrib{
		contrib.New("bcn", contrib.WithFS(scripts), contrib.WithPreloads(map[string]moelua.GoFunc{
			lualib.CoreModule:       lualib.Core,
			lualib.BackgroundModule: lualib.Background(background),
			reminders.CoreModule:    reminders.Preload,
			agentprompt.CoreModule:  agentprompt.Preload,
		})),
		audit.Contrib(logger),
		events.Contrib(),
	}, []string{audit.ServiceName}
}

// route sends every remote service to .supervisor, which answers or forwards it.
func route(r ipc.Request) (string, []any) {
	r = encodeAgentValues(r)
	return ".supervisor", []any{"remote", r.Service, r.Method, r.Args, int64(len(r.Args)), r.Kwargs}
}

// encodeAgentValues encodes agent-configuration add/edit payload objects as JSON so
// empty arrays vs empty objects and exact integer values survive the Lua boundary.
func encodeAgentValues(r ipc.Request) ipc.Request {
	if r.Service != "agent-configuration" || !slices.Contains([]string{"add", "edit"}, r.Method) {
		return r
	}
	valIdx := 0
	if r.Method == "edit" {
		valIdx = 1
	}
	if valIdx < len(r.Args) {
		args := slices.Clone(r.Args)
		if raw, err := json.Marshal(args[valIdx]); err == nil {
			args[valIdx] = string(raw)
		}
		r.Args = args
	}
	if r.Kwargs != nil {
		if v, ok := r.Kwargs["values"]; ok {
			kwargs := maps.Clone(r.Kwargs)
			if raw, err := json.Marshal(v); err == nil {
				kwargs["values"] = string(raw)
			}
			r.Kwargs = kwargs
		}
	}
	return r
}

// ErrNodeStopped is wrapped by the error Run returns when the node stops on its own
// because a required core service failed to start.
var ErrNodeStopped = errors.New("bcn: node stopped")

// Run starts the node and blocks until ctx is done or a core service fails to start.
func (n *Node) Run(ctx context.Context) error {
	if err := n.sn.Start(); err != nil {
		n.aborted.Store(true)
		n.sn.Abort()
		return fmt.Errorf("%w: %w", ErrNodeStopped, err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- n.sn.Wait(ctx) }()
	for n.sn.Runtime().Handles().FindName("boot") == 0 {
		select {
		case err := <-waitCh:
			if err == nil && ctx.Err() == nil && !n.closing.Load() {
				n.aborted.Store(true)
				if reason, ok := n.sn.GetEnv("bcn_fatal"); ok && reason != "" {
					return fmt.Errorf("%w: %s", ErrNodeStopped, reason)
				}
				return ErrNodeStopped
			}
			return nil
		case <-time.After(time.Millisecond):
		}
		if n.closing.Load() || ctx.Err() != nil {
			return nil
		}
	}
	for _, name := range n.native {
		if _, err := n.sn.Launch(name, ""); err != nil {
			n.aborted.Store(true)
			n.sn.Abort()
			component := strings.TrimPrefix(name, "bcn_")
			if strings.HasPrefix(err.Error(), component+":") {
				return fmt.Errorf("%w: %w", ErrNodeStopped, err)
			}
			return fmt.Errorf("%w: %s: %w", ErrNodeStopped, component, err)
		}
	}
	if n.closing.Load() || ctx.Err() != nil {
		return nil
	}
	n.started.Store(true)
	if _, err := n.sn.Call(ctx, ".boot", "boot"); err != nil {
		if n.closing.Load() || ctx.Err() != nil {
			return nil
		}
		n.aborted.Store(true)
		n.sn.Abort()
		return fmt.Errorf("%w: bcn: %w", ErrNodeStopped, err)
	}
	if n.hasSupervisor {
		type queuedNotice struct {
			key  string
			text string
			seq  int64
		}
		n.noticeMu.Lock()
		n.noticeReady = true
		var pending []queuedNotice
		for k, e := range n.notices {
			if e.text != "" {
				pending = append(pending, queuedNotice{key: k, text: e.text, seq: e.seq})
			}
		}
		n.noticeMu.Unlock()
		for _, p := range pending {
			n.pushNotice(p.key, p.text, p.seq)
		}
	}
	if err := <-waitCh; err == nil && ctx.Err() == nil && !n.closing.Load() {
		n.aborted.Store(true)
		if reason, ok := n.sn.GetEnv("bcn_fatal"); ok && reason != "" {
			return fmt.Errorf("%w: %s", ErrNodeStopped, reason)
		}
		return ErrNodeStopped
	}
	return nil
}

// SetNotice pushes an in-memory host notice to the node's running agents. Each
// distinct non-empty text for key overwrites any prior value for key and is
// delivered once per actor on its next accepted inbox notice, then removed.
// Calling SetNotice with an unchanged value is a no-op; calling it with an empty
// text clears key.
func (n *Node) SetNotice(key, text string) {
	if n == nil || !n.hasSupervisor {
		return
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return
	}
	text = strings.TrimSpace(text)
	n.noticeMu.Lock()
	if text == "" {
		if _, ok := n.notices[key]; !ok {
			n.noticeMu.Unlock()
			return
		}
		delete(n.notices, key)
	} else {
		if prev, ok := n.notices[key]; ok && prev.text == text {
			n.noticeMu.Unlock()
			return
		}
		if n.notices == nil {
			n.notices = map[string]noticeEntry{}
		}
	}
	n.noticeSeq++
	seq := n.noticeSeq
	if text != "" {
		n.notices[key] = noticeEntry{text: text, seq: seq}
	}
	ready := n.noticeReady
	n.noticeMu.Unlock()
	if ready {
		n.pushNotice(key, text, seq)
	}
}

func (n *Node) pushNotice(key, text string, seq int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = n.sn.Call(ctx, ".supervisor", "set_notice", key, text, seq)
}

// Call invokes a remote service request directly in-process against the running node,
// using the same routing and WithRemote handlers as IPC requests without traversing
// the socket transport.
func (n *Node) Call(ctx context.Context, r Request) (any, error) {
	if n == nil || !n.started.Load() || n.closing.Load() || n.aborted.Load() {
		return nil, errors.New("bcn: the node is not running")
	}
	fn := n.directCall.Load()
	if fn == nil {
		return nil, errors.New("bcn: the node is not running")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	val, err := (*fn)(ctx, r)
	if errors.Is(err, ipc.ErrUnavailable) {
		return nil, errors.New("bcn: the node is not running")
	}
	return val, err
}

// Apply replaces the node's plugins with plugins: instances of a plugin that is gone
// stop, and those of a plugin whose Revision or kind changed start again from it.
func (n *Node) Apply(ctx context.Context, plugins ...Plugin) error {
	reg, ok := plugin.From(n.sn.Runtime())
	if !ok {
		return errors.New("bcn: the node is not running")
	}
	return reg.Apply(ctx, plugins)
}

// Close stops the node gracefully, waiting for services and plugins to finish
// cleanup and flushing pending audit events before tearing down the runtime.
// Any graceful-quit, audit-flush, or runtime-close error is returned.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.closing.Store(true)
		n.noticeMu.Lock()
		n.noticeReady = false
		n.noticeMu.Unlock()
		var errs []error
		if n.started.Load() && !n.aborted.Load() {
			quitCtx, cancelQuit := context.WithTimeout(context.Background(), shutdownTimeout)
			if _, err := n.sn.Call(quitCtx, ".bcn", "quit"); err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					errs = append(errs, fmt.Errorf("bcn: graceful quit timed out after %s: %w", shutdownTimeout, err))
				} else {
					errs = append(errs, fmt.Errorf("bcn: graceful quit failed: %w", err))
				}
			}
			cancelQuit()

			flushCtx, cancelFlush := context.WithTimeout(context.Background(), auditFlushTimeout)
			if _, err := n.sn.Call(flushCtx, ".audit", "flush"); err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					errs = append(errs, fmt.Errorf("bcn: audit flush timed out after %s: %w", auditFlushTimeout, err))
				} else {
					errs = append(errs, fmt.Errorf("bcn: audit flush failed: %w", err))
				}
			}
			cancelFlush()
		}
		if err := n.sn.Close(); err != nil {
			errs = append(errs, err)
		}
		n.closeErr = errors.Join(errs...)
	})
	return n.closeErr
}
