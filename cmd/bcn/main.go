package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/spf13/cobra"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/logging"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/sqlite"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
	"github.com/yuchanns/bazaar-compute-node/contrib/protobuf"
)

var version = "dev"

func main() {
	n := &node{home: os.Getenv("BCN_HOME")}
	if n.home == "" {
		if dir, err := os.UserHomeDir(); err == nil {
			n.home = filepath.Join(dir, ".bcn")
		}
	}
	if err := command(n).ExecuteContext(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func command(n *node) *cobra.Command {
	root := &cobra.Command{
		Use:           "bcn",
		Short:         "Bazaar Compute Node",
		Version:       version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&n.home, "home", n.home, "node home directory ($BCN_HOME, default ~/.bcn)")
	root.AddCommand(&cobra.Command{
		Use:   "run",
		Short: "Run the node in the foreground",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return run(cmd.Context(), n)
		},
	})
	root.AddCommand(agentCommand(n), pluginCommand(n), systemServiceCommand(n), upgradeCommand(n))
	return root
}

func run(ctx context.Context, n *node) error {
	upgrade.CleanupOldExecutable()
	if err := os.MkdirAll(n.home, 0o700); err != nil {
		return err
	}
	source := n.source()
	data, _, err := source.Load(ctx)
	if err != nil {
		return err
	}
	var doc struct {
		Logging logging.Config `toml:"logging"`
	}
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	logger, closeLog, err := logging.New(doc.Logging)
	if err != nil {
		return err
	}
	defer closeLog()
	store, err := sqlite.Open(ctx, filepath.Join(n.home, "node.sqlite3"))
	if err != nil {
		return err
	}
	defer store.Close()
	database := sqlite.Database{DB: store}
	// no instance reads a package yet, so the ones no receipt names can go
	if err := n.plugins().Prune(); err != nil {
		return err
	}
	installed, err := n.plugins().Plugins()
	if err != nil {
		return err
	}
	var node *bcn.Node
	// bcn plugin install, update, approve and remove ask the running node to run what
	// is installed now; plugins.providers returns installed channel/harness contracts.
	pluginsRemote := func(ctx context.Context, r bcn.Request) (any, error) {
		switch r.Method {
		case "apply":
			installed, err := n.plugins().Plugins()
			if err != nil {
				return nil, err
			}
			return nil, node.Apply(ctx, installed...)
		case "providers":
			var lang string
			if len(r.Args) > 1 {
				return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.providers takes at most one argument: lang"}
			}
			hasPositional := len(r.Args) == 1
			if hasPositional && r.Args[0] != nil {
				s, ok := r.Args[0].(string)
				if !ok {
					return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.providers lang must be a string"}
				}
				lang = s
			}
			for k, v := range r.Kwargs {
				if k != "lang" {
					return nil, &bcn.RemoteError{Type: "TypeError", Message: fmt.Sprintf("plugins.providers unexpected keyword argument: %s", k)}
				}
				if hasPositional {
					return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.providers received multiple values for lang"}
				}
				if v != nil {
					s, ok := v.(string)
					if !ok {
						return nil, &bcn.RemoteError{Type: "TypeError", Message: "plugins.providers lang must be a string"}
					}
					lang = s
				}
			}
			if lang == "" {
				cfg, _, err := n.load(ctx)
				if err != nil {
					return nil, err
				}
				lang = cfg.Lang
			}
			return n.plugins().Providers(lang)
		default:
			return nil, &bcn.RemoteError{Type: "LookupError", Message: fmt.Sprintf("unknown plugins.%s", r.Method)}
		}
	}
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancelRun := context.WithCancel(sigCtx)
	defer cancelRun()

	var restartOnce sync.Once
	var restartTimer atomic.Pointer[time.Timer]
	defer func() {
		if t := restartTimer.Load(); t != nil {
			t.Stop()
		}
	}()
	// system-service.status reports that this node is supervised; system-service.restart
	// ends the node gracefully as Ctrl+C does so the host supervisor starts a fresh copy
	// of the installed executable 1 second later.
	systemService := func(_ context.Context, r bcn.Request) (any, error) {
		switch r.Method {
		case "status":
			if len(r.Args) > 0 || len(r.Kwargs) > 0 {
				return nil, &bcn.RemoteError{Type: "TypeError", Message: "system-service.status takes no arguments"}
			}
			return true, nil
		case "restart":
			if len(r.Args) > 0 || len(r.Kwargs) > 0 {
				return nil, &bcn.RemoteError{Type: "TypeError", Message: "system-service.restart takes no arguments"}
			}
			restartOnce.Do(func() {
				restartTimer.Store(time.AfterFunc(50*time.Millisecond, cancelRun))
			})
			return nil, nil
		default:
			return nil, &bcn.RemoteError{Type: "LookupError", Message: fmt.Sprintf("unknown system-service.%s", r.Method)}
		}
	}

	opts := []bcn.Option{
		bcn.WithLogger(logger),
		bcn.WithHome(n.home),
		bcn.WithConfigSource(source),
		bcn.WithDatabase(database, database),
		bcn.WithPlugin(installed...),
		bcn.WithLuaModule(protobuf.ModuleName, protobuf.Load),
		bcn.WithRemote("plugins", pluginsRemote),
	}
	// Only expose system-service.restart when launched by the managed host service
	// so foreground `bcn run` is never terminated without a supervisor to restart it.
	if os.Getenv("BCN_SYSTEM_SERVICE") == "1" {
		opts = append(opts, bcn.WithRemote("system-service", systemService))
	}

	node, err = bcn.New(opts...)
	if err != nil {
		return err
	}
	defer node.Close()

	upgrader := &upgrade.Manager{
		Running: version,
		Logger:  logger,
	}
	watchCtx, cancelWatch := context.WithCancel(runCtx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		upgrader.Watch(watchCtx, time.Hour, func(latest string) {
			node.SetNotice(upgradeNoticeKey, formatUpgradeNotice(latest, upgrade.NormalizeVersion(version)))
		})
	}()
	defer func() {
		cancelWatch()
		<-watchDone
	}()
	return node.Run(runCtx)
}
