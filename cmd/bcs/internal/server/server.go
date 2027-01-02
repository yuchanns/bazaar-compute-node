package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/auth"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/starlink"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/web"
)

// Server wires config, SecretBox, Store, Auth, SpaceNet/Starlink Hub, Web UI, and single-port HTTP/2+h2c/TLS.
type Server struct {
	DataDir string
	Config  config.Config
	Secrets *config.SecretBox
	Store   *store.Store
	Auth    *auth.Manager
	Hub     *starlink.Hub
	Web     *web.Handler
	Logger  *slog.Logger

	httpSrv   *http.Server
	sweepStop context.CancelFunc
	sweepWG   sync.WaitGroup
	closeOnce sync.Once
}

// Options configures Server construction.
type Options struct {
	DataDir string
	Config  *config.Config
	Logger  *slog.Logger
}

// Open initializes all BCS subsystems, ensures the admin account exists, and boots SpaceNet.
func Open(ctx context.Context, opts Options) (*Server, string, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	var cfg config.Config
	if opts.Config != nil {
		cfg = *opts.Config
	} else {
		var err error
		cfg, err = config.Load(opts.DataDir)
		if err != nil {
			return nil, "", err
		}
	}

	box, err := config.OpenSecretBox(opts.DataDir)
	if err != nil {
		return nil, "", fmt.Errorf("open secret box: %w", err)
	}
	st, err := store.Open(ctx, cfg.Database.Driver, cfg.Database.DSN, box)
	if err != nil {
		return nil, "", fmt.Errorf("open store: %w", err)
	}

	authMgr := auth.NewManager(st, box, cfg.Server)
	_, initialAdminPass, created, err := authMgr.EnsureAdmin(ctx)
	if err != nil {
		_ = st.Close()
		return nil, "", fmt.Errorf("ensure admin: %w", err)
	}
	if !created {
		initialAdminPass = ""
	}

	hub, err := starlink.NewHub(st, logger)
	if err != nil {
		_ = st.Close()
		return nil, "", err
	}
	if err := hub.Start(ctx); err != nil {
		_ = st.Close()
		return nil, "", err
	}

	webHandler, err := web.NewHandler(cfg.Server, st, authMgr, hub)
	if err != nil {
		_ = hub.Close(ctx)
		_ = st.Close()
		return nil, "", err
	}

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	protocols.SetUnencryptedHTTP2(true)

	httpSrv := &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           webHandler,
		Protocols:         protocols,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	sweepCtx, sweepCancel := context.WithCancel(context.Background())
	srv := &Server{
		DataDir:   opts.DataDir,
		Config:    cfg,
		Secrets:   box,
		Store:     st,
		Auth:      authMgr,
		Hub:       hub,
		Web:       webHandler,
		Logger:    logger,
		httpSrv:   httpSrv,
		sweepStop: sweepCancel,
	}
	srv.startAuditSweeper(sweepCtx)
	return srv, initialAdminPass, nil
}

func (s *Server) startAuditSweeper(ctx context.Context) {
	keepDays := s.Config.Server.AuditKeepDays
	if keepDays <= 0 {
		keepDays = config.DefaultAuditDays
	}
	s.sweepWG.Add(1)
	go func() {
		defer s.sweepWG.Done()
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cutoff := time.Now().Add(-time.Duration(keepDays) * 24 * time.Hour).UnixMilli()
				sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				s.sweepExpiredAudit(sctx, cutoff, 500)
				cancel()
			}
		}
	}()
}

// sweepExpiredAudit drains multiple bounded batches within ctx's time budget so high-volume
// audit streams catch up cleanly without holding long SQLite write locks.
func (s *Server) sweepExpiredAudit(ctx context.Context, cutoffMs int64, batchLimit int) int64 {
	if batchLimit <= 0 {
		batchLimit = 500
	}
	var total int64
	for ctx.Err() == nil {
		deleted, err := s.Store.SweepAuditBatch(ctx, cutoffMs, batchLimit)
		if err != nil || deleted == 0 {
			return total
		}
		total += deleted
		if deleted < int64(batchLimit) {
			return total
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return total
		case <-timer.C:
		}
	}
	return total
}

// Serve runs the HTTP/HTTPS server on ln until ctx is canceled or Serve fails.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if s.Config.Server.TLSCert != "" && s.Config.Server.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(s.Config.Server.TLSCert, s.Config.Server.TLSKey)
		if err != nil {
			return fmt.Errorf("load tls certificate: %w", err)
		}
		ln = tls.NewListener(ln, &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
			NextProtos:   []string{"h2", "http/1.1"},
		})
	}

	errCh := make(chan error, 1)
	go func() {
		err := s.httpSrv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Close(shutCtx)
		return <-errCh
	}
}

// Close gracefully drains HTTP requests, sends Starlink GOAWAY, stops SpaceNet, and closes the store.
func (s *Server) Close(ctx context.Context) error {
	var firstErr error
	s.closeOnce.Do(func() {
		if s.sweepStop != nil {
			s.sweepStop()
		}
		if s.Hub != nil {
			if err := s.Hub.Close(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if s.httpSrv != nil {
			if err := s.httpSrv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) && firstErr == nil {
				firstErr = err
			}
		}
		s.sweepWG.Wait()
		if s.Store != nil {
			if err := s.Store.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}
