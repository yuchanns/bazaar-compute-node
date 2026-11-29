package config

import (
	"context"
	"crypto/sha256"
	"os"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// ConfigSource abstracts Node business configuration loading, live change watching, and saving.
type ConfigSource interface {
	Load(ctx context.Context) (Config, error)
	Watch(ctx context.Context, onChange func(Config)) error
	Save(ctx context.Context, cfg Config, expectedRevision int64) (Config, error)
	Close() error
}

// FileConfigSource implements ConfigSource using a local TOML file with live change polling.
type FileConfigSource struct {
	Store        *FileStore
	PollInterval time.Duration
	Wheel        *timerwheel.Wheel

	mu          sync.Mutex
	watchCancel context.CancelFunc
	lastHash    [32]byte
	hasHash     bool
}

func (f *FileConfigSource) Load(_ context.Context) (Config, error) {
	if raw, err := os.ReadFile(f.Store.Path); err == nil {
		sum := sha256.Sum256(raw)
		f.mu.Lock()
		f.lastHash = sum
		f.hasHash = true
		f.mu.Unlock()
	}
	return f.Store.Load()
}

func (f *FileConfigSource) Watch(ctx context.Context, onChange func(Config)) error {
	f.mu.Lock()
	if f.watchCancel != nil {
		f.watchCancel()
	}
	interval := f.PollInterval
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	if !f.hasHash {
		if raw, err := os.ReadFile(f.Store.Path); err == nil {
			f.lastHash = sha256.Sum256(raw)
			f.hasHash = true
		}
	}
	initHash := f.lastHash
	initHasHash := f.hasHash
	wheel := f.Wheel
	watchCtx, cancel := context.WithCancel(ctx)
	f.watchCancel = cancel
	f.mu.Unlock()

	go func(lastHash [32]byte, hasHash bool) {
		if wheel == nil {
			wheel = timerwheel.StartNew()
			defer wheel.Close()
		} else if err := wheel.Start(); err != nil {
			return
		}
		for {
			if err := wheel.Sleep(watchCtx, interval); err != nil {
				return
			}
			raw, err := os.ReadFile(f.Store.Path)
			if err != nil {
				continue
			}
			sum := sha256.Sum256(raw)
			if hasHash && sum == lastHash {
				continue
			}
			cfg, err := ParseTOML(raw)
			if err != nil {
				continue
			}
			lastHash = sum
			hasHash = true
			f.mu.Lock()
			f.lastHash = sum
			f.hasHash = true
			f.mu.Unlock()
			if onChange != nil {
				onChange(cfg)
			}
		}
	}(initHash, initHasHash)
	return nil
}

func (f *FileConfigSource) Save(_ context.Context, cfg Config, expectedRevision int64) (Config, error) {
	saved, err := f.Store.Save(cfg, expectedRevision)
	if err == nil {
		if raw, rerr := os.ReadFile(f.Store.Path); rerr == nil {
			sum := sha256.Sum256(raw)
			f.mu.Lock()
			f.lastHash = sum
			f.hasHash = true
			f.mu.Unlock()
		}
	}
	return saved, err
}

func (f *FileConfigSource) Close() error {
	f.mu.Lock()
	cancel := f.watchCancel
	f.watchCancel = nil
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}
