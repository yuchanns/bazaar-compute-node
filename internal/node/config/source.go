package config

import "context"

// ConfigSource abstracts Node business configuration loading and persistence.
type ConfigSource interface {
	Load(ctx context.Context) (Config, error)
	Save(ctx context.Context, cfg Config, expectedRevision int64) (Config, error)
	Close() error
}

// FileConfigSource implements ConfigSource backed by a local TOML file.
type FileConfigSource struct {
	Store *FileStore
}

func (f *FileConfigSource) Load(_ context.Context) (Config, error) {
	return f.Store.Load()
}

func (f *FileConfigSource) Save(_ context.Context, cfg Config, expectedRevision int64) (Config, error) {
	return f.Store.Save(cfg, expectedRevision)
}

func (*FileConfigSource) Close() error { return nil }

// ConfigPath returns the backing TOML file path for online source matching (0.3 parity F55).
func (f *FileConfigSource) ConfigPath() string {
	if f == nil || f.Store == nil {
		return ""
	}
	return f.Store.Path
}
