// Package logging writes bcn logs with phuslu/log: text or JSON records, optionally
// split by level, into files rotated by size and at local midnight.
package logging

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	phuslog "github.com/phuslu/log"
)

// Config holds the logging options from config.toml.
type Config struct {
	Level         string            `toml:"level"`
	Format        string            `toml:"format"`
	Path          string            `toml:"path"`
	Paths         map[string]string `toml:"paths"`
	RetentionDays int               `toml:"retention_days"`
	MaxSize       int64             `toml:"max_size"`
}

const backupTimeFormat = "2006-01-02T15-04-05.000000000"

var backupTimestamp = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}(?:\.\d+)?$`)

// New returns a logger for cfg and a close function for its files. Without paths every
// level goes to path; paths.warning and paths.error additionally receive their levels
// and above, as phuslu's MultiLevelWriter does.
func New(cfg Config) (*slog.Logger, func() error, error) {
	if cfg.Level == "" {
		cfg.Level = "info"
	}
	if cfg.RetentionDays == 0 {
		cfg.RetentionDays = 7
	}
	if cfg.MaxSize == 0 {
		cfg.MaxSize = 20 << 20
	}
	var files []*daily
	closeAll := func() error {
		var first error
		for _, f := range files {
			if err := f.Close(); err != nil && first == nil {
				first = err
			}
		}
		return first
	}
	open := func(path string) (phuslog.Writer, error) {
		var w io.Writer = os.Stderr
		if path != "" {
			f, err := openDaily(path, cfg.RetentionDays, cfg.MaxSize)
			if err != nil {
				return nil, err
			}
			files = append(files, f)
			w = f
		}
		format := cfg.Format
		if format == "" && path == "" {
			format = "text"
		}
		if format == "text" {
			return &phuslog.ConsoleWriter{Writer: w}, nil
		}
		return phuslog.IOWriter{Writer: w}, nil
	}
	writer, err := open(cfg.Path)
	if err == nil && (cfg.Paths["warning"] != "" || cfg.Paths["error"] != "") {
		multi := &phuslog.MultiLevelWriter{InfoWriter: writer}
		if p := cfg.Paths["warning"]; p != "" && err == nil {
			multi.WarnWriter, err = open(p)
		}
		if p := cfg.Paths["error"]; p != "" && err == nil {
			multi.ErrorWriter, err = open(p)
		}
		writer = multi
	}
	if err != nil {
		closeAll()
		return nil, nil, err
	}
	logger := &phuslog.Logger{Level: phuslog.ParseLevel(cfg.Level), Caller: 1, Writer: writer}
	return logger.Slog(), closeAll, nil
}

// daily is a phuslu FileWriter that also rotates at the first write after local midnight.
type daily struct {
	fw   *phuslog.FileWriter
	next atomic.Int64
}

func openDaily(path string, retentionDays int, maxSize int64) (*daily, error) {
	fw := &phuslog.FileWriter{
		Filename:     path,
		MaxSize:      maxSize,
		MaxBackups:   retentionDays,
		TimeFormat:   backupTimeFormat,
		LocalTime:    true,
		EnsureFolder: true,
		Cleaner:      retention(retentionDays),
	}
	if err := fw.Rotate(); err != nil {
		return nil, err
	}
	d := &daily{fw: fw}
	d.next.Store(nextMidnight(time.Now()))
	return d, nil
}

func nextMidnight(now time.Time) int64 {
	return time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, now.Location()).UnixNano()
}

func (d *daily) Write(p []byte) (int, error) {
	now := time.Now()
	if next := d.next.Load(); now.UnixNano() >= next && d.next.CompareAndSwap(next, nextMidnight(now)) {
		_ = d.fw.Rotate()
	}
	return d.fw.Write(p)
}

func (d *daily) Close() error {
	return d.fw.Close()
}

// retention deletes backups last written before the oldest day kept; the newest backup,
// which is the file being written, is never touched.
func retention(days int) func(filename string, maxBackups int, matches []os.FileInfo) {
	return func(filename string, _ int, matches []os.FileInfo) {
		dir, base := filepath.Dir(filename), filepath.Base(filename)
		ext := filepath.Ext(base)
		prefix := strings.TrimSuffix(base, ext) + "."
		var backups []os.FileInfo
		for _, info := range matches {
			stamp, ok := strings.CutPrefix(info.Name(), prefix)
			if ok && backupTimestamp.MatchString(strings.TrimSuffix(stamp, ext)) {
				backups = append(backups, info)
			}
		}
		if len(backups) <= 1 {
			return
		}
		now := time.Now()
		cutoff := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).AddDate(0, 0, -(days - 1))
		for _, info := range backups[:len(backups)-1] {
			if info.ModTime().Before(cutoff) {
				os.Remove(filepath.Join(dir, info.Name()))
			}
		}
	}
}
