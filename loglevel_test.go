package bcn

import (
	"io"
	"log/slog"
	"testing"
)

func TestLogLevelFollowsLogger(t *testing.T) {
	for level, want := range map[slog.Level]string{
		slog.LevelDebug: "debug", slog.LevelInfo: "info", slog.LevelWarn: "warning",
		slog.LevelError: "error", slog.LevelError + 1: "off",
	} {
		logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: level}))
		if got := logLevel(logger); got != want {
			t.Errorf("logLevel(%v) = %q, want %q", level, got, want)
		}
	}
}
