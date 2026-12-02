//go:build !windows

package bcc

import (
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestResolveAttachmentsRejectsFIFOWithoutBlocking(t *testing.T) {
	ws := t.TempDir()
	fifo := filepath.Join(ws, "pipe.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := ResolveAttachments(ws, []string{fifo})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "attachment path must identify a regular file") {
			t.Fatalf("ResolveAttachments(fifo) = %v, want regular-file error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ResolveAttachments blocked on FIFO")
	}
}
