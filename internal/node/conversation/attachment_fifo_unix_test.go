//go:build unix

package conversation_test

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
)

func TestValidateAttachmentsRejectsFIFOWithoutBlocking(t *testing.T) {
	ws := t.TempDir()
	fifoPath := filepath.Join(ws, "pipe.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := conversation.ValidateAttachments(ws, []string{fifoPath})
		done <- err
	}()

	select {
	case err := <-done:
		var cmdErr *conversation.CommandError
		if !errors.As(err, &cmdErr) || cmdErr.Code != "INVALID_ATTACHMENTS" {
			t.Fatalf("expected INVALID_ATTACHMENTS for FIFO, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ValidateAttachments blocked on FIFO instead of rejecting via Lstat before os.Open")
	}
}
