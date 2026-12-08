//go:build !windows

package tests

import (
	"path/filepath"
	"syscall"
	"testing"
)

func TestInspectRejectsFIFOWithoutBlocking(t *testing.T) {
	node, address, workspace := ioNode(t, nil)
	fifo := filepath.Join(workspace, "pipe.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	res := ioCall(t, node, address, "inspect_path", "pipe.fifo", int64(100))
	if res[0] != true || res[1] != false || res[2] != false || res[4] != false {
		t.Fatalf("fifo inspect = %v, want [true false false false false]", res)
	}
}
