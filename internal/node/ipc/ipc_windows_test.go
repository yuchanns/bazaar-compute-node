//go:build windows

package ipc_test

import (
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

func TestWindowsIPCSingleNodeOwnership(t *testing.T) {
	home := t.TempDir()
	srv1, err := ipc.NewServer(home)
	if err != nil {
		t.Fatalf("first IPC server failed: %v", err)
	}

	if srv2, err := ipc.NewServer(home); err == nil {
		_ = srv2.Close()
		_ = srv1.Close()
		t.Fatal("expected second IPC server on same home to fail while first holds ownership lock")
	}

	if err := srv1.Close(); err != nil {
		t.Fatalf("close first IPC server: %v", err)
	}

	srv3, err := ipc.NewServer(home)
	if err != nil {
		t.Fatalf("expected IPC server to succeed after first closed: %v", err)
	}
	_ = srv3.Close()
}
