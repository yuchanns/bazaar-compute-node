package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

func TestCLIAdminResetAndComputerEnrolList(t *testing.T) {
	home := t.TempDir()

	// Listing on a fresh home must not silently initialize admin without printing credentials.
	var out, errOut bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{"--home", home, "computer", "list"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("computer list on fresh home: %v", err)
	}
	if out.Len() != 0 || errOut.Len() != 0 {
		t.Fatalf("fresh computer list should be quiet, got out=%q err=%q", out.String(), errOut.String())
	}

	// Enrol a computer via CLI on fresh home: prints one-time initial admin password to stderr.
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{"--home", home, "computer", "enrol", "cli-node"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("computer enrol: %v", err)
	}
	if !strings.Contains(out.String(), "name=cli-node") || !strings.Contains(out.String(), "token=") {
		t.Fatalf("unexpected enrol output: %q", out.String())
	}
	if !strings.Contains(errOut.String(), "password:") {
		t.Fatalf("expected initial admin password on stderr when enrol initializes admin, got: %q", errOut.String())
	}

	// List computers via CLI.
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", home, "computer", "list"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("computer list: %v", err)
	}
	if !strings.Contains(out.String(), "cli-node") {
		t.Fatalf("expected cli-node in list output: %q", out.String())
	}

	// Reset admin password via CLI.
	out.Reset()
	cmd = newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", home, "admin", "reset-password", "--password", "custom-reset-pw"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("admin reset-password: %v", err)
	}
	if !strings.Contains(out.String(), "custom-reset-pw") {
		t.Fatalf("unexpected reset-password output: %q", out.String())
	}
}

func TestRunPortCollisionPreservesOnlineState(t *testing.T) {
	home := t.TempDir()
	ctx := context.Background()

	// Seed an enrolled computer marked online as if a running BCS instance owns it.
	var out, errOut bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{"--home", home, "computer", "enrol", "live-node"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("computer enrol: %v", err)
	}

	dataDir, err := config.ResolveDataDir(home)
	if err != nil {
		t.Fatalf("ResolveDataDir: %v", err)
	}
	cfg, err := config.Load(dataDir)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	box, err := config.OpenSecretBox(dataDir)
	if err != nil {
		t.Fatalf("OpenSecretBox: %v", err)
	}
	st, err := store.Open(ctx, cfg.Database.Driver, cfg.Database.DSN, box)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	admin, err := st.GetAccountByName(ctx, store.AdminAccountName)
	if err != nil {
		t.Fatalf("GetAccountByName: %v", err)
	}
	comps, err := st.ListAccessibleComputers(ctx, admin)
	if err != nil || len(comps) != 1 {
		t.Fatalf("ListAccessibleComputers = %+v, %v", comps, err)
	}
	if err := st.SetComputerConnectionState(ctx, comps[0].ID, "online", "0.5.0-alpha.1"); err != nil {
		t.Fatalf("SetComputerConnectionState: %v", err)
	}
	_ = st.Close()

	// Occupy the target TCP port before invoking a duplicate `bcs run`.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer occupied.Close()

	dup := newRootCmd()
	dup.SetOut(&out)
	dup.SetErr(&errOut)
	dup.SetArgs([]string{"--home", home, "run", "--listen", occupied.Addr().String()})
	if err := dup.Execute(); err == nil {
		t.Fatal("expected duplicate `bcs run` on occupied port to fail")
	}

	// Verify the running server's online state in the shared DB was NOT clobbered.
	st2, err := store.Open(ctx, cfg.Database.Driver, cfg.Database.DSN, box)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer st2.Close()
	after, err := st2.GetComputer(ctx, comps[0].ID)
	if err != nil {
		t.Fatalf("GetComputer: %v", err)
	}
	if after.Status != "online" {
		t.Fatalf("failed duplicate `bcs run` clobbered online computer status to %q", after.Status)
	}
}
