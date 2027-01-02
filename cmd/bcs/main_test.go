package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCLIAdminResetAndComputerEnrolList(t *testing.T) {
	home := t.TempDir()

	// Enrol a computer via CLI.
	var out bytes.Buffer
	cmd := newRootCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--home", home, "computer", "enrol", "cli-node"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("computer enrol: %v", err)
	}
	if !strings.Contains(out.String(), "name=cli-node") || !strings.Contains(out.String(), "token=") {
		t.Fatalf("unexpected enrol output: %q", out.String())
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
