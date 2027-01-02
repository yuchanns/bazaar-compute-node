package main

import (
	"bytes"
	"strings"
	"testing"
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
