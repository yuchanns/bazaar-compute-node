package main

import (
	"bytes"
	"testing"
)

func TestRootCmdExcludesLegacyMigrateSubcommand(t *testing.T) {
	var out, errOut bytes.Buffer
	root := NewRootCmd(CLIEnv{
		In:     bytes.NewReader(nil),
		Out:    &out,
		ErrOut: &errOut,
		IsTTY:  func() bool { return false },
	})
	for _, sub := range root.Commands() {
		if sub.Name() == "migrate-v03" || sub.Name() == "migrate" {
			t.Fatalf("production bcn binary must not expose legacy migration subcommand %q (lives in cmd/bcn-migrate)", sub.Name())
		}
	}
}
