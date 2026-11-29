package config_test

import (
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

// Verifies I22: MergePreservingSecrets deletes omitted keys (enabling online `--unset`)
// while preserving writeOnly secrets only when incoming holds an empty or "***" placeholder.
func TestMergePreservingSecretsUnsetAndPlaceholder03Parity(t *testing.T) {
	existing := map[string]any{
		"botToken":     "secret-tok-123",
		"webhookToken": "secret-hook-456",
		"proxyUrl":     "http://proxy.local:8080",
		"timeoutSec":   30,
	}

	// Case 1: Placeholder "***" preserves botToken; omitting proxyUrl and webhookToken deletes them!
	incoming := map[string]any{
		"botToken":   "***",
		"timeoutSec": 60,
	}
	merged := config.MergePreservingSecrets(existing, incoming, []string{"botToken", "webhookToken"})
	if merged["botToken"] != "secret-tok-123" {
		t.Fatalf("expected '***' placeholder to preserve existing writeOnly secret, got %#v", merged["botToken"])
	}
	if _, exists := merged["proxyUrl"]; exists {
		t.Fatalf("expected omitted non-secret key proxyUrl to be deleted (--unset), got %#v", merged["proxyUrl"])
	}
	if _, exists := merged["webhookToken"]; exists {
		t.Fatalf("expected omitted writeOnly key webhookToken to be deleted (--unset), got %#v", merged["webhookToken"])
	}
	if merged["timeoutSec"] != 60 {
		t.Fatalf("expected updated timeoutSec=60, got %#v", merged["timeoutSec"])
	}

	// Case 2: Explicit empty string "" for writeOnly secret preserves existing value.
	mergedEmpty := config.MergePreservingSecrets(existing, map[string]any{
		"botToken": "",
	}, []string{"botToken"})
	if mergedEmpty["botToken"] != "secret-tok-123" {
		t.Fatalf("expected empty placeholder to preserve existing secret, got %#v", mergedEmpty["botToken"])
	}

	// Case 3: New real secret value overwrites existing secret.
	mergedRotated := config.MergePreservingSecrets(existing, map[string]any{
		"botToken": "rotated-tok-999",
	}, []string{"botToken"})
	if mergedRotated["botToken"] != "rotated-tok-999" {
		t.Fatalf("expected rotated secret to overwrite existing, got %#v", mergedRotated["botToken"])
	}
}

// Verifies unmigrated 0.3 string `version = "5"` config gives a clear bcn-migrate hint.
func TestParseTOMLUnmigratedV03ConfigHint(t *testing.T) {
	raw := []byte("version = \"5\"\n[node]\nname = \"legacy\"\n")
	_, err := config.ParseTOML(raw)
	if err == nil {
		t.Fatal("expected error parsing unmigrated 0.3 config")
	}
	if !strings.Contains(err.Error(), "bcn-migrate") {
		t.Fatalf("expected error to hint bcn-migrate, got: %v", err)
	}
}
