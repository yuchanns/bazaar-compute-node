package ipc

import (
	"os"
	"runtime"
	"strings"
	"testing"
)

func TestClaimExclusiveAndHandoff(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-claim-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	endpoint := Endpoint(home)

	checkRejected := func(err error, context string) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: succeeded, want rejection", context)
		}
		if runtime.GOOS != "windows" && !strings.Contains(err.Error(), "served by another node") {
			t.Fatalf("%s: unexpected error %v", context, err)
		}
	}

	release, err := Claim(endpoint)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	_, err = Claim(endpoint)
	checkRejected(err, "second Claim while held")

	// Early release frees the endpoint cleanly (simulating startup failure before server Init).
	release()
	release()

	release2, err := Claim(endpoint)
	if err != nil {
		t.Fatalf("Claim after release: %v", err)
	}
	l, err := takeOrListen(endpoint)
	if err != nil {
		release2()
		t.Fatalf("takeOrListen: %v", err)
	}
	// Once handed off, release2 must not close the active listener.
	release2()
	_, err = Claim(endpoint)
	if err == nil {
		l.Close()
	}
	checkRejected(err, "Claim while handed-off listener active")

	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	release3, err := Claim(endpoint)
	if err != nil {
		t.Fatalf("Claim after listener close: %v", err)
	}
	release3()
}
