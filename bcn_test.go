package bcn

import (
	"context"
	"testing"
	"time"
)

func TestNodeAnswersAfterStart(t *testing.T) {
	node, err := New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = node.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		callCtx, callCancel := context.WithTimeout(t.Context(), time.Second)
		res, err := node.sn.Call(callCtx, ".bcn", "ping")
		callCancel()
		if err == nil {
			if len(res) != 1 || res[0] != "pong" {
				t.Fatalf("ping = %v", res)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node did not answer: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
