package tests

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// auditObserver receives every audit record an audit tap sees.
type auditObserver interface {
	observe(record map[string]any)
}

// auditTapConfig runs the audit tap as the node's starlink.
const auditTapConfig = "[[starlink]]\nkind = \"audit-tap\"\n"

// auditTap is a starlink that subscribes to every audit record and hands it to obs;
// the node needs auditTapConfig for it to start.
type auditTap struct {
	obs        auditObserver
	mu         sync.Mutex
	peer       bcn.Peer
	subscribed atomic.Bool
}

func newAuditTap(obs auditObserver) *auditTap { return &auditTap{obs: obs} }

func (a *auditTap) plugin() bcn.Option {
	return bcn.WithPlugin(&bcn.GoPlugin{
		Name: "audit-tap", Kind: bcn.KindStarlink, Revision: "1",
		New: func(_ context.Context, _ bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			a.mu.Lock()
			a.peer = peer
			a.mu.Unlock()
			return a, nil
		},
	})
}

func (a *auditTap) peerRef() bcn.Peer {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.peer
}

func (a *auditTap) ready() bool { return a.subscribed.Load() }

func (a *auditTap) flush(t *testing.T) {
	t.Helper()
	waitFor(t, a.ready)
	if _, err := a.peerRef().Call(t.Context(), ".audit", "flush"); err != nil {
		t.Fatalf("audit flush: %v", err)
	}
}

func (a *auditTap) Call(ctx context.Context, command string, args []any) ([]any, error) {
	switch command {
	case "start":
		if _, err := a.peerRef().Call(ctx, ".audit", "subscribe", "record"); err != nil {
			return nil, err
		}
		a.subscribed.Store(true)
	case "audit":
		if len(args) == 0 {
			break
		}
		if record, ok := lualib.UnpackToGo(args[0]).(map[string]any); ok {
			a.obs.observe(record)
		}
	}
	return nil, nil
}

func (a *auditTap) Close() error { return nil }
