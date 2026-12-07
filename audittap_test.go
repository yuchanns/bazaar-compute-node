package bcn

import (
	"context"
	"sync/atomic"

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
	peer       Peer
	subscribed atomic.Bool
}

func newAuditTap(obs auditObserver) *auditTap { return &auditTap{obs: obs} }

func (a *auditTap) plugin() Option {
	return WithPlugin(&GoPlugin{
		Name: "audit-tap", Kind: KindStarlink, Revision: "1",
		New: func(_ context.Context, _ Instance, peer Peer) (Handler, error) {
			a.peer = peer
			return a, nil
		},
	})
}

func (a *auditTap) ready() bool { return a.subscribed.Load() }

func (a *auditTap) Call(ctx context.Context, command string, args []any) ([]any, error) {
	switch command {
	case "start":
		if _, err := a.peer.Call(ctx, ".audit", "subscribe", "record"); err != nil {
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
