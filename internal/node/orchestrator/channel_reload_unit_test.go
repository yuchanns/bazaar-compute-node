package orchestrator

import (
	"log/slog"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bridge"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

func TestChannelReplacementSameIdentityDoesNotReportDuplicate(t *testing.T) {
	o := &Orchestrator{
		logger:   slog.New(slog.DiscardHandler),
		events:   bridge.NewEventBus(),
		activity: NewActivityTracker(),
	}
	oldSlot := &channelSlot{
		gen:      1,
		cfg:      config.PluginConfig{ID: "ch-1", PluginID: "channel-telegram"},
		identity: &channel.Identity{ID: "bot-42", Name: "Bot"},
	}
	newSlot := &channelSlot{
		gen: 2,
		cfg: config.PluginConfig{ID: "ch-1", PluginID: "channel-telegram"},
	}
	ar := &agentRuntime{
		id:       "agent-1",
		ctx:      t.Context(),
		channels: map[string]*channelSlot{"ch-1": oldSlot},
	}

	// Synchronous connected event during Connect() on replacement slot while oldSlot
	// is still installed under the same channel ID must NOT be flagged as duplicate.
	o.handleChannelEvent(ar, newSlot, channel.InboundEvent{
		Type:     "connected",
		Identity: &channel.Identity{ID: "bot-42", Name: "Bot"},
	})

	snap := o.activity.links[channelLinkKey{agentID: "agent-1", channelID: "ch-1"}]
	if snap == nil || !snap.connected || snap.lastError != "" {
		t.Fatalf("expected healthy connected status on replacement slot, got %+v", snap)
	}

	// A distinct channel ID with the same plugin + bot identity MUST still be flagged.
	dupSlot := &channelSlot{
		gen: 3,
		cfg: config.PluginConfig{ID: "ch-2", PluginID: "channel-telegram"},
	}
	o.handleChannelEvent(ar, dupSlot, channel.InboundEvent{
		Type:     "connected",
		Identity: &channel.Identity{ID: "bot-42", Name: "Bot"},
	})
	dupSnap := o.activity.links[channelLinkKey{agentID: "agent-1", channelID: "ch-2"}]
	if dupSnap == nil || dupSnap.connected || dupSnap.lastError == "" {
		t.Fatalf("expected duplicate-identity failure on distinct channel ch-2, got %+v", dupSnap)
	}
}

func TestCancelPendingApprovalsScopedByChannelGeneration(t *testing.T) {
	o := &Orchestrator{
		approvals: make(map[string]*pendingApproval),
	}
	oldPA := &pendingApproval{
		promptID:   "apr-old",
		agentID:    "agent-1",
		channelID:  "ch-1",
		channelGen: 1,
		decisionCh: make(chan approvalDecision, 1),
	}
	newPA := &pendingApproval{
		promptID:   "apr-new",
		agentID:    "agent-1",
		channelID:  "ch-1",
		channelGen: 2,
		decisionCh: make(chan approvalDecision, 1),
	}
	o.approvals[oldPA.promptID] = oldPA
	o.approvals[newPA.promptID] = newPA

	// Retiring gen 1 must cancel ONLY oldPA, leaving gen 2's approval untouched.
	o.cancelPendingApprovalsForChannel("agent-1", "ch-1", 1, "channel_stopped")

	select {
	case dec := <-oldPA.decisionCh:
		if dec.approved || dec.reason != "channel_stopped" {
			t.Fatalf("unexpected decision for gen 1 approval: %+v", dec)
		}
	default:
		t.Fatal("expected gen 1 approval to be cancelled")
	}
	select {
	case dec := <-newPA.decisionCh:
		t.Fatalf("gen 2 approval must NOT be cancelled when retiring gen 1; got %+v", dec)
	default:
	}
	if _, ok := o.approvals[newPA.promptID]; !ok {
		t.Fatal("expected gen 2 approval to remain registered")
	}

	// Wildcard channelGen == 0 (full agent shutdown) cancels all remaining approvals for the agent.
	o.cancelPendingApprovalsForChannel("agent-1", "", 0, "channel_stopped")
	select {
	case dec := <-newPA.decisionCh:
		if dec.approved || dec.reason != "channel_stopped" {
			t.Fatalf("unexpected decision for gen 2 approval on full shutdown: %+v", dec)
		}
	default:
		t.Fatal("expected gen 2 approval to be cancelled on full shutdown")
	}
}
