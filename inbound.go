package bcn

import (
	"context"
	"errors"
	"fmt"
)

// Inbound error codes returned by DeliverInbound when an agent does not commit an
// inbound message.
const (
	ErrCodeChannelNotReady = "CHANNEL_NOT_READY"
	ErrCodeChannelStopping = "CHANNEL_STOPPING"
	ErrCodeInvalidInbound  = "INVALID_INBOUND"
	ErrCodeInboundFailed   = "INBOUND_FAILED"
)

// InboundReceipt confirms that an inbound message's storage transaction has committed.
// Created is false when the message matched an already persisted record (duplicate
// provider identity or an already delivered outbound echo).
type InboundReceipt struct {
	MessageID        string
	Seq              string
	ThreadID         string
	ChannelSessionID string
	Created          bool
}

// InboundError is a structured error returned by an agent when DeliverInbound does not
// commit the message.
type InboundError struct {
	Code    string
	Message string
}

func (e *InboundError) Error() string {
	if e.Code == "" {
		return "bcn: " + e.Message
	}
	return fmt.Sprintf("bcn: %s: %s", e.Code, e.Message)
}

// DeliverInbound delivers an inbound message from a Go channel plugin to agentID and
// waits until the agent's storage transaction commits. Post-commit work (attachment
// downloads, unreviewed replies, and runtime execution) continues asynchronously
// after the receipt is returned.
func DeliverInbound(ctx context.Context, peer Peer, agentID string, message map[string]any) (InboundReceipt, error) {
	if peer == nil {
		return InboundReceipt{}, errors.New("bcn: peer is nil")
	}
	if agentID == "" {
		return InboundReceipt{}, errors.New("bcn: agent id is empty")
	}
	if message == nil {
		return InboundReceipt{}, &InboundError{Code: ErrCodeInvalidInbound, Message: "inbound message is nil"}
	}
	res, err := peer.Call(ctx, ".agent."+agentID, "inbound", message)
	if err != nil {
		return InboundReceipt{}, err
	}
	if len(res) == 0 {
		return InboundReceipt{}, errors.New("bcn: empty inbound reply")
	}
	status, _ := res[0].(string)
	switch status {
	case "ok":
		if len(res) < 2 {
			return InboundReceipt{}, errors.New("bcn: inbound receipt missing")
		}
		m, ok := res[1].(map[any]any)
		if !ok {
			return InboundReceipt{}, fmt.Errorf("bcn: unexpected inbound receipt type %T", res[1])
		}
		receipt := InboundReceipt{
			MessageID:        inboundString(m, "message_id"),
			Seq:              inboundString(m, "seq"),
			ThreadID:         inboundString(m, "thread_id"),
			ChannelSessionID: inboundString(m, "channel_session_id"),
			Created:          inboundBool(m, "created"),
		}
		if receipt.MessageID == "" {
			return InboundReceipt{}, errors.New("bcn: inbound receipt missing message_id")
		}
		return receipt, nil
	case "error":
		msg := "inbound delivery failed"
		if len(res) >= 2 {
			if s, ok := res[1].(string); ok && s != "" {
				msg = s
			}
		}
		code := ErrCodeInboundFailed
		if len(res) >= 3 {
			if s, ok := res[2].(string); ok && s != "" {
				code = s
			}
		}
		return InboundReceipt{}, &InboundError{Code: code, Message: msg}
	default:
		return InboundReceipt{}, fmt.Errorf("bcn: unexpected inbound reply status %q", status)
	}
}

func inboundString(m map[any]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func inboundBool(m map[any]any, key string) bool {
	v, _ := m[key].(bool)
	return v
}
