package events

import (
	"testing"

	"github.com/yuchanns/spacenet/runtime"
)

func newService() *service {
	s := &service{events: &Events{}}
	s.events.subs.Store(&[]subscription{})
	return s
}

func (s *service) add(address uint32, pattern, agent string) {
	_ = s.Dispatch(nil, &runtime.Message{Payload: subscribe{subscription: subscription{address: address, pattern: pattern, agent: agent}}})
}

func TestSubscribedByAgent(t *testing.T) {
	s := newService()
	s.add(1, "harness.content.delta", "agent-a")
	s.add(2, "harness.source.", "")
	for _, c := range []struct {
		name, agent string
		want        bool
	}{
		{"harness.content.delta", "agent-a", true},
		{"harness.content.delta", "agent-b", false},
		{"harness.content.delta", "", true},
		{"harness.source.received", "agent-b", true},
		{"harness.source", "", false},
		{"harness.tool.text.delta", "agent-a", false},
	} {
		if got := s.events.subscribed(c.name, c.agent); got != c.want {
			t.Errorf("subscribed(%q, %q) = %v, want %v", c.name, c.agent, got, c.want)
		}
	}
}

func TestSubscriptionsEndWhenTheSubscriberExits(t *testing.T) {
	s := newService()
	s.add(1, "harness.content.delta", "agent-a")
	s.add(2, "harness.content.delta", "agent-b")
	// .plugins forwards an exit as a client message from the exiting service, with no payload
	_ = s.Dispatch(nil, &runtime.Message{Source: 1, Type: runtime.PTypeClient})
	if s.events.subscribed("harness.content.delta", "agent-a") {
		t.Fatal("an exited subscriber is still subscribed")
	}
	if !s.events.subscribed("harness.content.delta", "agent-b") {
		t.Fatal("another subscriber lost its subscription")
	}
}
