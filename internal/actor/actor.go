// Package actor names whoever a runtime answers for: under session mode one
// conversation, under dangerous_individual the agent itself. Which of the two an id
// stands for is settled where it enters the node and then carried in the type.
package actor

type Actor interface {
	ID() string
	actor()
}

// Agent is the agent itself: every conversation it owns is in reach.
type Agent string

// Thread is one conversation, and nothing else is in reach.
type Thread string

func (a Agent) ID() string  { return string(a) }
func (t Thread) ID() string { return string(t) }

func (Agent) actor()  {}
func (Thread) actor() {}
