package consensus

// Transport moves peer messages. The driver owns the socket.
// Broadcast implementations must stamp To per peer, for example with
// Outgoing.Envelope(to), never mutate the shared Envelope.
type Transport interface {
	Send(to NodeID, env *Envelope) error
	Broadcast(to []NodeID, env *Envelope) error
	Verify(env *Envelope) bool
}

// Clock is logical time. The core reads it. The harness owns Advance.
type Clock interface {
	Now() Tick
	ElectionTimeout() uint64
}

// StateMachine applies committed commands and owns snapshots.
type StateMachine interface {
	Apply(index Index, command []byte) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore(snapshot []byte) error
}
