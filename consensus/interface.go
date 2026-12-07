package consensus

import "time"

// Transport moves peer messages between nodes.
type Transport interface {
	send(to NodeID)
}

// Clock supplies the current time and the election timeout.
type Clock interface {
	now() time.Time
	election_timeout() uint64
}

// StateMachine applies committed commands and owns snapshots.
type StateMachine interface {
	apply(index Index, command []byte) []byte
	snapshot() []byte
	restore(bytes []byte) ([]byte, error)
}
