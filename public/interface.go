package publicInterface

import "time"

type Transport interface {
	send(to NodeId)
}

type Clock interface {
	now() time.Time
	election_timeout() uint64
}

type StateMachine interface {
	apply(index Index, command []byte) []byte
	snapshot() []byte
	restore(bytes []byte) ([]byte, error)
}
