package publicInterface

type Transport interface {
	send(to NodeId)
}

type Clock interface {
	now() uint64
	election_timeout() uint64
}
