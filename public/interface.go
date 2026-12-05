package publicInterface

type Transport interface {
	send(to NodeId)
}
