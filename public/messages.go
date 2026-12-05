package publicInterface

const WIRE_VERSION = 1

// global interface for all messages so we can treat them as one type
// used for RequestVote, VoteReply, AppendEntries, AppendReply, InstallSnapshot
type Message interface {
	isMessage()
}

type Envelope struct {
	From    NodeId
	To      NodeId
	Version uint16
	Msg     Message
}

type RequestVote struct {
	Term       Term
	candidate  NodeId
	Last_index Index
	Last_term  Term
	From       NodeId
}

func (rv *RequestVote) isMessage() {}

type VoteReply struct {
	From    NodeId
	Term    Term
	Granted bool
}

func (vr *VoteReply) isMessage() {}

type AppendEntries struct {
	Term          Term
	Leader        NodeId
	Prev_index    Index
	Prev_term     Term
	Entries       EntryRef
	Leader_commit Index
}
type EntryRef struct {
	Index Index
	Term  Term
	// request is starting from 1, 0 is taken to be the nil value
	Request RequestId
	Command []byte
}

func (ae *AppendEntries) isMessage() {}

type AppendReply struct {
	From        NodeId
	Term        Term
	Ok          bool
	Match_index Index
}

func (ar *AppendReply) isMessage() {}

type InstallSnapshot struct {
	Term       Term
	Leader     NodeId
	Last_index Index
	Last_term  Term
	Buffer     []byte
}

func (is *InstallSnapshot) isMessage() {}
