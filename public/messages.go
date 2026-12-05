package publicInterface

const WIRE_VERSION = 1

// global interface for all messages so we can treat them as one type
// used for RequestVote, VoteReply, AppendEntries, AppendReply, InstallSnapshot
type Message interface {
	isMessage()
}

type Envelope struct {
	from    NodeId
	to      NodeId
	version uint16
	msg     Message
}

type RequestVote struct {
	term       Term
	candidate  NodeId
	last_index Index
	last_term  Term
	from       NodeId
}

func (rv *RequestVote) isMessage() {}

type VoteReply struct {
	from    NodeId
	term    Term
	granted bool
}

func (vr *VoteReply) isMessage() {}

type AppendEntries struct {
	term          Term
	leader        NodeId
	prev_index    Index
	prev_term     Term
	entries       EntryRef
	leader_commit Index
}
type EntryRef struct {
	index Index
	term  Term
	// request is starting from 1, 0 is taken to be the nil value
	request RequestId
	command []byte
}

func (ae *AppendEntries) isMessage() {}

type AppendReply struct {
	from        NodeId
	term        Term
	ok          bool
	match_index Index
}

func (ar *AppendReply) isMessage() {}

type InstallSnapshot struct {
	term       Term
	leader     NodeId
	last_index Index
	last_term  Term
	buffer     []byte
}

func (is *InstallSnapshot) isMessage() {}
