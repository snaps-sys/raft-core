package consensus

// WireVersion is the peer message version.
const WireVersion uint16 = 1

// Message is the sealed set of peer messages: RequestVote, VoteReply,
// AppendEntries, AppendReply, and InstallSnapshot.
type Message interface {
	isMessage()
}

// Envelope carries one Message between two nodes.
type Envelope struct {
	From    NodeID
	To      NodeID
	Version uint16
	Msg     Message
}

// RequestVote asks for a vote in a term.
type RequestVote struct {
	Term      Term
	LastIndex Index
	LastTerm  Term
	From      NodeID
}

func (rv *RequestVote) isMessage() {}

// VoteReply answers a RequestVote.
type VoteReply struct {
	From    NodeID
	Term    Term
	Granted bool
}

func (vr *VoteReply) isMessage() {}

// AppendEntries carries log entries and the leader commit index.
type AppendEntries struct {
	Term         Term
	Leader       NodeID
	PrevIndex    Index
	PrevTerm     Term
	Entries      []StoredEntry
	LeaderCommit Index
}

func (ae *AppendEntries) isMessage() {}

// AppendReply answers an AppendEntries.
type AppendReply struct {
	From       NodeID
	Term       Term
	OK         bool
	MatchIndex Index
}

func (ar *AppendReply) isMessage() {}

// InstallSnapshot sends a snapshot to a lagging follower.
type InstallSnapshot struct {
	Term      Term
	Leader    NodeID
	LastIndex Index
	LastTerm  Term
	Buffer    []byte
}

func (is *InstallSnapshot) isMessage() {}
