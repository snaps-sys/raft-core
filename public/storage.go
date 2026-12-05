package publicInterface

import "errors"

var (
	// Log errors
	LogFull        = errors.New("")
	CommandTooLong = errors.New("")
	// PeerSetErrors
	TooManyPeers  = errors.New("")
	DublicatePeer = errors.New("")
	IsSelfPeer    = errors.New("")
	// StorageErrors
	CommitBeforeBase    = errors.New("")
	CommitBeyondLog     = errors.New("")
	AppliedBeforeBase   = errors.New("")
	AppliedBeyondCommit = errors.New("")
	// CompactErrors
	BeforeBase = errors.New("")
)

type StoredEntry struct {
	Index Index
	Term  Term
	// request is starting from 1, 0 is taken to be the nil value
	Request RequestId
	Command []byte
}

type Log struct {
	Entries    []StoredEntry
	MaxEntries int //L
	MaxCmd     int //C
	Len        uint
	Base       Index
	Base_term  Term
}
