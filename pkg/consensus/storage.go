package consensus

import (
	"errors"
	"math"
	"slices"
)

var (
	// ErrLogFull means the log reached maxEntries.
	ErrLogFull = errors.New("the log reached maxEntries.")
	// ErrCommandTooLong means the command exceeds maxCmd bytes.
	ErrCommandTooLong = errors.New("the command exceeds maxCmd bytes.")
	// ErrNilLog means the log is nil
	ErrNilLog = errors.New("Nil Log")
	// ErrTooManyPeers means the peer set is full.
	ErrTooManyPeers = errors.New("the peer set is full.")
	// ErrDuplicatePeer means the peer is already in the set.
	ErrDuplicatePeer = errors.New("the peer is already in the set.")
	// ErrIsSelfPeer means the node tried to add itself as a peer.
	ErrIsSelfPeer = errors.New("the node tried to add itself as a peer.")
	// ErrCommitBeforeBase means the commit index is below the compacted base.
	ErrCommitBeforeBase = errors.New("the commit index is below the compacted base.")
	// ErrCommitBeyondLog means the commit index is past the last entry.
	ErrCommitBeyondLog = errors.New("the commit index is past the last entry.")
	// ErrAppliedBeforeBase means the applied index is below the compacted base.
	ErrAppliedBeforeBase = errors.New("the applied index is below the compacted base.")
	// ErrAppliedBeyondCommit means the applied index is past the commit index.
	ErrAppliedBeyondCommit = errors.New("the applied index is past the commit index.")
	// ErrTermMismatch means the term at an index does not match.
	ErrTermMismatch = errors.New("the term at an index does not match.")
	// ErrCompactBeforeBase means the compact index is below the base.
	ErrCompactBeforeBase = errors.New("the compact index is below the base.")
	// ErrCompactBeyondLog means the compact index is past the last entry.
	ErrCompactBeyondLog = errors.New("the compact index is past the last entry.")
	// ErrCompactBeyondApply means the compact index is past the applied index.
	ErrCompactBeyondApply = errors.New("the compact index is past the applied index.")
	// ErrVoteNotMember means the vote is not from a member.
	ErrVoteNotMember = errors.New("vote not a member")
	// ErrVoteMismatch means the voteFor is set without hasVote.
	ErrVoteMismatch = errors.New("the voteFor is set without hasVote")
)

// StoredEntry is one log slot. Request is 0 when no client request is attached.
type StoredEntry struct {
	Index Index
	Term  Term
	// RequestID starts at 1. 0 means no client request.
	RequestID RequestID
	Command   []byte
}

// Log is an append-only Raft log with a compacted prefix. Index 0 means no
// entry; the first real entry is 1 unless the log starts from a base.
type Log struct {
	entries []StoredEntry
	// maxEntries is limit L, not cap(entries). cap is allocation: make only
	// guarantees cap >= n, and lazy growth would decouple it from L.
	maxEntries uint
	maxCmd     uint // C => maxCmdBytes
	base       Index
	baseTerm   Term
}

// NewLog returns a log limited to maxEntries entries and maxCmd bytes per
// command. A limit of 0 allows nothing.
func NewLog(maxEntries uint, maxCmd uint) *Log {
	return NewLogWithBase(0, 0, maxEntries, maxCmd)
}

// NewLogWithBase starts the log after a compacted prefix at base with baseTerm.
func NewLogWithBase(base Index, baseTerm Term, maxEntries uint, maxCmd uint) *Log {
	l := &Log{
		entries:    make([]StoredEntry, 0, maxEntries),
		maxEntries: maxEntries,
		maxCmd:     maxCmd,
	}
	l.setBase(base, baseTerm)
	return l
}

// TermAt returns the term stored at index.
func (l *Log) TermAt(index Index) (Term, bool) {
	if index == l.base {
		return l.baseTerm, true
	}
	entry, ok := l.Get(index)
	if !ok {
		return 0, false
	}
	return entry.Term, true
}

// LastTerm returns the term of the last entry, or the base term when empty.
func (l *Log) LastTerm() Term {
	if n := len(l.entries); n > 0 {
		return l.entries[n-1].Term
	}
	return l.baseTerm
}

// LastIndex returns the index of the last entry, or the base when empty.
func (l *Log) LastIndex() Index {
	b := uint64(l.base)
	length := uint64(len(l.entries))

	if b > math.MaxUint64-length {
		return Index(math.MaxUint64)
	}
	return Index(b + length)
}

// Get returns the entry at index and false when index is not in the log.
func (l *Log) Get(index Index) (StoredEntry, bool) {
	if index <= l.base || index > l.LastIndex() {
		return StoredEntry{}, false
	}
	return l.entries[index-l.base-1], true
}

// Append adds command and takes ownership of the slice. The caller must not
// modify command after the call.
func (l *Log) Append(term Term, request RequestID, command []byte) (Index, error) {
	if uint(len(command)) > l.maxCmd {
		return Index(0), ErrCommandTooLong
	}
	if uint(len(l.entries)) >= l.maxEntries {
		return Index(0), ErrLogFull
	}

	se := StoredEntry{
		Index:     l.LastIndex() + 1,
		Term:      term,
		RequestID: request,
		Command:   command,
	}

	l.entries = append(l.entries, se)
	return se.Index, nil
}

// setBase moves the compacted prefix. Only the constructor calls it, before
// any entry exists.
func (l *Log) setBase(index Index, term Term) {
	l.base = index
	l.baseTerm = term
}

// st.Log().CompactTo(IndexBeyondApplied,term) //succeeds and guard bypass

// CompactTo drops entries through index and keeps term as the new base term.
// Unexported like toy pub(crate): Storage.CompactTo is the only entry point,
// so the applied guard cannot be bypassed
func (l *Log) compactTo(index Index, term Term) error {
	if index < l.base {
		return ErrCompactBeforeBase
	}
	if index > l.LastIndex() {
		return ErrCompactBeyondLog
	}
	if idx, ok := l.TermAt(index); !ok || idx != term {
		return ErrTermMismatch
	}
	l.entries = slices.Delete(l.entries, 0, int(index)-int(l.base))
	l.base = index
	l.baseTerm = term
	return nil
}

// TruncateFrom drops index and every entry after it. The base is never
// truncated.
func (l *Log) TruncateFrom(index Index) {
	if index <= l.base || index > l.LastIndex() {
		return
	}
	l.entries = slices.Delete(l.entries, int(index-l.base-1), len(l.entries))
}

// EntriesAfter returns the entries after prev as a slice that aliases the log.
// Copy it if it must outlive the next mutation.
func (l *Log) EntriesAfter(prev Index) []StoredEntry {
	if prev < l.base {
		return nil
	}
	start := prev - l.base
	if int(start) >= len(l.entries) {
		return nil
	}
	return l.entries[start:len(l.entries):len(l.entries)]
}

// Matches reports whether prevIndex and prevTerm match the log at that point.
func (l *Log) Matches(prevIndex Index, prevTerm Term) bool {
	if prevIndex == l.base {
		return prevTerm == l.baseTerm
	}
	entry, ok := l.Get(prevIndex)
	return ok && entry.Term == prevTerm
}

// IsUpToDate reports whether a candidate with the given last entry is at
// least as up to date as this log.
func (l *Log) IsUpToDate(lastIndex Index, lastTerm Term) bool {
	localTerm, localIndex := l.LastTerm(), l.LastIndex()

	return lastTerm > localTerm || (lastTerm == localTerm && lastIndex >= localIndex)
}

// peerSet holds the voters. Self is not a member.
type PeerSet struct {
	ids []NodeID
}

// validate the fixed voter set, Self must not appear
func NewPeerSet(selfId NodeID, ids []NodeID) (*PeerSet, error) {
	p := &PeerSet{
		ids: make([]NodeID, 0, len(ids)),
	}

	for _, id := range ids {
		if id == selfId {
			return &PeerSet{}, ErrIsSelfPeer
		}
		if slices.Contains(p.ids, id) {
			return &PeerSet{}, ErrDuplicatePeer
		}
		p.ids = append(p.ids, id)
	}
	return p, nil
}

// length of ids in peerSet
func (p *PeerSet) Len() int {
	return len(p.ids)
}

// check is ids is empty
func (p *PeerSet) IsEmpty() bool {
	return len(p.ids) == 0
}

// get the majority (cluster size / 2 + 1) of the peers
func (p *PeerSet) Quorum() int {
	return (len(p.ids)+1)/2 + 1
}

// return index of id in peers list
func (p *PeerSet) IndexOf(id NodeID) (int, bool) {
	idx := slices.Index(p.ids, id)
	return idx, idx >= 0
}

// return a copy of peers ids list
func (p *PeerSet) Slice() []NodeID {
	return slices.Clone(p.ids)
}

// storage is the durable raft state plus the volitaile commit
// and applied indices
type Storage struct {
	peers        *PeerSet
	term         Term
	votedFor     NodeID
	hasVote      bool
	log          *Log
	commit       Index
	applied      Index
	version      uint16
	peerVersions []uint16
}

func NewStorage(self NodeID, peers []NodeID, term Term, log *Log) (*Storage, error) {
	if log == nil {
		return nil, ErrNilLog
	}
	return RestoreStorage(self, peers, term, 0, false, log, log.base, log.base)
}

func RestoreStorage(self NodeID,
	peers []NodeID,
	term Term,
	voteFor NodeID,
	hasVote bool,
	log *Log,
	commit Index,
	applied Index) (*Storage, error) {
	return StorageWithVersion(self, peers, term, voteFor, hasVote, log, commit, applied, WireVersion)
}

func StorageWithVersion(
	self NodeID,
	peers []NodeID,
	term Term,
	voteFor NodeID,
	hasVote bool,
	log *Log,
	commit Index,
	applied Index,
	version uint16) (*Storage, error) {
	set, err := NewPeerSet(self, peers)
	if err != nil {
		return nil, err
	}
	if log == nil {
		return nil, ErrNilLog
	}
	if commit < log.base {
		return nil, ErrCommitBeforeBase
	}
	if commit > log.LastIndex() {
		return nil, ErrCommitBeyondLog
	}
	if applied < log.base {
		return nil, ErrAppliedBeforeBase
	}
	if applied > commit {
		return nil, ErrAppliedBeyondCommit
	}
	if hasVote && voteFor != self {
		if _, ok := set.IndexOf(voteFor); !ok {
			return nil, ErrVoteNotMember
		}
	}
	if !hasVote && voteFor != 0 {
		return nil, ErrVoteMismatch
	}

	st := &Storage{
		peers:        set,
		term:         term,
		votedFor:     voteFor,
		hasVote:      hasVote,
		log:          log,
		commit:       commit,
		applied:      applied,
		version:      version,
		peerVersions: make([]uint16, len(peers)),
	}
	for i := range st.peerVersions {
		st.peerVersions[i] = version
	}
	return st, nil
}

// VersionFor returns min(local, peer). Self and unknown peers return the
// local version, matching toy Storage::version_for.
func (s *Storage) VersionFor(peer NodeID) uint16 {
	if i, ok := s.peers.IndexOf(peer); ok {
		return min(s.version, s.peerVersions[i])
	}
	return s.version
}

func (s *Storage) Term() Term {
	return s.term
}
func (s *Storage) VotedFor() NodeID {
	return s.votedFor
}
func (s *Storage) Commit() Index {
	return s.commit
}
func (s *Storage) Applied() Index {
	return s.applied
}
func (s *Storage) Peers() *PeerSet {
	return s.peers
}

// SetPeerVersion records ver clamped to the local version, like toy
// record_peer_version. Unknown peers are ignored.
func (s *Storage) SetPeerVersion(peer NodeID, ver uint16) {
	if i, ok := s.peers.IndexOf(peer); ok {
		s.peerVersions[i] = min(ver, s.version)
	}
}
func (s *Storage) CompactTo(index Index, term Term) error {
	if index > s.applied {
		return ErrCompactBeyondApply
	}
	return s.log.compactTo(index, term)
}
