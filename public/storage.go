package publicInterface

import (
	"errors"
	"math"
	"slices"
)

var (
	// Log errors
	ErrLogFull        = errors.New("")
	ErrCommandTooLong = errors.New("")
	// PeerSetErrors
	ErrTooManyPeers  = errors.New("")
	ErrDublicatePeer = errors.New("")
	ErrIsSelfPeer    = errors.New("")
	// StorageErrors
	ErrCommitBeforeBase    = errors.New("")
	ErrCommitBeyondLog     = errors.New("")
	ErrAppliedBeforeBase   = errors.New("")
	ErrAppliedBeyondCommit = errors.New("")
	// CompactErrors
	ErrTermMismatch       = errors.New("")
	ErrCompactBeforeBase  = errors.New("")
	ErrCompactBeyondLog   = errors.New("")
	ErrCompactBeyondApply = errors.New("")
)

type StoredEntry struct {
	index Index
	term  Term
	// request is starting from 1, 0 is taken to be the nil value
	request RequestId
	command []byte
}

func (se *StoredEntry) GetTerm() Term {
	return se.term
}

type Log struct {
	// len = active entries, cap = maxEntries (L)
	entries   []StoredEntry
	maxCmd    uint //C => maxCmdBytes (C)
	base      Index
	base_term Term
}

func (l *Log) New(maxc uint) {
	l.NewWithBase(Index(0), Term(0), maxc)
}
func (l *Log) NewWithBase(base Index, base_term Term, maxc uint) {
	l.base = base
	l.base_term = base_term
	l.entries = []StoredEntry{}
}
func (l *Log) TermAt(index Index) (Term, bool) {
	if index == l.base {
		return l.base_term, true
	} else {
		for _, e := range l.entries {
			if e.GetTerm() == Term(index) {
				return e.GetTerm(), true
			}
		}
	}
	return Term(0), false
}
func (l *Log) LastTerm() Term {
	length := len(l.entries)
	if length == 0 {
		return l.base_term
	} else {
		return l.entries[length-1].term
	}
}
func (l *Log) LastIndex() Index {
	b := uint64(l.base)
	length := uint64(len(l.entries))

	if b > math.MaxUint64-length {
		return Index(math.MaxUint64)
	}
	return Index(b + length)
}
func (l *Log) Get(index Index) (StoredEntry, bool) {
	if index <= l.base || index > l.LastIndex() {
		return StoredEntry{}, false
	}
	return l.entries[index-l.base-1], false
}

func (l *Log) Append(term Term, request RequestId, command []byte) (Index, error) {
	if len(command) > int(l.maxCmd) {
		return Index(0), ErrCommandTooLong
	}
	if len(l.entries) > cap(l.entries) {
		return Index(0), ErrLogFull
	}

	se := StoredEntry{
		index:   Index(l.base + l.LastIndex() + 1),
		term:    term,
		request: request,
		command: command,
	}

	l.entries = append(l.entries, se)
	return se.index, nil
}

func (l *Log) SetBase(index Index, term Term) {
	l.base = index
	l.base_term = term
}

// removes entries from the log
func (l *Log) CompactTo(index Index, term Term) error {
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
	l.base_term = term
	return nil
}

func (l *Log) TruncateFrom(index Index) {
	if index < l.base {
		return
	}
	if index > l.LastIndex() {
		return
	}
	l.entries = slices.Delete(l.entries, int(index), len(l.entries))
}

// Valid until the next mutation, clone the slice, not the bytes; if it must outlive the step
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
func (l *Log) Matches(prevIndex Index, prevTerm Term) bool {
	if prevIndex == l.base {
		return prevTerm == l.base_term
	} else {
		e, ok := l.Get(prevIndex)
		return ok && e.term == prevTerm
	}
}
func (l *Log) IsUpToDate(lastIndex Index, lastTerm Term) bool {
	localTerm, localIndex := l.LastTerm(), l.LastIndex()

	return lastTerm > localTerm || (lastTerm == localTerm && lastIndex >= localIndex)
}

// peerSet holds the voters. Self is not a member.
