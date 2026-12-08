// Package consensus implements the cft Raft core.
package consensus

import "math"

// NodeID identifies a Raft peer.
type NodeID uint64

// Term is a logical election epoch. It never decreases.
type Term uint64

// Index is a log slot. Index 0 means no entry.
type Index uint64

// RequestID identifies a client request. 0 means no request.
type RequestID uint64

// Tick is logical time. No wall clock enters the core.
type Tick uint64

// Next returns the next term and false at the cap, so an election cannot
// reuse a term.
func (t Term) Next() (Term, bool) {
	if t == Term(math.MaxUint64) {
		return t, false
	}
	return t + 1, true
}
