// Package simnet is a determenistic, in-memory transport for consensus tests.
//
// It replaces real sockets with a queue of envelopes, Whit Logical time.
// (consensus.Tick): every envelope gets a delivery tick sampled from a seeded
// PRNG, so a failed test can be replayed byte-for-byte with the same seed.

package simnet

import (
	"errors"
	"math"
	
	"github.com/snaps-sys/raft-core/pkg/consensus"
)

var (
	// ErrInvalidDropRate means a rate fell outside [0,1] or was NaN.
	ErrInvalidDropRate = errors.New("drop rate must be in [0,1]")
	// ErrInvalidLatency means max latency was below min latency.
	ErrInvalidLatency = errors.New("max latency must be >= min latency")
	// ErrNilEnvelope means Send or Broadcast got no envelope.
	ErrNilEnvelope = errors.New("nil envelope")
	// ErrUnknownMessage means the envelope carried no consensus message,which in consensus/messages.go.
	ErrUnknownMessage = errors.New("unknown message type")
	// ErrUnknownPeer means the peer was not connected in the network.
	ErrUnknownPeer = errors.New("peer is not connected")
)

// Config is the default linking behaviour
type Config struct {
	Seed       int64
	MinLatency uint64
	MaxLatency uint64
	DropRate   float64
}

// Validate: validates if global link settings aren't wrong .
func (c Config) Validate() error {
	if err := validRate(c.DropRate); err != nil {
		return err
	}
	if c.MaxLatency < c.MinLatency {
		return ErrInvalidLatency
	}
	return nil
}

// Link is a per-direction override of the default link behaviour.
// Blocked drops everything from 'from' to 'to' without consulting DropRate.
// A Link is always explicit: its zero value means "instant, no loss".
type Link struct {
	Blocked    bool
	DropRate   float64
	MinLatency uint64
	MaxLatency uint64
}

// Link validator .
func (l Link) Validate() error {
	if err := validRate(l.DropRate); err != nil {
		return err
	}
	if l.MaxLatency < l.MinLatency {
		return ErrInvalidLatency
	}
	return nil
}

// the rating should be from 0 to 1
func validRate(rate float64) error {
	if math.IsNaN(rate) || rate < 0 || rate > 1 {
		return ErrInvalidDropRate
	}
	return nil
}

// Delivery is an envelope whose delay has elapsed. At is the tick on which
// the envelope was scheduled to arrive; it can be earlier than the tick the
// harness observed if the harness skipped a tick.
type Delivery struct {
	Envelope *consensus.Envelope
	At       consensus.Tick
}

// Stats is a snapshot of the network counters.
type Stats struct {
	Sent               uint64
	Delivered          uint64
	Dropped            uint64
	DroppedByRate      uint64
	DroppedByPartition uint64
	DroppedOffline     uint64
	Pending            int
}

type linkKey struct {
	from consensus.NodeID
	to   consensus.NodeID
}

type packet struct {
	seq       uint64
	env       *consensus.Envelope
	deliverAt consensus.Tick
}
