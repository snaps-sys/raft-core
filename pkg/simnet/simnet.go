// Package simnet is a deterministic, in-memory transport for consensus tests.
//
// It replaces real sockets with an envelope queue on logical ticks
// (consensus.Tick). Each envelope gets a delivery tick sampled from a
// seeded PRNG, so the same seed and call sequence replay the same schedule.

package simnet

import (
	"cmp"
	"errors"
	"math"
	"math/rand"
	"slices"
	"sync"

	"github.com/snaps-sys/raft-core/pkg/consensus"
)

var (
	// ErrInvalidDropRate means a rate fell outside [0,1] or was NaN.
	ErrInvalidDropRate = errors.New("drop rate must be in [0,1]")
	// ErrInvalidLatency means max latency was below min latency.
	ErrInvalidLatency = errors.New("max latency must be >= min latency")
	// ErrNilEnvelope means Send or Broadcast got no envelope.
	ErrNilEnvelope = errors.New("nil envelope")
	// ErrUnknownMessage means the envelope carried no consensus message.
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

// Validate reports whether the default link settings are valid.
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

// Validate reports whether the link settings are valid.
func (l Link) Validate() error {
	if err := validRate(l.DropRate); err != nil {
		return err
	}
	if l.MaxLatency < l.MinLatency {
		return ErrInvalidLatency
	}
	return nil
}

// validRate reports whether rate is inside [0, 1].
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

// Network is the virtual network. It implements consensus.Transport, so a
// node cannot tell it apart from a real socket.
//
// The harness drives it from one goroutine. The mutex also keeps shared
// fields race-free if a future core calls Transport from timer goroutines.
// Determinism requires sends in a single order, concurrent sends serialize
// on the mutex in lock-acquisition order.
type Network struct {
	mu sync.Mutex

	rng      *rand.Rand
	defaults Config

	links   map[linkKey]Link
	blocked map[linkKey]bool
	nodes   map[consensus.NodeID]struct{}
	online  map[consensus.NodeID]bool

	now     consensus.Tick
	seq     uint64
	packets []packet
	stats   Stats
}

var _ consensus.Transport = (*Network)(nil)

// New builds a network from cfg. Randomness is a var in the network, so two
// instances with the same seed produce the same delivery schedule.
func New(cfg Config) (*Network, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Network{
		rng:      rand.New(rand.NewSource(cfg.Seed)),
		defaults: cfg,
		links:    make(map[linkKey]Link),
		blocked:  make(map[linkKey]bool),
		nodes:    make(map[consensus.NodeID]struct{}),
		online:   make(map[consensus.NodeID]bool),
	}, nil
}

// Connect registers peers.
func (n *Network) Connect(ids ...consensus.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, id := range ids {
		if _, ok := n.nodes[id]; ok {
			continue
		}
		n.nodes[id] = struct{}{}
		n.online[id] = true
	}
}

// SetOnline models a crash (false) and a restart (true). Packets sent to an
// offline peer are dropped, as they would be on a dead socket.
func (n *Network) SetOnline(id consensus.NodeID, online bool) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.nodes[id]; !ok {
		return ErrUnknownPeer
	}
	n.online[id] = online
	return nil
}

// SetDropRate changes the default drop rate.
func (n *Network) SetDropRate(rate float64) error {
	if err := validRate(rate); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.defaults.DropRate = rate
	return nil
}

// SetLatency changes the default latency bounds.
func (n *Network) SetLatency(min, max uint64) error {
	if max < min {
		return ErrInvalidLatency
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.defaults.MinLatency, n.defaults.MaxLatency = min, max
	return nil
}

// SetLink overrides one direction link. An existing directed link is
// replaced, including its partition state.
func (n *Network) SetLink(from, to consensus.NodeID, link Link) error {
	if err := link.Validate(); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	k := linkKey{from, to}
	n.links[k] = link
	if link.Blocked {
		n.blocked[k] = true
	} else {
		delete(n.blocked, k)
	}
	return nil
}

// ClearLink removes a direction link and its partition state.
func (n *Network) ClearLink(from, to consensus.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	k := linkKey{from, to}
	delete(n.links, k)
	delete(n.blocked, k)
}

// Block cuts one direction. Latency and drop settings stay live in
// links and defaults, Block only records the cut.
func (n *Network) Block(from, to consensus.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[linkKey{from, to}] = true
}

// Unblock restores one direction.
func (n *Network) Unblock(from, to consensus.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blocked, linkKey{from, to})
}

// Partition cuts traffic between two groups in both directions (a symmetric
// partition). Groups may overlap; only cross-group pairs are affected.
func (n *Network) Partition(a, b []consensus.NodeID) {
	for _, from := range a {
		for _, to := range b {
			n.Block(from, to)
			n.Block(to, from)
		}
	}
}

// Heal undoes Partition for the two groups.
func (n *Network) Heal(a, b []consensus.NodeID) {
	for _, from := range a {
		for _, to := range b {
			n.Unblock(from, to)
			n.Unblock(to, from)
		}
	}
}

// PartitionOneWay cuts traffic only from a to b (an asymmetric partition).
// Traffic from b to a is still available.
func (n *Network) PartitionOneWay(a, b []consensus.NodeID) {
	for _, from := range a {
		for _, to := range b {
			n.Block(from, to)
		}
	}
}

// effective merges a stored link override over current defaults, then
// applies partition state.
func (n *Network) effective(k linkKey) Link {
	link := Link{
		DropRate:   n.defaults.DropRate,
		MinLatency: n.defaults.MinLatency,
		MaxLatency: n.defaults.MaxLatency,
	}
	if stored, ok := n.links[k]; ok {
		link = stored
	}
	link.Blocked = n.blocked[k]
	return link
}

// Send queues one envelope. Dropped packets are not errors: a real socket
// would report success for a packet that later vanished in transit.
func (n *Network) Send(to consensus.NodeID, env *consensus.Envelope) error {
	if env == nil {
		return ErrNilEnvelope
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.sendLocked(to, env)
}

// Broadcast sends to every listed peer in sorted order. The caller's
// slice is not mutated and duplicate recipients receive one copy. If a
// recipient is unknown, peers queued before it stay queued.
func (n *Network) Broadcast(to []consensus.NodeID, env *consensus.Envelope) error {
	if env == nil {
		return ErrNilEnvelope
	}
	ids := slices.Clone(to)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, id := range ids {
		cp := *env
		cp.To = id
		if err := n.sendLocked(id, &cp); err != nil {
			return err
		}
	}
	return nil
}

func (n *Network) sendLocked(to consensus.NodeID, env *consensus.Envelope) error {
	if env.Msg == nil || !isKnownMessage(env.Msg) {
		return ErrUnknownMessage
	}
	if _, ok := n.nodes[to]; !ok {
		return ErrUnknownPeer
	}

	k := linkKey{env.From, to}
	link := n.effective(k)
	n.stats.Sent++

	if link.Blocked {
		n.stats.Dropped++
		n.stats.DroppedByPartition++
		return nil
	}
	if !n.online[to] {
		n.stats.Dropped++
		n.stats.DroppedOffline++
		return nil
	}
	if link.DropRate > 0 && n.rng.Float64() < link.DropRate {
		n.stats.Dropped++
		n.stats.DroppedByRate++
		return nil
	}

	span := link.MaxLatency - link.MinLatency
	var offset uint64
	if span == math.MaxUint64 {
		// min 0 and max MaxUint64 span the whole uint64 range.
		offset = n.rng.Uint64()
	} else {
		offset = n.rng.Uint64() % (span + 1)
	}
	delay := consensus.Tick(link.MinLatency + offset)
	deliverAt := n.now + delay
	if deliverAt < n.now {
		deliverAt = consensus.Tick(math.MaxUint64)
	}

	cloned := cloneEnvelope(env)
	cloned.To = to
	n.seq++
	n.packets = append(n.packets, packet{
		seq:       n.seq,
		env:       cloned,
		deliverAt: deliverAt,
	})
	return nil
}

// Advance releases every packet due at or before now. Deliveries are sorted
// by (deliverAt, send sequence), which makes replay exact. The harness
// calls Advance once per tick.
func (n *Network) Advance(now consensus.Tick) []Delivery {
	n.mu.Lock()
	defer n.mu.Unlock()

	if now < n.now {
		now = n.now // logical time never moves backwards
	}
	n.now = now

	var due, pending []packet
	for _, p := range n.packets {
		if p.deliverAt <= now {
			due = append(due, p)
		} else {
			pending = append(pending, p)
		}
	}
	n.packets = pending
	slices.SortFunc(due, func(a, b packet) int {
		if a.deliverAt != b.deliverAt {
			return cmp.Compare(a.deliverAt, b.deliverAt)
		}
		return cmp.Compare(a.seq, b.seq)
	})

	out := make([]Delivery, len(due))
	for i, p := range due {
		out[i] = Delivery{Envelope: p.env, At: p.deliverAt}
		n.stats.Delivered++
	}
	return out
}

// Verify reports whether an envelope is well-formed for this wire version.
func (n *Network) Verify(env *consensus.Envelope) bool {
	if env == nil || env.Msg == nil {
		return false
	}
	if env.Version != consensus.WireVersion {
		return false
	}
	return isKnownMessage(env.Msg)
}

// Stats returns a snapshot of the network counters.
func (n *Network) Stats() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := n.stats
	out.Pending = len(n.packets)
	return out
}

// Pending returns the count of envelopes still in flight.
func (n *Network) Pending() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.packets)
}

func isKnownMessage(msg consensus.Message) bool {
	switch msg.(type) {
	case *consensus.RequestVote, *consensus.VoteReply,
		*consensus.AppendEntries, *consensus.AppendReply,
		*consensus.InstallSnapshot:
		return true
	default:
		return false
	}
}

// cloneEnvelope copies the envelope and its message, so sender edits after
// Send cannot mutate the in-flight copy.
func cloneEnvelope(env *consensus.Envelope) *consensus.Envelope {
	cp := *env
	switch m := env.Msg.(type) {
	case *consensus.RequestVote:
		inner := *m
		cp.Msg = &inner
	case *consensus.VoteReply:
		inner := *m
		cp.Msg = &inner
	case *consensus.AppendReply:
		inner := *m
		cp.Msg = &inner
	case *consensus.AppendEntries:
		inner := *m
		inner.Entries = make([]consensus.StoredEntry, len(m.Entries))
		for i, e := range m.Entries {
			inner.Entries[i] = e
			inner.Entries[i].Command = slices.Clone(e.Command)
		}
		cp.Msg = &inner
	case *consensus.InstallSnapshot:
		inner := *m
		inner.Buffer = slices.Clone(m.Buffer)
		cp.Msg = &inner
	}
	return &cp
}
