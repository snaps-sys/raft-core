package simnet

import (
	"testing"

	"github.com/snaps-sys/raft-core/pkg/consensus"
)

func testConfig(seed int64, min, max uint64, drop float64) Config {
	return Config{Seed: seed, MinLatency: min, MaxLatency: max, DropRate: drop}
}

func vote(from, to consensus.NodeID, term consensus.Term) *consensus.Envelope {
	return &consensus.Envelope{
		From:    from,
		To:      to,
		Version: uint16(consensus.WireVersion),
		Msg:     &consensus.RequestVote{Term: term, From: from},
	}
}

func TestConfigValidate(t *testing.T) {
	if err := testConfig(1, 2, 1, 0).Validate(); err != ErrInvalidLatency {
		t.Fatalf("max < min: got %v", err)
	}
	for _, rate := range []float64{-0.1, 1.1} {
		if err := testConfig(1, 0, 0, rate).Validate(); err != ErrInvalidDropRate {
			t.Fatalf("rate %v: got %v", rate, err)
		}
	}
	if err := testConfig(1, 0, 0, 0).Validate(); err != nil {
		t.Fatalf("valid config: %v", err)
	}
}

func TestLatencyBounds(t *testing.T) {
	n, err := New(testConfig(7, 2, 5, 0))
	if err != nil {
		t.Fatal(err)
	}
	n.Connect(1, 2, 3)
	for i := 0; i < 60; i++ {
		from, to := consensus.NodeID(i%3+1), consensus.NodeID((i+1)%3+1)
		if err := n.Send(to, vote(from, to, consensus.Term(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if got := n.Pending(); got != 60 {
		t.Fatalf("pending = %d, want 60", got)
	}

	seen := 0
	for tick := consensus.Tick(1); tick <= 10; tick++ {
		for _, d := range n.Advance(tick) {
			seen++
			if d.At < 2 || d.At > 5 {
				t.Fatalf("delivery at tick %d, outside [2,5]", d.At)
			}
			if d.At > tick {
				t.Fatalf("delivered at tick %d but scheduled for %d", tick, d.At)
			}
		}
	}
	if seen != 60 {
		t.Fatalf("delivered %d, want 60", seen)
	}
	if got := n.Stats().Pending; got != 0 {
		t.Fatalf("pending after drain = %d", got)
	}
}

func TestDropRate(t *testing.T) {
	n, _ := New(testConfig(1, 0, 0, 1))
	n.Connect(1, 2)
	for i := 0; i < 20; i++ {
		if err := n.Send(2, vote(1, 2, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if s := n.Stats(); s.Dropped != 20 || s.DroppedByRate != 20 || s.Delivered != 0 {
		t.Fatalf("rate=1 stats: %+v", s)
	}

	none, _ := New(testConfig(1, 0, 0, 0))
	none.Connect(1, 2)
	for i := 0; i < 20; i++ {
		if err := none.Send(2, vote(1, 2, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if s := none.Stats(); s.Dropped != 0 || s.Delivered != 0 || s.Pending != 20 {
		t.Fatalf("rate=0 stats: %+v", s)
	}
	if got := len(none.Advance(1)); got != 20 {
		t.Fatalf("delivered %d, want 20", got)
	}

	// Same seed means the same coins, even at a probabilistic rate.
	trace := func() uint64 {
		n, _ := New(testConfig(42, 0, 0, 0.5))
		n.Connect(1, 2)
		for i := 0; i < 100; i++ {
			_ = n.Send(2, vote(1, 2, 1))
		}
		return n.Stats().Dropped
	}
	if a, b := trace(), trace(); a != b {
		t.Fatalf("unseeded difference: %d vs %d", a, b)
	}
}

func TestSymmetricPartition(t *testing.T) {
	n, _ := New(testConfig(3, 1, 1, 0))
	n.Connect(1, 2, 3)
	n.Partition([]consensus.NodeID{1}, []consensus.NodeID{2})

	for _, p := range []struct{ from, to consensus.NodeID }{{1, 2}, {2, 1}, {1, 3}, {3, 1}} {
		if err := n.Send(p.to, vote(p.from, p.to, 1)); err != nil {
			t.Fatal(err)
		}
	}
	delivered := n.Advance(1)
	if len(delivered) != 2 {
		t.Fatalf("delivered %d, want 2 (only via node 3)", len(delivered))
	}
	for _, d := range delivered {
		if (d.Envelope.From == 1 && d.Envelope.To == 2) ||
			(d.Envelope.From == 2 && d.Envelope.To == 1) {
			t.Fatalf("partitioned packet was delivered: %+v", d.Envelope)
		}
	}
	if s := n.Stats(); s.DroppedByPartition != 2 {
		t.Fatalf("partition drops = %d, want 2", s.DroppedByPartition)
	}

	n.Heal([]consensus.NodeID{1}, []consensus.NodeID{2})
	_ = n.Send(2, vote(1, 2, 1))
	_ = n.Send(1, vote(2, 1, 1))
	if got := len(n.Advance(2)); got != 2 {
		t.Fatalf("after heal delivered %d, want 2", got)
	}
}

func TestAsymmetricPartition(t *testing.T) {
	n, _ := New(testConfig(4, 1, 1, 0))
	n.Connect(1, 2)
	n.PartitionOneWay([]consensus.NodeID{1}, []consensus.NodeID{2})

	_ = n.Send(2, vote(1, 2, 1)) // cut
	_ = n.Send(1, vote(2, 1, 1)) // still open
	got := n.Advance(1)
	if len(got) != 1 || got[0].Envelope.From != 2 || got[0].Envelope.To != 1 {
		t.Fatalf("asymmetric delivery: %+v", got)
	}
}
