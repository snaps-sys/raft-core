package simnet

import (
	"errors"
	"fmt"
	"math"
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
		Version: consensus.WireVersion,
		Msg:     &consensus.RequestVote{Term: term, From: from},
	}
}

func TestConfigValidate(t *testing.T) {
	if err := testConfig(1, 2, 1, 0).Validate(); !errors.Is(err, ErrInvalidLatency) {
		t.Fatalf("max < min: got %v", err)
	}
	for _, rate := range []float64{-0.1, 1.1} {
		if err := testConfig(1, 0, 0, rate).Validate(); !errors.Is(err, ErrInvalidDropRate) {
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

	for _, p := range []struct{ from, to consensus.NodeID }{{1, 2}, {2, 1}, {1, 3}, {3, 1}} { // 4 difrent messages .
		if err := n.Send(p.to, vote(p.from, p.to, 1)); err != nil { // dropped packets isn't errors .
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

func TestPerLinkOverride(t *testing.T) {
	n, _ := New(testConfig(5, 1, 1, 0))
	n.Connect(1, 2, 3)
	if err := n.SetLink(1, 2, Link{DropRate: 1}); err != nil {
		t.Fatal(err)
	}
	_ = n.Send(2, vote(1, 2, 1)) // link drop
	_ = n.Send(3, vote(1, 3, 1)) // global default
	got := n.Advance(1)
	if len(got) != 1 || got[0].Envelope.To != 3 {
		t.Fatalf("link override: %+v", got)
	}
	n.ClearLink(1, 2)
	_ = n.Send(2, vote(1, 2, 1))
	if len(n.Advance(2)) != 1 { // it returns the len of deliverd messages in this current tick .
		t.Fatal("clear link did not restore defaults")
	}
}

func TestOfflinePeerDropsPackets(t *testing.T) {
	n, _ := New(testConfig(6, 1, 1, 0))
	n.Connect(1, 2)
	if err := n.SetOnline(2, false); err != nil {
		t.Fatal(err)
	}
	_ = n.Send(2, vote(1, 2, 1))
	if s := n.Stats(); s.DroppedOffline != 1 || s.Pending != 0 {
		t.Fatalf("offline stats: %+v", s)
	}
	if err := n.SetOnline(2, true); err != nil {
		t.Fatal(err)
	}
	_ = n.Send(2, vote(1, 2, 1))
	if len(n.Advance(1)) != 1 {
		t.Fatal("restarted peer did not receive")
	}
}

func TestDeterministicSchedule(t *testing.T) {
	trace := func(seed int64) string {
		n, _ := New(testConfig(seed, 1, 6, 0.3))
		n.Connect(1, 2, 3)
		for i := 0; i < 30; i++ {
			from, to := consensus.NodeID(i%3+1), consensus.NodeID((i+1)%3+1)
			_ = n.Send(to, vote(from, to, consensus.Term(i+1)))
		}
		var out []string // the string which will have the stats of the trace ,
		for tick := consensus.Tick(1); tick <= 10; tick++ {
			for _, d := range n.Advance(tick) {
				out = append(out, fmt.Sprintf("%d:%d->%d@%d", tick,
					d.Envelope.From, d.Envelope.To, d.At))
			}
		}
		return fmt.Sprint(out)
	}
	if a, b := trace(99), trace(99); a != b {
		t.Fatalf("same seed produced different schedules:\n%s\n%s", a, b)
	}
	if a, b := trace(99), trace(100); a == b { // diffrent output in when changing seed .
		t.Fatal("different seeds produced the same schedule")
	}
}

func TestBroadcastSortsRecipientsAndKeepsCallerSlice(t *testing.T) {
	n, _ := New(testConfig(8, 1, 1, 0))
	n.Connect(1, 2, 3, 4)
	to := []consensus.NodeID{4, 2, 3, 2}
	if err := n.Broadcast(to, vote(1, 0, 1)); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(to) != "[4 2 3 2]" {
		t.Fatalf("Broadcast mutated caller slice: %v", to)
	}
	got := n.Advance(1)
	if len(got) != 3 {
		t.Fatalf("delivered %d, want 3", len(got))
	}
	for i, want := range []consensus.NodeID{2, 3, 4} { // sorted order
		if got[i].Envelope.To != want {
			t.Fatalf("delivery %d to %d, want %d", i, got[i].Envelope.To, want)
		}
	}
}

func TestEnvelopeIsCopied(t *testing.T) {
	n, _ := New(testConfig(9, 1, 1, 0))
	n.Connect(1, 2)

	cmd := []byte("original")
	entries := []consensus.StoredEntry{{Index: 7, Term: 2, Command: cmd}}
	ae := &consensus.AppendEntries{Entries: entries}
	if err := n.Send(2, &consensus.Envelope{
		From: 1, To: 2, Version: consensus.WireVersion, Msg: ae,
	}); err != nil {
		t.Fatal(err)
	}

	snap := []byte("snapshot")
	if err := n.Send(2, &consensus.Envelope{
		From: 1, To: 2, Version: consensus.WireVersion,
		Msg: &consensus.InstallSnapshot{Buffer: snap},
	}); err != nil {
		t.Fatal(err)
	}

	// Mutate the sender's memory after queueing, as a Raft node would when it
	// appends more entries or reuses a buffer.
	cmd[0] = 'X'
	entries[0].Index = 99
	snap[0] = 'Y'

	got := n.Advance(1)
	if len(got) != 2 {
		t.Fatalf("delivered %d, want 2", len(got))
	}
	appended := got[0].Envelope.Msg.(*consensus.AppendEntries)
	if appended.Entries[0].Index != 7 || string(appended.Entries[0].Command) != "original" {
		t.Fatalf("in-flight entries aliased the log: %+v", appended.Entries[0])
	}
	installed := got[1].Envelope.Msg.(*consensus.InstallSnapshot)
	if string(installed.Buffer) != "snapshot" {
		t.Fatalf("in-flight snapshot aliased the buffer: %q", installed.Buffer)
	}
}

func TestVerify(t *testing.T) {
	n, _ := New(testConfig(10, 0, 0, 0))
	good := vote(1, 2, 1)
	if !n.Verify(good) {
		t.Fatal("valid envelope rejected")
	}
	badVersion := *good
	badVersion.Version++
	if n.Verify(&badVersion) {
		t.Fatal("wrong version accepted")
	}
	empty := *good
	empty.Msg = nil
	if n.Verify(&empty) {
		t.Fatal("envelope without message accepted")
	}
	if n.Verify(nil) {
		t.Fatal("nil envelope accepted")
	}
}

func TestSendRejectsBadEnvelopes(t *testing.T) {
	n, _ := New(testConfig(11, 0, 0, 0))
	n.Connect(1, 2)
	if err := n.Send(2, nil); !errors.Is(err, ErrNilEnvelope) {
		t.Fatalf("nil: %v", err)
	}
	if err := n.Send(2, &consensus.Envelope{From: 1, To: 2}); !errors.Is(err, ErrUnknownMessage) {
		t.Fatalf("no message: %v", err)
	}
	if err := n.Send(3, vote(1, 3, 1)); !errors.Is(err, ErrUnknownPeer) {
		t.Fatalf("unconnected peer: %v", err)
	}
}

func TestEnvelopeCopiesScalarMessages(t *testing.T) {
	n, _ := New(testConfig(12, 1, 1, 0))
	n.Connect(1, 2)

	rv := &consensus.RequestVote{Term: 1, LastIndex: 5, LastTerm: 2, From: 1}
	if err := n.Send(2, &consensus.Envelope{From: 1, To: 2, Version: consensus.WireVersion, Msg: rv}); err != nil {
		t.Fatal(err)
	}
	vr := &consensus.VoteReply{From: 1, Term: 4, Granted: false}
	if err := n.Send(2, &consensus.Envelope{From: 1, To: 2, Version: consensus.WireVersion, Msg: vr}); err != nil {
		t.Fatal(err)
	}

	rv.Term = 99
	rv.LastIndex = 99
	vr.Term = 99
	vr.Granted = true

	got := n.Advance(1)
	if len(got) != 2 {
		t.Fatalf("delivered %d, want 2", len(got))
	}
	request := got[0].Envelope.Msg.(*consensus.RequestVote)
	if request.Term != 1 || request.LastIndex != 5 {
		t.Fatalf("in-flight RequestVote aliased sender: %+v", request)
	}
	reply := got[1].Envelope.Msg.(*consensus.VoteReply)
	if reply.Term != 4 || reply.Granted {
		t.Fatalf("in-flight VoteReply aliased sender: %+v", reply)
	}
}

func TestLatencyFullRangeNoPanic(t *testing.T) {
	n, err := New(testConfig(1, 0, math.MaxUint64, 0))
	if err != nil {
		t.Fatal(err)
	}
	n.Connect(1, 2)
	if err := n.Send(2, vote(1, 2, 1)); err != nil {
		t.Fatal(err)
	}
	if got := n.Pending(); got != 1 {
		t.Fatalf("pending = %d, want 1", got)
	}
	if got := len(n.Advance(consensus.Tick(math.MaxUint64))); got != 1 {
		t.Fatalf("delivered at max tick = %d, want 1", got)
	}
}

func TestSendStampsRecipient(t *testing.T) {
	n, _ := New(testConfig(13, 1, 1, 0))
	n.Connect(1, 2, 3)
	if err := n.Send(2, vote(1, 3, 1)); err != nil {
		t.Fatal(err)
	}
	got := n.Advance(1)
	if len(got) != 1 || got[0].Envelope.To != 2 {
		t.Fatalf("delivered = %+v, want envelope stamped for node 2", got)
	}
}

func TestBlockKeepsLiveDefaults(t *testing.T) {
	n, _ := New(testConfig(14, 1, 1, 0))
	n.Connect(1, 2)

	n.Block(1, 2)
	if err := n.SetDropRate(1); err != nil {
		t.Fatal(err)
	}
	_ = n.Send(2, vote(1, 2, 1))
	if s := n.Stats(); s.DroppedByPartition != 1 {
		t.Fatalf("blocked send stats: %+v, want partition drop", s)
	}

	n.Unblock(1, 2)
	_ = n.Send(2, vote(1, 2, 1))
	if got := len(n.Advance(1)); got != 0 {
		t.Fatalf("delivered %d after heal, want 0 under live drop rate 1", got)
	}
	if s := n.Stats(); s.DroppedByRate != 1 {
		t.Fatalf("healed send stats: %+v, want rate drop", s)
	}
}

func TestBlockKeepsExplicitLink(t *testing.T) {
	n, _ := New(testConfig(15, 9, 9, 0))
	n.Connect(1, 2)
	if err := n.SetLink(1, 2, Link{MinLatency: 1, MaxLatency: 1}); err != nil {
		t.Fatal(err)
	}
	n.Block(1, 2)
	n.Unblock(1, 2)
	_ = n.Send(2, vote(1, 2, 1))
	if got := len(n.Advance(1)); got != 1 {
		t.Fatalf("delivered %d at tick 1, want 1 under explicit link latency", got)
	}
}
