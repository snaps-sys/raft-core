package consensus

import "testing"

func TestPeerVersionMatchesToy(t *testing.T) {
	st, err := StorageWithVersion(1, []NodeID{2, 3}, 1, 0, false, NewLog(8, 64), 0, 0, 7)
	if err != nil {
		t.Fatal(err)
	}
	st.SetPeerVersion(2, 3)
	st.SetPeerVersion(3, 99)
	st.SetPeerVersion(99, 1)
	if got := st.VersionFor(2); got != 3 {
		t.Fatalf("VersionFor(2) = %d, want 3", got)
	}
	if got := st.VersionFor(3); got != 7 {
		t.Fatalf("VersionFor(3) = %d, want 7 clamped", got)
	}
	if got := st.VersionFor(1); got != 7 {
		t.Fatalf("VersionFor(self) = %d, want local 7", got)
	}
	if got := st.VersionFor(99); got != 7 {
		t.Fatalf("VersionFor(unknown) = %d, want local 7", got)
	}
}
