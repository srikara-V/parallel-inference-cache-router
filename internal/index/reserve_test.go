package index

import "testing"

func TestReserveVisibleAfterPartialInsert(t *testing.T) {
	var tree Tree
	prefix := make([]ID, 32)
	for i := range prefix {
		prefix[i][0] = byte(i + 1)
	}
	pathA := append(append([]ID{}, prefix...), ID{99}, ID{98})
	pathB := append(append([]ID{}, prefix...), ID{97}, ID{96})
	tree.Reserve(1, pathA, 1)
	assertInFlight(t, tree, pathB, 32)

	for n := 1; n <= 32; n++ {
		tree.InsertPrefix(1, pathA[:n])
		assertInFlight(t, tree, pathB, 32)
		matches := tree.FindMatches(pathB, []uint32{1, 2})
		if matches[1].Resident != n && n <= 32 {
			// Resident may stop at the inserted prefix; siblings only share 32.
			if matches[1].Resident < n {
				t.Fatalf("after insert %d, resident=%d inflight=%d", n, matches[1].Resident, matches[1].InFlight)
			}
		}
	}
}

func assertInFlight(t *testing.T, tree Tree, path []ID, want int) {
	t.Helper()
	matches := tree.FindMatches(path, []uint32{1, 2})
	if matches[1].InFlight < want {
		t.Fatalf("inflight=%d resident=%d, want inflight>=%d", matches[1].InFlight, matches[1].Resident, want)
	}
	if matches[2].InFlight != 0 || matches[2].Resident != 0 {
		t.Fatalf("worker 2 should be cold, got %+v", matches[2])
	}
}
