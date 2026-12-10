package feedindex

import "testing"

func TestFollowingMember(t *testing.T) {
	maxID := ^uint(0)
	a, err := FollowingMember(9, maxID)
	mustFollowing(t, err)
	b, err := FollowingMember(10, 9)
	mustFollowing(t, err)
	c, err := FollowingMember(10, 10)
	mustFollowing(t, err)
	if len(a) != 34 || len(b) != 34 || !(a < b && b < c) {
		t.Fatalf("lexicographic order mismatch: %q %q %q", a, b, c)
	}
	for _, stamp := range []int64{-1, 10_000_000_000_000} {
		if _, err := FollowingMember(stamp, 1); err == nil {
			t.Fatalf("accepted timestamp %d outside member format", stamp)
		}
	}
}

func mustFollowing(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
