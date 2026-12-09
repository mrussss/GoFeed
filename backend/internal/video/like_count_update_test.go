package video

import (
	"slices"
	"testing"
)

func TestMergedLikeCountUpdateBuildsOneStatement(t *testing.T) {
	changes := []likeCountDelta{{id: 3, delta: -2}, {id: 7, delta: 5}}
	query, args := mergedLikeCountUpdate(changes)
	want := "UPDATE `videos` SET likes_count = likes_count + CASE id WHEN ? THEN ? WHEN ? THEN ? ELSE 0 END WHERE id IN ?"
	if query != want {
		t.Fatalf("query = %q, want %q", query, want)
	}
	if len(args) != 5 {
		t.Fatalf("args = %v, want four CASE values and one ID slice", args)
	}
	if args[0] != uint(3) || args[1] != int64(-2) || args[2] != uint(7) || args[3] != int64(5) {
		t.Fatalf("CASE args = %v", args[:4])
	}
	ids, ok := args[4].([]uint)
	if !ok || !slices.Equal(ids, []uint{3, 7}) {
		t.Fatalf("IDs = %#v, want [3 7]", args[4])
	}
}
