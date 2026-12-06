package slots

import (
	"slices"
	"testing"
)

func TestParseRange(t *testing.T) {
	tests := []struct {
		in          string
		first, last int
		ok          bool
	}{
		{"0-5460", 0, 5460, true},
		{"12000", 12000, 12000, true},
		{"5-3", 0, 0, false},
		{"-1", 0, 0, false},
		{"a-b", 0, 0, false},
		{"", 0, 0, false},
	}
	for _, tt := range tests {
		first, last, ok := ParseRange(tt.in)
		if ok != tt.ok || ok && (first != tt.first || last != tt.last) {
			t.Errorf("ParseRange(%q) = %d, %d, %v, want %d, %d, %v", tt.in, first, last, ok, tt.first, tt.last, tt.ok)
		}
	}
}

func TestRanges(t *testing.T) {
	ranges := []string{"0-2", "10", "bad", "16383-20000"}
	if got := slices.Collect(All(ranges)); !slices.Equal(got, []int{0, 1, 2, 10, 16383}) {
		t.Errorf("All() = %v, want the slots below Count only", got)
	}
	if got := Len(ranges); got != 5 {
		t.Errorf("Len() = %d, want 5", got)
	}
	for slot, want := range map[int]bool{0: true, 2: true, 3: false, 10: true, 16383: true} {
		if got := Contains(ranges, slot); got != want {
			t.Errorf("Contains(%d) = %v, want %v", slot, got, want)
		}
	}
}

func TestShareCoversEverySlotOnce(t *testing.T) {
	for _, shards := range []int32{3, 4, 5, 7} {
		next := 0
		for shard := range shards {
			first, end := Share(shard, shards)
			if first != next || end <= first {
				t.Fatalf("Share(%d, %d) = %d, %d, want it to start at %d", shard, shards, first, end, next)
			}
			next = end
		}
		if next != Count {
			t.Errorf("the shares of %d shards end at %d, want %d", shards, next, Count)
		}
	}
	if first, end := Share(1, 3); first != 5461 || end != 10922 {
		t.Errorf("Share(1, 3) = %d, %d, want 5461, 10922", first, end)
	}
}

func TestFormatAndJoinRoundTrip(t *testing.T) {
	if first, last, ok := ParseRange(FormatRange(0, 5460)); !ok || first != 0 || last != 5460 {
		t.Errorf("ParseRange(FormatRange(0, 5460)) = %d, %d, %v", first, last, ok)
	}
	if ranges := []string{"0-5460", "12000"}; !slices.Equal(Split(Join(ranges)), ranges) {
		t.Errorf("Split(Join(%v)) = %v", ranges, Split(Join(ranges)))
	}
}
