// Package slots reads the hash slots of a Redis Cluster as CLUSTER NODES
// lists them, in ranges like "0-5460" or a single slot, "12000", and splits
// them between shards.
package slots

import (
	"iter"
	"strconv"
	"strings"
)

// Count is the number of hash slots of a Redis Cluster.
const Count = 16384

// ParseRange parses one range: "0-5460" or a single slot, "12000".
func ParseRange(r string) (first, last int, ok bool) {
	start, end, found := strings.Cut(r, "-")
	if !found {
		end = start
	}
	first, err1 := strconv.Atoi(start)
	last, err2 := strconv.Atoi(end)
	return first, last, err1 == nil && err2 == nil && first >= 0 && last >= first
}

// All yields every slot of ranges, skipping a range it cannot parse.
func All(ranges []string) iter.Seq[int] {
	return func(yield func(int) bool) {
		for _, r := range ranges {
			first, last, ok := ParseRange(r)
			for slot := first; ok && slot <= last && slot < Count; slot++ {
				if !yield(slot) {
					return
				}
			}
		}
	}
}

// Len counts the slots of ranges.
func Len(ranges []string) int {
	n := 0
	for range All(ranges) {
		n++
	}
	return n
}

// Contains reports whether slot is in ranges.
func Contains(ranges []string, slot int) bool {
	for _, r := range ranges {
		if first, last, ok := ParseRange(r); ok && first <= slot && slot <= last {
			return true
		}
	}
	return false
}

// Share returns the part of the slots a shard serves when shards split them
// equally: from first up to, but not including, end.
func Share(shard, shards int32) (first, end int) {
	return int(shard) * Count / int(shards), int(shard+1) * Count / int(shards)
}
