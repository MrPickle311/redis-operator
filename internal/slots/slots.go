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

// FormatRange returns the range from first to last, "0-5460". A single slot
// is "12000-12000" too, which the Instance Manager of every version takes.
func FormatRange(first, last int) string {
	return strconv.Itoa(first) + "-" + strconv.Itoa(last)
}

// Join returns ranges as one comma-separated list, as a RedisCluster reports
// the slots of a shard; Split reads it back.
func Join(ranges []string) string {
	return strings.Join(ranges, ",")
}

// Split returns the ranges of a list from Join.
func Split(list string) []string {
	return strings.Split(list, ",")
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
