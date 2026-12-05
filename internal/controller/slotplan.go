package controller

import (
	"slices"

	"github.com/MrPickle311/redis-operator/internal/slots"
)

// slotPlan is the next step of a resharding, decided from one topology:
// nothing when balanced, a wait, or one slot to move.
type slotPlan struct {
	// toMove counts the slots left to move; -1 while a node does not answer,
	// as its slots are not counted then.
	toMove int
	// wait says what has to happen before a slot can move; empty when move
	// is the one to make.
	wait string
	move slotMove
}

// balanced reports whether every shard serves its share and no slot is on
// the way.
func (p slotPlan) balanced() bool { return p.toMove == 0 }

// planSlots decides the next step of a resharding to shards. It reads only
// t, so it gives the same answer after a restart, a failover or a move cut
// short.
func planSlots(t topology, shards int32) slotPlan {
	if !t.answering() {
		return slotPlan{toMove: -1, wait: "every node to answer"}
	}
	move, ok := nextSlotMove(t, shards)
	toMove := t.slotsToMove(shards)
	if ok {
		toMove = max(toMove, 1) // a slot on the way may be all that is left
	}
	switch {
	case toMove == 0:
		return slotPlan{}
	case !ok:
		return slotPlan{toMove: toMove,
			wait: "every slot to have a master, and for a slot on the way to name a node of a shard"}
	}
	return slotPlan{toMove: toMove, move: move}
}

// slotMove moves one slot from the master from to the master to.
type slotMove struct {
	slot     int
	from, to clusterNode
}

// nextSlotMove returns the one slot to move next, so that in the end every
// shard below shards serves its slotShare and the shards from shards on none.
// It reads only the nodes, never a state of its own, so it is safe to call
// after a restart, a failover or a move cut short. Nothing moves while a node
// does not answer, as its slots would look free, or while a slot has no
// master, as there is nothing to move it from.
func nextSlotMove(t topology, shards int32) (slotMove, bool) {
	if !t.answering() || slices.Contains(t.owners, -1) {
		return slotMove{}, false
	}
	if slot, ok := flaggedSlot(t.nodes); ok {
		return finishSlotMove(t, slot)
	}
	return balanceSlotMove(t, shards)
}

// flaggedSlot returns the lowest slot that a node has a MIGRATING or
// IMPORTING flag for: a move that started and has not ended.
func flaggedSlot(nodes []clusterNode) (int, bool) {
	slot := -1
	for _, node := range nodes {
		for _, flags := range []map[int]string{node.status.Migrating, node.status.Importing} {
			for s := range flags {
				if slot < 0 || s < slot {
					slot = s
				}
			}
		}
	}
	return slot, slot >= 0
}

// finishSlotMove returns the move that ends the slot on the way. The flags
// say where it goes: the IMPORTING flag sits on the target, and the MIGRATING
// flag of the source names the target, in case a failover of the target lost
// the first. It goes from the master that serves it now, which after a
// failover of the source is the old replica without the flag; moveSlot sets
// the flags again. Once the target serves it, the source with the MIGRATING
// flag is all that is left to hand over.
//
// ponytail: a flag naming a node gone for good, or a target serving the slot
// with no source left, stops all moves; a person clears the flag.
func finishSlotMove(t topology, slot int) (slotMove, bool) {
	nodes := t.nodes
	toShard := int32(-1)
	if i := slices.IndexFunc(nodes, func(n clusterNode) bool { return n.status.Importing[slot] != "" }); i >= 0 {
		toShard = nodes[i].shard
	} else {
		for _, node := range nodes {
			if target := t.byID(node.status.Migrating[slot]); target != nil {
				toShard = target.shard
				break
			}
		}
	}
	from := nodes[t.owners[slot]]
	if from.shard == toShard {
		i := slices.IndexFunc(nodes, func(n clusterNode) bool { return n.status.Migrating[slot] != "" && n.shard != toShard })
		if i < 0 {
			return slotMove{}, false
		}
		from = nodes[i]
	}
	to := t.leader(toShard)
	if toShard < 0 || to == nil {
		return slotMove{}, false
	}
	return slotMove{slot, from, *to}, true
}

// balanceSlotMove returns the move of a new slot: the highest slot of the
// first shard with more than its share goes to the first shard with less.
// A slot only ever leaves a shard with too many for one with too few, so no
// slot moves twice, and the moves are as few as slotsToMove counts.
func balanceSlotMove(t topology, shards int32) (slotMove, bool) {
	nodes, owners := t.nodes, t.owners
	counts := t.slotCounts()
	var to *clusterNode
	for shard := range shards {
		if counts[shard] < slotShare(shard, shards) {
			if to = t.leader(shard); to != nil {
				break
			}
		}
	}
	// nodes are ordered by shard, so this is the overfull shard with the lowest number.
	donor := slices.IndexFunc(nodes, func(n clusterNode) bool { return counts[n.shard] > slotShare(n.shard, shards) })
	if to == nil || donor < 0 {
		return slotMove{}, false
	}
	for s := slots.Count - 1; s >= 0; s-- {
		if nodes[owners[s]].shard == nodes[donor].shard {
			return slotMove{s, nodes[owners[s]], *to}, true
		}
	}
	return slotMove{}, false
}

// slotShare is how many slots the shard serves once balanced: what slotRange
// gives it, and none from shards on.
func slotShare(shard, shards int32) int {
	if shard >= shards {
		return 0
	}
	first, end := slots.Share(shard, shards)
	return end - first
}
