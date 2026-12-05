package controller

import (
	"fmt"
	"slices"

	"github.com/MrPickle311/redis-operator/internal/instancemanager"
	"github.com/MrPickle311/redis-operator/internal/slots"
)

// clusterAction is a command of the Instance Manager API for one node.
type clusterAction struct {
	host, command string
	req           instancemanager.ClusterRequest
}

// slotRange returns the slots of shard: an equal part of all of them, see slots.Share.
func slotRange(shard, shards int32) string {
	first, end := slots.Share(shard, shards)
	return fmt.Sprintf("%d-%d", first, end-1)
}

// planCluster returns the next commands that build the cluster from t,
// ordered by shard and ordinal. Each stage needs the previous one done, so
// only the first stage with work returns commands, and a later reconcile goes
// on: the nodes meet, then the first node of every shard takes the slots of
// the shard, then the other nodes replicate the master of the shard, then
// every node forgets the IDs no node has any more. A shard in assigned had
// its slots once: losing them all, e.g. with every volume, needs a person, as
// handing them out again would serve an empty dataset. A shard added later
// finds its slots served by the others and gets them by nextSlotMove.
func planCluster(t topology, shards, perShard int32) []clusterAction {
	if !t.answering() {
		return nil // every node must answer before the cluster changes
	}
	nodes := t.nodes
	var actions []clusterAction
	// One node meets every other one; gossip tells the rest. Also when a node
	// cannot reach one that runs: after every Pod restarted, each node knows
	// the others by their old addresses, and a MEET by DNS name gives the new
	// one to the ID it knows.
	live := map[string]bool{}
	for _, node := range nodes {
		live[node.status.NodeID] = true
	}
	if slices.ContainsFunc(nodes, func(n clusterNode) bool {
		return len(n.status.Nodes) < len(nodes) || slices.ContainsFunc(n.status.Unreachable, func(id string) bool { return live[id] })
	}) {
		for _, node := range nodes[1:] {
			actions = append(actions, clusterAction{nodes[0].host, "meet", instancemanager.ClusterRequest{Host: node.host}})
		}
		return actions
	}
	for shard := range shards {
		members := t.members(shard)
		first, end := slots.Share(shard, shards)
		free := !slices.ContainsFunc(t.owners[first:end], func(o int) bool { return o >= 0 })
		if len(members) > 0 && t.master(shard) == nil && !t.assigned[shard] && free {
			actions = append(actions, clusterAction{members[0].host, "addslots",
				instancemanager.ClusterRequest{Slots: slotRange(shard, shards)}})
		}
	}
	if len(actions) > 0 {
		return actions
	}
	for shard := range shards {
		master := t.leader(shard)
		if master == nil {
			continue
		}
		for _, node := range t.members(shard) {
			if node.status.NodeID != master.status.NodeID && len(node.status.Slots) == 0 &&
				(node.status.MasterID != master.status.NodeID || node.status.StaleMaster) {
				actions = append(actions, clusterAction{node.host, "replicate",
					instancemanager.ClusterRequest{NodeID: master.status.NodeID}})
			}
		}
	}
	if len(actions) > 0 {
		return actions
	}
	return forgetGone(t, shards, perShard)
}

// forgetGone makes every node forget the IDs that no node has: a node that
// came back on an empty volume has a new ID, and the old one stays known as
// failed. Only once every node answers, so the ID of a node that is down is
// kept, and every shard has a master: an old master still holding the slots
// is what its replica takes over from.
func forgetGone(t topology, shards, perShard int32) []clusterAction {
	if len(t.nodes) != int(shards*perShard) {
		return nil
	}
	live := map[string]bool{}
	for _, node := range t.nodes {
		live[node.status.NodeID] = true
	}
	for shard := range shards {
		if t.leader(shard) == nil {
			return nil
		}
	}
	var actions []clusterAction
	for _, node := range t.nodes {
		for _, id := range node.status.Nodes {
			if !live[id] {
				actions = append(actions, clusterAction{node.host, "forget", instancemanager.ClusterRequest{NodeID: id}})
			}
		}
	}
	return actions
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
