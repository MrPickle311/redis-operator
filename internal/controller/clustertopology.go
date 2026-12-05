package controller

import (
	"slices"

	"github.com/MrPickle311/redis-operator/internal/instancemanager"
	"github.com/MrPickle311/redis-operator/internal/slots"
)

// clusterNode is what the operator knows about one node of a RedisCluster.
type clusterNode struct {
	shard int32
	pod   string
	host  string // the Pod DNS name
	// status is nil while the node does not answer in cluster mode.
	status *instancemanager.ClusterStatus
}

// topology is a RedisCluster as its nodes tell it in one read. The planners
// only read it; after a change the controller reads the nodes again and
// builds a new one.
type topology struct {
	// nodes are ordered by shard and ordinal.
	nodes []clusterNode
	// owners is the index in nodes of the master serving each slot, as the
	// masters tell it, or -1.
	owners []int
	// assigned are the shards that had slots once, see assignedShards.
	assigned map[int32]bool
}

func newTopology(nodes []clusterNode, assigned map[int32]bool) topology {
	owners := slices.Repeat([]int{-1}, slots.Count)
	for i, node := range nodes {
		if node.status == nil {
			continue
		}
		for s := range slots.All(node.status.Slots) {
			owners[s] = i
		}
	}
	return topology{nodes: nodes, owners: owners, assigned: assigned}
}

// answering reports whether every node answers in cluster mode. The slots
// of a node that does not look free, so nothing changes until then.
func (t topology) answering() bool {
	return !slices.ContainsFunc(t.nodes, func(n clusterNode) bool { return n.status == nil })
}

// liveIDs returns the IDs of the nodes.
func (t topology) liveIDs() map[string]bool {
	live := map[string]bool{}
	for _, node := range t.nodes {
		if node.status != nil {
			live[node.status.NodeID] = true
		}
	}
	return live
}

// members returns the nodes of the shard.
func (t topology) members(shard int32) []clusterNode {
	var members []clusterNode
	for _, node := range t.nodes {
		if node.shard == shard {
			members = append(members, node)
		}
	}
	return members
}

// master returns the node of the shard that serves slots, or nil.
func (t topology) master(shard int32) *clusterNode {
	for i, node := range t.nodes {
		if node.shard == shard && node.status != nil && len(node.status.Slots) > 0 {
			return &t.nodes[i]
		}
	}
	return nil
}

// leader returns the master of the shard: the node that serves slots or,
// in a shard that never had any, its first node, an empty master the others
// replicate until slots move to it.
func (t topology) leader(shard int32) *clusterNode {
	if master := t.master(shard); master != nil || t.assigned[shard] {
		return master
	}
	if i := slices.IndexFunc(t.nodes, func(n clusterNode) bool { return n.shard == shard }); i >= 0 {
		return &t.nodes[i]
	}
	return nil
}

// byID returns the node with the ID, or nil.
func (t topology) byID(id string) *clusterNode {
	for i := range t.nodes {
		if id != "" && t.nodes[i].status.NodeID == id {
			return &t.nodes[i]
		}
	}
	return nil
}

// slotCounts counts the slots every shard serves.
func (t topology) slotCounts() map[int32]int {
	counts := map[int32]int{}
	for _, o := range t.owners {
		if o >= 0 {
			counts[t.nodes[o].shard]++
		}
	}
	return counts
}

// slotsToMove counts the slots nextSlotMove has yet to move to reach the
// shares of shards.
func (t topology) slotsToMove(shards int32) int {
	moves := 0
	for shard, count := range t.slotCounts() {
		moves += max(0, count-slotShare(shard, shards))
	}
	return moves
}

// hasSlotFlags reports whether the node has a slot on the way in or out.
func hasSlotFlags(node clusterNode) bool {
	return node.status != nil && (len(node.status.Migrating) > 0 || len(node.status.Importing) > 0)
}
