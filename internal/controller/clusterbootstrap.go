package controller

import (
	"fmt"
	"slices"

	"github.com/MrPickle311/redis-operator/internal/imapi"
	"github.com/MrPickle311/redis-operator/internal/slots"
)

// clusterAction is a command of the Instance Manager API for one node.
type clusterAction struct {
	host    string
	command imapi.ClusterCommand
	req     imapi.ClusterRequest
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
	if actions := planMeet(t); len(actions) > 0 {
		return actions
	}
	if actions := planAddSlots(t, shards); len(actions) > 0 {
		return actions
	}
	if actions := planReplicate(t, shards); len(actions) > 0 {
		return actions
	}
	return planForget(t, shards, perShard)
}

// planMeet makes one node meet every other one; gossip tells the rest. Also
// when a node cannot reach one that runs: after every Pod restarted, each
// node knows the others by their old addresses, and a MEET by DNS name gives
// the new one to the ID it knows.
func planMeet(t topology) []clusterAction {
	nodes, live := t.nodes, t.liveIDs()
	if !slices.ContainsFunc(nodes, func(n clusterNode) bool {
		return len(n.status.Nodes) < len(nodes) || slices.ContainsFunc(n.status.Unreachable, func(id string) bool { return live[id] })
	}) {
		return nil
	}
	var actions []clusterAction
	for _, node := range nodes[1:] {
		actions = append(actions, clusterAction{nodes[0].host, imapi.ClusterMeet, imapi.ClusterRequest{Host: node.host}})
	}
	return actions
}

// planAddSlots gives the first node of every shard without a master the
// slots of the shard, see slotRange, while no other shard serves any of them
// and the shard never had slots.
func planAddSlots(t topology, shards int32) []clusterAction {
	var actions []clusterAction
	for shard := range shards {
		members := t.members(shard)
		first, end := slots.Share(shard, shards)
		free := !slices.ContainsFunc(t.owners[first:end], func(o int) bool { return o >= 0 })
		if len(members) > 0 && t.master(shard) == nil && !t.assigned[shard] && free {
			actions = append(actions, clusterAction{members[0].host, imapi.ClusterAddSlots,
				imapi.ClusterRequest{Slots: slotRange(shard, shards)}})
		}
	}
	return actions
}

// planReplicate makes every node of a shard that serves no slots replicate
// the leader of the shard: when it replicates another node, or the leader at
// an address it no longer has, see ClusterStatus.StaleMaster.
func planReplicate(t topology, shards int32) []clusterAction {
	var actions []clusterAction
	for shard := range shards {
		master := t.leader(shard)
		if master == nil {
			continue
		}
		for _, node := range t.members(shard) {
			if node.status.NodeID != master.status.NodeID && len(node.status.Slots) == 0 &&
				(node.status.MasterID != master.status.NodeID || node.status.StaleMaster) {
				actions = append(actions, clusterAction{node.host, imapi.ClusterReplicate,
					imapi.ClusterRequest{NodeID: master.status.NodeID}})
			}
		}
	}
	return actions
}

// planForget makes every node forget the IDs that no node has: a node that
// came back on an empty volume has a new ID, and the old one stays known as
// failed. Only once every node answers, so the ID of a node that is down is
// kept, and every shard has a master: an old master still holding the slots
// is what its replica takes over from.
func planForget(t topology, shards, perShard int32) []clusterAction {
	if len(t.nodes) != int(shards*perShard) {
		return nil
	}
	for shard := range shards {
		if t.leader(shard) == nil {
			return nil
		}
	}
	live := t.liveIDs()
	var actions []clusterAction
	for _, node := range t.nodes {
		for _, id := range node.status.Nodes {
			if !live[id] {
				actions = append(actions, clusterAction{node.host, imapi.ClusterForget, imapi.ClusterRequest{NodeID: id}})
			}
		}
	}
	return actions
}
