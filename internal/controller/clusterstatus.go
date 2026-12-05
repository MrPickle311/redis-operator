package controller

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
	"github.com/MrPickle311/redis-operator/internal/slots"
)

// setClusterStatus records the master and the slots of every one of the first
// total shards, the state of the cluster and the conditions SlotsCovered and
// Ready. A shard without a master keeps the slots it had, see planCluster.
func setClusterStatus(cluster *redisv1.RedisCluster, t topology, total int32, shardsReady bool) {
	previous := map[string]string{}
	for _, s := range cluster.Status.Shards {
		previous[s.Name] = s.Slots
	}
	cluster.Status.Shards = nil
	cluster.Status.ClusterState = ""
	var served []string
	for shard := range total {
		status := redisv1.ShardStatus{Name: shardName(cluster, shard), Slots: previous[shardName(cluster, shard)]}
		if master := t.master(shard); master != nil {
			status.Primary, status.Slots = master.pod, strings.Join(master.status.Slots, ",")
			served = append(served, master.status.Slots...)
			// A master tells the state of the cluster as it sees it.
			if cluster.Status.ClusterState == "" {
				cluster.Status.ClusterState = master.status.State
			}
		}
		cluster.Status.Shards = append(cluster.Status.Shards, status)
	}

	covered := metav1.Condition{
		Type:               redisv1.ConditionSlotsCovered,
		Status:             metav1.ConditionTrue,
		Reason:             "Covered",
		Message:            "Masters serve all 16384 slots",
		ObservedGeneration: cluster.Generation,
	}
	if uncovered := slots.Count - slots.Len(served); uncovered > 0 {
		covered.Status, covered.Reason = metav1.ConditionFalse, "Uncovered"
		covered.Message = fmt.Sprintf("%d of %d slots have no master", uncovered, slots.Count)
	}
	meta.SetStatusCondition(&cluster.Status.Conditions, covered)

	ready := metav1.Condition{
		Type:               redisv1.ConditionReady,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: cluster.Generation,
	}
	switch {
	case covered.Status == metav1.ConditionFalse:
		ready.Reason, ready.Message = "SlotsUncovered", "Some slots have no master, see the condition SlotsCovered"
	case cluster.Status.ClusterState != "ok":
		ready.Reason, ready.Message = "ClusterFail", "Redis Cluster reports the state "+cluster.Status.ClusterState
	case cluster.Status.SlotMigration != nil:
		ready.Reason, ready.Message = "Resharding", "Slots move between shards, see the condition Migrating"
	case !shardsReady:
		ready.Reason, ready.Message = "ShardsNotReady", "A RedisInstance of a shard is not Ready"
	default:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionTrue, reasonReady, "The cluster is ok and every shard is Ready"
	}
	meta.SetStatusCondition(&cluster.Status.Conditions, ready)
}

// setMigrating sets the condition Migrating, see moveSlots.
func setMigrating(cluster *redisv1.RedisCluster, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type: redisv1.ConditionMigrating, Status: status, Reason: reason, Message: message,
		ObservedGeneration: cluster.Generation,
	})
}
