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
	served := setShardStatuses(cluster, t, total)
	covered := setCoveredCondition(cluster, served)
	setClusterReadyCondition(cluster, covered, shardsReady)
}

// setShardStatuses records the master and the slots of every one of the
// first total shards, and the state of the cluster as the first master tells
// it. It returns the slots the masters serve.
func setShardStatuses(cluster *redisv1.RedisCluster, t topology, total int32) []string {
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
			if cluster.Status.ClusterState == "" {
				cluster.Status.ClusterState = master.status.State
			}
		}
		cluster.Status.Shards = append(cluster.Status.Shards, status)
	}
	return served
}

// setCoveredCondition sets SlotsCovered and reports whether masters serve
// every slot.
func setCoveredCondition(cluster *redisv1.RedisCluster, served []string) bool {
	if uncovered := slots.Count - slots.Len(served); uncovered > 0 {
		setClusterCondition(cluster, redisv1.ConditionSlotsCovered, metav1.ConditionFalse, "Uncovered",
			fmt.Sprintf("%d of %d slots have no master", uncovered, slots.Count))
		return false
	}
	setClusterCondition(cluster, redisv1.ConditionSlotsCovered, metav1.ConditionTrue, "Covered", "Masters serve all 16384 slots")
	return true
}

// setClusterReadyCondition sets Ready: True, or False with the first reason
// the cluster is not ready.
func setClusterReadyCondition(cluster *redisv1.RedisCluster, covered, shardsReady bool) {
	status, reason, message := metav1.ConditionFalse, "", ""
	switch {
	case !covered:
		reason, message = "SlotsUncovered", "Some slots have no master, see the condition SlotsCovered"
	case cluster.Status.ClusterState != "ok":
		reason, message = "ClusterFail", "Redis Cluster reports the state "+cluster.Status.ClusterState
	case cluster.Status.SlotMigration != nil:
		reason, message = "Resharding", "Slots move between shards, see the condition Migrating"
	case !shardsReady:
		reason, message = "ShardsNotReady", "A RedisInstance of a shard is not Ready"
	default:
		status, reason, message = metav1.ConditionTrue, reasonReady, "The cluster is ok and every shard is Ready"
	}
	setClusterCondition(cluster, redisv1.ConditionReady, status, reason, message)
}

// setMigrating sets the condition Migrating, see moveSlots.
func setMigrating(cluster *redisv1.RedisCluster, status metav1.ConditionStatus, reason, message string) {
	setClusterCondition(cluster, redisv1.ConditionMigrating, status, reason, message)
}

// setWaiting sets Migrating=True/Waiting with what the next slot waits for,
// once the slots to move are counted.
func setWaiting(cluster *redisv1.RedisCluster, wait string) {
	if m := cluster.Status.SlotMigration; m != nil {
		setMigrating(cluster, metav1.ConditionTrue, "Waiting", fmt.Sprintf("%d slots to move; waiting for %s", m.SlotsToMove, wait))
	}
}

// setClusterCondition sets a condition of the RedisCluster, for its generation.
func setClusterCondition(cluster *redisv1.RedisCluster, conditionType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type: conditionType, Status: status, Reason: reason, Message: message, ObservedGeneration: cluster.Generation,
	})
}
