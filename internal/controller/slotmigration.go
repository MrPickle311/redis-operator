package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
	"github.com/MrPickle311/redis-operator/internal/imapi"
)

// reshardBudget is how long one reconcile moves slots. Short, as the status,
// with the slots of every shard, is written once per reconcile; the next one
// follows a second later, see reshardRequeue.
//
// ponytail: other RedisClusters wait meanwhile; add MaxConcurrentReconciles
// when one operator runs many clusters.
const reshardBudget = 5 * time.Second

// reshardRequeue is when the next reconcile goes on with the slots.
const reshardRequeue = time.Second

// shardsIdle reports whether a slot may move while the first total shards
// are as they are: every instance Ready and no master moving. Ready of a
// shard would ask too much: a rolling update or a promote waits for the slots
// to move.
func (r *RedisClusterReconciler) shardsIdle(ctx context.Context, cluster *redisv1.RedisCluster, total int32) bool {
	for shard := range total {
		var child redisv1.RedisInstance
		key := types.NamespacedName{Name: shardName(cluster, shard), Namespace: cluster.Namespace}
		if err := r.Get(ctx, key, &child); err != nil ||
			child.Status.ReadyInstances != child.Spec.Instances || child.Status.TargetPrimary != "" {
			return false
		}
	}
	return true
}

// moveSlots moves slots, one at a time across the cluster, until every shard
// below spec.shards serves its share and the shards from spec.shards on none,
// for up to reshardBudget. A slot starts only while shardsIdle; the
// shards in turn start no CLUSTER FAILOVER while status.slotMigration is set,
// as a failover loses the MIGRATING flag of the source. It records the
// progress in status.slotMigration and the condition Migrating, and returns
// the topology as it is after the moves.
func (r *RedisClusterReconciler) moveSlots(ctx context.Context, cluster *redisv1.RedisCluster,
	t topology, total int32) topology {
	deadline := time.Now().Add(reshardBudget)
	for {
		plan, ok := r.nextMove(ctx, cluster, t, total)
		if !ok || time.Now().After(deadline) {
			return t
		}
		move := plan.move
		setMigrating(cluster, metav1.ConditionTrue, reasonMoving,
			fmt.Sprintf("Moving slot %d from %s to %s; %d slots to move", move.slot, move.from.pod, move.to.pod, plan.toMove))

		done, err := r.moveSlot(ctx, cluster, move, deadline)
		if err != nil {
			recordMoveError(ctx, cluster, move, err)
			return t
		}
		if !done {
			return t // the budget ran out; the next reconcile goes on with the slot
		}
		t = newTopology(r.refreshAfterMove(ctx, cluster, t.nodes, move), t.assigned)
	}
}

// nextMove plans the next slot to move. It returns false, and records why in
// the status, when the slots are balanced or a move has to wait.
func (r *RedisClusterReconciler) nextMove(ctx context.Context, cluster *redisv1.RedisCluster,
	t topology, total int32) (slotPlan, bool) {
	plan := planSlots(t, cluster.Spec.Shards)
	if plan.balanced() {
		cluster.Status.SlotMigration = nil
		setMigrating(cluster, metav1.ConditionFalse, reasonBalanced, "Every shard serves its share of the slots")
		return plan, false
	}
	// The count stays as it was while a node does not answer.
	if plan.toMove > 0 {
		cluster.Status.SlotMigration = &redisv1.SlotMigration{SlotsToMove: int32(plan.toMove)}
	}
	if plan.wait == "" && !r.shardsIdle(ctx, cluster, total) {
		plan.wait = "every instance of every shard to be Ready, without a master moving"
	}
	if plan.wait != "" {
		setWaiting(cluster, plan.wait)
		return plan, false
	}
	return plan, true
}

// recordMoveError records why a move stopped: a key both masters have blocks
// the resharding until a person deletes one, see Blocked; anything else is
// logged, and the next reconcile tries again.
func recordMoveError(ctx context.Context, cluster *redisv1.RedisCluster, move slotMove, err error) {
	if errors.Is(err, imapi.ErrBusyKey) {
		setMigrating(cluster, metav1.ConditionFalse, reasonBlocked, fmt.Sprintf("Moving slot %d from %s to %s "+
			"stopped: %s; delete the key on one of them", move.slot, move.from.pod, move.to.pod, err))
		return
	}
	logf.FromContext(ctx).Error(err, "Failed to move slot", "slot", move.slot, "from", move.from.pod, "to", move.to.pod)
}

// refreshAfterMove reads again the status of the source and the target of a
// moved slot: a move changes the slots of no other node. A failover elsewhere
// in the meantime is noticed by the next move that touches the shard: the
// Instance Manager refuses a slot its node no longer serves, and the next
// reconcile reads every node.
func (r *RedisClusterReconciler) refreshAfterMove(ctx context.Context, cluster *redisv1.RedisCluster,
	nodes []clusterNode, move slotMove) []clusterNode {
	for i := range nodes {
		if nodes[i].pod == move.from.pod || nodes[i].pod == move.to.pod {
			nodes[i].status = r.nodeStatus(ctx, cluster, nodes[i])
		}
	}
	return nodes
}

// moveSlot moves the keys of the slot and hands it over: the target imports
// it, the source sends its keys, and both take the new owner, the target
// first. Each step does nothing when done already, so a move cut short by
// the deadline, a restart or a failover goes on from where it is. It
// reports whether the slot was handed over before the deadline.
func (r *RedisClusterReconciler) moveSlot(ctx context.Context, cluster *redisv1.RedisCluster, move slotMove, deadline time.Time) (bool, error) {
	im := r.InstanceManager
	from, to := move.from, move.to
	if _, err := im.Cluster(ctx, to.host, imapi.ClusterImporting,
		imapi.ClusterRequest{Slot: move.slot, NodeID: from.status.NodeID}); err != nil {
		return false, err
	}
	for {
		result, err := im.Migrate(ctx, from.host,
			imapi.ClusterRequest{Slot: move.slot, NodeID: to.status.NodeID, Host: to.host})
		if err != nil {
			return false, err
		}
		if result.Done {
			break
		}
		if time.Now().After(deadline) {
			return false, nil
		}
	}
	for _, node := range []clusterNode{to, from} {
		if _, err := im.Cluster(ctx, node.host, imapi.ClusterSetNode,
			imapi.ClusterRequest{Slot: move.slot, NodeID: to.status.NodeID}); err != nil {
			return false, err
		}
	}
	logf.FromContext(ctx).Info("Moved slot", "slot", move.slot, "from", from.pod, "to", to.pod)
	slotsMovedTotal.WithLabelValues(cluster.Namespace, cluster.Name, strconv.Itoa(int(from.shard)), strconv.Itoa(int(to.shard))).Inc()
	return true, nil
}

// removeDrainedShards deletes the RedisInstances of the shards from
// spec.shards on, with their Pods and PVCs, once they are empty; then
// planCluster makes the other nodes forget their nodes. Deleting a shard
// that still serves a slot would lose its keys, so it waits until:
//   - every slot has a master in a shard that stays: a slot without one may
//     belong to a node of a removed shard that does not answer;
//   - no node has a slot on the way: the last move may still have to hand
//     its slot over on the source.
func (r *RedisClusterReconciler) removeDrainedShards(ctx context.Context, cluster *redisv1.RedisCluster,
	t topology, total int32) error {
	if total == cluster.Spec.Shards {
		return nil // no shard to remove
	}
	servedByRemaining := !slices.ContainsFunc(t.owners, func(o int) bool { return o < 0 || t.nodes[o].shard >= cluster.Spec.Shards })
	if !servedByRemaining || slices.ContainsFunc(t.nodes, hasSlotFlags) {
		return nil
	}
	for shard := cluster.Spec.Shards; shard < total; shard++ {
		child := &redisv1.RedisInstance{ObjectMeta: metav1.ObjectMeta{Name: shardName(cluster, shard), Namespace: cluster.Namespace}}
		logf.FromContext(ctx).Info("Deleting RedisInstance of removed shard", "name", child.Name)
		if err := r.Delete(ctx, child); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}
