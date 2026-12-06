package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
)

// setCondition sets a condition, for the generation of the object it belongs to.
func setCondition(conditions *[]metav1.Condition, generation int64, conditionType string,
	status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(conditions, metav1.Condition{
		Type: conditionType, Status: status, Reason: reason, Message: message, ObservedGeneration: generation,
	})
}

// setInstanceCondition sets a condition of the RedisInstance.
func setInstanceCondition(instance *redisv1.RedisInstance, conditionType string, status metav1.ConditionStatus, reason, message string) {
	setCondition(&instance.Status.Conditions, instance.Generation, conditionType, status, reason, message)
}

// setClusterCondition sets a condition of the RedisCluster.
func setClusterCondition(cluster *redisv1.RedisCluster, conditionType string, status metav1.ConditionStatus, reason, message string) {
	setCondition(&cluster.Status.Conditions, cluster.Generation, conditionType, status, reason, message)
}

// updateStatus writes the status of obj, current, when it differs from old.
func updateStatus[S any](ctx context.Context, c client.Client, obj client.Object, old, current *S) error {
	if equality.Semantic.DeepEqual(old, current) {
		return nil
	}
	return c.Status().Update(ctx, obj)
}

// conditionChanged reports whether the condition would get another message,
// e.g. to emit an Event once per problem rather than on every reconcile.
func conditionChanged(conditions []metav1.Condition, conditionType, message string) bool {
	previous := meta.FindStatusCondition(conditions, conditionType)
	return previous == nil || previous.Message != message
}
