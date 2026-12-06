package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
	"github.com/MrPickle311/redis-operator/internal/imapi"
)

// reconcileConfig sends the configuration to every running Pod and sets the
// condition ParametersApplied from the options Redis refused. It returns true
// while a Pod could not be reached, so the reconcile is repeated.
func (r *RedisInstanceReconciler) reconcileConfig(ctx context.Context, instance *redisv1.RedisInstance) bool {
	logger := logf.FromContext(ctx)
	req := imapi.ConfigFor(instance)
	rejected := map[string]string{}
	answered, pending := false, false
	var changed []string

	for ordinal := range instance.Spec.Instances {
		var pod corev1.Pod
		name := instancePodName(instance, ordinal)
		if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: instance.Namespace}, &pod); err != nil || !isPodRunning(&pod) {
			continue
		}
		resp, err := r.InstanceManager.Config(ctx, podFQDN(instance, ordinal), req)
		if err != nil {
			pending = true
			logger.V(1).Info("Could not configure Redis yet", "pod", name, "reason", err.Error())
			continue
		}
		answered = true
		maps.Copy(rejected, resp.Rejected)
		if resp.Changed {
			logger.Info("Configured Redis", "pod", name)
			changed = append(changed, name)
		}
	}
	if answered {
		wasRejected := meta.IsStatusConditionFalse(instance.Status.Conditions, redisv1.ConditionParametersApplied)
		r.setParametersCondition(instance, rejected)
		logConfiguration(ctx, instance, changed, len(rejected) > 0, wasRejected)
	}
	return pending
}

// logConfiguration logs a row of the operations for a change Redis took on
// the Pods changed, or for a refusal that is new or gone.
func logConfiguration(ctx context.Context, instance *redisv1.RedisInstance, changed []string, rejected, wasRejected bool) {
	to := strings.Join(changed, ",")
	switch {
	case rejected && (len(changed) > 0 || !wasRejected):
		c := meta.FindStatusCondition(instance.Status.Conditions, redisv1.ConditionParametersApplied)
		endOperation(instance, opConfiguration, outcomeRejected, "", "", "to", to, "reason", c.Message)(ctx)
	case len(changed) > 0:
		endOperation(instance, opConfiguration, outcomeApplied, "", "", "to", to,
			"reason", "CONFIG SET of spec.redis on the Pods")(ctx)
	case wasRejected && !rejected:
		endOperation(instance, opConfiguration, outcomeApplied, "", "", "reason", "the refused options are gone")(ctx)
	}
}

// setParametersCondition sets ParametersApplied. Turning False also emits a
// Warning Event, once rather than on every reconcile.
func (r *RedisInstanceReconciler) setParametersCondition(instance *redisv1.RedisInstance, rejected map[string]string) {
	if len(rejected) == 0 {
		setInstanceCondition(instance, redisv1.ConditionParametersApplied, metav1.ConditionTrue, reasonApplied,
			"Every running instance has the configuration of spec.redis")
		return
	}
	message := "Redis refused " + refusals(rejected)
	if !meta.IsStatusConditionFalse(instance.Status.Conditions, redisv1.ConditionParametersApplied) {
		eventParametersRejected.emit(r.Recorder, instance, "%s", message)
	}
	setInstanceCondition(instance, redisv1.ConditionParametersApplied, metav1.ConditionFalse, reasonRejected, message)
}

// refusals lists what Redis refused, by name: "name: reason; ...".
func refusals(rejected map[string]string) string {
	lines := make([]string, 0, len(rejected))
	for _, name := range slices.Sorted(maps.Keys(rejected)) {
		lines = append(lines, fmt.Sprintf("%s: %s", name, rejected[name]))
	}
	return strings.Join(lines, "; ")
}
