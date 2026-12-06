package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
	"github.com/MrPickle311/redis-operator/internal/imapi"
)

// switchoverTimeout is how long the fenced primary may hold back writes while
// the target catches up. After it, the switchover fails and writes resume.
const switchoverTimeout = time.Minute

// switchoverPollInterval is how often a switchover checks the replication offsets.
const switchoverPollInterval = time.Second

// reconcileSwitchover moves the primary to the Pod in AnnotationPromote. It
// returns a non-zero Result while it waits for the target to catch up.
//
// Every step can be repeated: after a crash or a conflict, the next reconcile
// continues from status.targetPrimary.
func (r *RedisInstanceReconciler) reconcileSwitchover(ctx context.Context, instance *redisv1.RedisInstance) (ctrl.Result, error) {
	if meta.IsStatusConditionTrue(instance.Status.Conditions, redisv1.ConditionFailover) {
		return ctrl.Result{}, nil // status.targetPrimary belongs to the failover
	}
	if instance.Status.TargetPrimary == "" {
		if started, err := r.startRequestedSwitchover(ctx, instance); err != nil || !started {
			return ctrl.Result{}, err
		}
	}

	targetOrdinal, err := ordinalFromPodName(instance.Status.TargetPrimary, instance.Name)
	if err != nil {
		return ctrl.Result{}, err // validated when the switchover started
	}
	epoch := instance.Status.PrimaryEpoch
	primaryHost := podFQDN(instance, primaryOrdinal(instance))
	targetHost := podFQDN(instance, targetOrdinal)

	target, err := r.InstanceManager.Status(ctx, targetHost)
	if err != nil {
		return ctrl.Result{}, err
	}
	if target.Role == imapi.RoleMaster {
		// Promoted by an earlier pass that stopped before writing the status.
		return ctrl.Result{}, r.finishSwitchover(ctx, instance)
	}
	if started := meta.FindStatusCondition(instance.Status.Conditions, redisv1.ConditionSwitchover); started != nil &&
		time.Since(started.LastTransitionTime.Time) > switchoverTimeout {
		return ctrl.Result{}, r.abortSwitchover(ctx, instance, primaryHost)
	}

	// Fenced on every pass: it is idempotent and restarts the fence timeout.
	if err := r.InstanceManager.Fence(ctx, primaryHost, epoch); err != nil {
		return ctrl.Result{}, err
	}
	primary, err := r.InstanceManager.Status(ctx, primaryHost)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !caughtUp(primary, target) {
		return ctrl.Result{RequeueAfter: switchoverPollInterval}, nil
	}
	if _, err := r.InstanceManager.Promote(ctx, targetHost, epoch); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.finishSwitchover(ctx, instance)
}

// startRequestedSwitchover starts the switchover AnnotationPromote asks for,
// or rejects it. It reports whether one started.
func (r *RedisInstanceReconciler) startRequestedSwitchover(ctx context.Context, instance *redisv1.RedisInstance) (bool, error) {
	target, requested := pendingRequest(instance, redisv1.AnnotationPromote)
	if !requested {
		return false, nil
	}
	markHandled(instance, redisv1.AnnotationPromote)
	if reason := r.switchoverRejection(ctx, instance, target); reason != "" {
		if err := r.Status().Update(ctx, instance); err != nil {
			return false, err
		}
		r.rejectSwitchover(ctx, instance, target, reason)
		return false, nil
	}
	// startSwitchover writes the handled request with the new epoch.
	return true, r.startSwitchover(ctx, instance, target, "asked for with "+redisv1.AnnotationPromote)
}

// switchoverRejection explains why the primary cannot move to target, or
// returns "" when it can.
func (r *RedisInstanceReconciler) switchoverRejection(ctx context.Context, instance *redisv1.RedisInstance, target string) string {
	if instance.Status.CurrentPrimary == "" {
		return "the instance has no primary yet"
	}
	if target == instance.Status.CurrentPrimary {
		return "it is already the primary"
	}
	if ordinal, err := ordinalFromPodName(target, instance.Name); err != nil || ordinal >= instance.Spec.Instances {
		return "it is not an instance of this RedisInstance"
	}
	var pod corev1.Pod
	if err := r.Get(ctx, types.NamespacedName{Name: target, Namespace: instance.Namespace}, &pod); err != nil || !isPodReady(&pod) {
		return "the Pod is not Ready"
	}
	return ""
}

// startSwitchover records the target and takes a new epoch. It writes the
// status before any Instance Manager sees the epoch, and the update fails on a
// stale resourceVersion, so two operator leaders cannot both take it.
func (r *RedisInstanceReconciler) startSwitchover(ctx context.Context, instance *redisv1.RedisInstance, target, reason string) error {
	instance.Status.TargetPrimary = target
	instance.Status.PrimaryEpoch++
	r.setSwitchoverCondition(instance, metav1.ConditionTrue, reasonInProgress,
		fmt.Sprintf("Moving the primary from %s to %s", instance.Status.CurrentPrimary, target))
	if err := r.Status().Update(ctx, instance); err != nil {
		return err
	}
	startOperation(instance, target, reason)
	logf.FromContext(ctx).Info("Started switchover", "from", instance.Status.CurrentPrimary, "to", target,
		"epoch", instance.Status.PrimaryEpoch)
	return nil
}

// rejectSwitchover records a switchover to target that will not happen, and
// why, in a Warning Event.
func (r *RedisInstanceReconciler) rejectSwitchover(ctx context.Context, instance *redisv1.RedisInstance, target, reason string) {
	endOperation(instance, opSwitchover, outcomeRejected, "", "",
		"from", instance.Status.CurrentPrimary, "to", target, "reason", reason)(ctx)
	r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, "SwitchoverRejected", "Switchover",
		"Cannot switch over to %s: %s", target, reason)
}

// finishSwitchover makes the target the primary. The replication loop of the
// same reconcile then demotes the old primary, which also lifts its fence.
func (r *RedisInstanceReconciler) finishSwitchover(ctx context.Context, instance *redisv1.RedisInstance) error {
	from, to := instance.Status.CurrentPrimary, instance.Status.TargetPrimary
	logCompleted := endOperation(instance, opSwitchover, outcomeCompleted, to, redisv1.ConditionSwitchover, "from", from, "to", to)
	instance.Status.CurrentPrimary = to
	instance.Status.TargetPrimary = ""
	r.setSwitchoverCondition(instance, metav1.ConditionFalse, reasonCompleted, "The primary moved to "+to)
	if err := r.Status().Update(ctx, instance); err != nil {
		return err
	}
	logCompleted(ctx)
	r.Recorder.Eventf(instance, nil, corev1.EventTypeNormal, "SwitchoverCompleted", "Switchover",
		"Moved the primary from %s to %s", from, to)
	return nil
}

// abortSwitchover gives up when the target does not catch up in time and lets
// the current primary take writes again.
func (r *RedisInstanceReconciler) abortSwitchover(ctx context.Context, instance *redisv1.RedisInstance, primaryHost string) error {
	// Promoting the primary keeps its role and only lifts the fence.
	if _, err := r.InstanceManager.Promote(ctx, primaryHost, instance.Status.PrimaryEpoch); err != nil {
		return err
	}
	announce := r.failSwitchover(instance,
		fmt.Sprintf("%s did not catch up with the primary within %s", instance.Status.TargetPrimary, switchoverTimeout))
	if err := r.Status().Update(ctx, instance); err != nil {
		return err
	}
	announce(ctx)
	return nil
}

// failSwitchover ends the switchover to status.targetPrimary as failed, for
// message, in the status. The func it returns logs it and emits the Event;
// call it once the status is written.
func (r *RedisInstanceReconciler) failSwitchover(instance *redisv1.RedisInstance, message string) func(context.Context) {
	target := instance.Status.TargetPrimary
	instance.Status.TargetPrimary = ""
	logFailed := endOperation(instance, opSwitchover, outcomeFailed, target, redisv1.ConditionSwitchover,
		"from", instance.Status.CurrentPrimary, "to", target, "reason", message)
	r.setSwitchoverCondition(instance, metav1.ConditionFalse, reasonFailed, message)
	return func(ctx context.Context) {
		logFailed(ctx)
		r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, "SwitchoverFailed", "Switchover", message)
	}
}

func (r *RedisInstanceReconciler) setSwitchoverCondition(instance *redisv1.RedisInstance, status metav1.ConditionStatus, reason, message string) {
	setInstanceCondition(instance, redisv1.ConditionSwitchover, status, reason, message)
}

// caughtUp reports whether the target holds every write of the fenced
// primary, or was already promoted by an earlier pass.
func caughtUp(primary, target imapi.InstanceStatus) bool {
	if target.Role == imapi.RoleMaster {
		return true
	}
	return target.ReplID == primary.ReplID && target.Offset >= primary.Offset
}
