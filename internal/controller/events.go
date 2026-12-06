package controller

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
)

// event is an Event the operator emits: its type, reason and action.
type event struct {
	eventType, reason, action string
}

// emit records e about obj, with a note from format and args.
func (e event) emit(rec events.EventRecorder, obj runtime.Object, format string, args ...any) {
	rec.Eventf(obj, nil, e.eventType, e.reason, e.action, format, args...)
}

// emitOnChange emits e with message when the condition is about to get
// that message, so a problem that lasts is told once, not on every
// reconcile. The message is the note as it is, never a format.
func (e event) emitOnChange(rec events.EventRecorder, obj runtime.Object, conditions []metav1.Condition,
	conditionType, message string) {
	if conditionChanged(conditions, conditionType, message) {
		e.emit(rec, obj, "%s", message)
	}
}

// The Events of the operator. Users, alerts and the e2e tests match their
// reasons, so a reason does not change.
var (
	// Switchovers and failovers.
	eventSwitchover              = event{corev1.EventTypeNormal, "Switchover", "Switchover"}
	eventSwitchoverCompleted     = event{corev1.EventTypeNormal, "SwitchoverCompleted", "Switchover"}
	eventSwitchoverFailed        = event{corev1.EventTypeWarning, "SwitchoverFailed", "Switchover"}
	eventSwitchoverRejected      = event{corev1.EventTypeWarning, "SwitchoverRejected", "Switchover"}
	eventPrimaryNodeCordoned     = event{corev1.EventTypeNormal, "PrimaryNodeCordoned", "Switchover"}
	eventRollingUpdateSwitchover = event{corev1.EventTypeNormal, "RollingUpdate", "Switchover"}
	eventRollingUpdateDeletePod  = event{corev1.EventTypeNormal, "RollingUpdate", "DeletePod"}
	eventFailoverStarted         = event{corev1.EventTypeWarning, "FailoverStarted", "Failover"}
	eventFailoverCompleted       = event{corev1.EventTypeNormal, "FailoverCompleted", "Failover"}

	// Scaling and volumes.
	eventScaleDownBlocked     = event{corev1.EventTypeWarning, "ScaleDownBlocked", "ScaleDown"}
	eventPrimaryVolumeFailing = event{corev1.EventTypeWarning, "PrimaryVolumeFailing", "Switchover"}
	eventReplicaVolumeDeleted = event{corev1.EventTypeWarning, "ReplicaVolumeFailing", "DeletePod"}
	eventReplicaVolumeLost    = event{corev1.EventTypeWarning, "ReplicaVolumeFailing", "Recreate"}
	eventVolumeUnavailable    = event{corev1.EventTypeWarning, "VolumeUnavailable", "Reconcile"}
	eventVolumeRecreated      = event{corev1.EventTypeNormal, "VolumeRecreated", "Reconcile"}
	eventInstanceRecreated    = event{corev1.EventTypeNormal, "InstanceRecreated", "Recreate"}
	eventRecreateRejected     = event{corev1.EventTypeWarning, "RecreateRejected", "Recreate"}

	// Configuration and security.
	eventInvalidCertificate   = event{corev1.EventTypeWarning, "InvalidCertificate", "TLS"}
	eventCAExpiresSoon        = event{corev1.EventTypeWarning, "CAExpiresSoon", "TLS"}
	eventInvalidExternalACL   = event{corev1.EventTypeWarning, "InvalidExternalACL", "Configure"}
	eventRulesRejected        = event{corev1.EventTypeWarning, "RulesRejected", "Configure"}
	eventParametersRejected   = event{corev1.EventTypeWarning, "ParametersRejected", "Configure"}
	eventMemoryLimitMissing   = event{corev1.EventTypeWarning, "MemoryLimitMissing", "Reconcile"}
	eventForeignNetworkPolicy = event{corev1.EventTypeWarning, "ForeignNetworkPolicy", "Isolate"}
)
