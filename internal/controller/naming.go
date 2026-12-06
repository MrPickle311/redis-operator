package controller

import (
	"fmt"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
	"github.com/MrPickle311/redis-operator/internal/imapi"
)

// The kinds of the operator, in references such as spec.targetRef and owner
// references, and in metrics.
const (
	kindRedisInstance = "RedisInstance"
	kindRedisCluster  = "RedisCluster"
	kindRedisUser     = "RedisUser"
)

// Reasons shared by the conditions of the operator.
const (
	reasonReady    = "Ready"
	reasonApplied  = "Applied"
	reasonRejected = "Rejected"
	reasonPending  = "Pending"
	// Of the Switchover and Failover conditions; reasonFailed is read too,
	// see updatePrimary.
	reasonInProgress = "InProgress"
	reasonCompleted  = "Completed"
	reasonFailed     = "Failed"
	// Of the Migrating condition of a RedisCluster.
	reasonMoving   = "Moving"
	reasonWaiting  = "Waiting"
	reasonBalanced = "Balanced"
	reasonBlocked  = "Blocked"
)

// Labels set on every Pod. Services select Pods by them, and users can rely on
// them in their own NetworkPolicies, so they are part of the public contract.
const (
	labelName = "app.kubernetes.io/name"
	// labelInstance is the operator's own: Argo CD with label tracking takes
	// any object with app.kubernetes.io/instance for one of its own.
	labelInstance = "redis.operator.com/instance"
	labelRole     = "redis.operator.com/role"

	rolePrimary = "primary"
	roleReplica = "replica"
	appName     = "redis"
)

// controllerVolume is the emptyDir at imapi.ControllerDir: the initContainer
// copies the Instance Manager binary into it, and the redis container runs it
// from imapi.ManagerPath.
const controllerVolume = "controller"

// The volume of the instance, mounted at imapi.DataDir, and the
// volumes with the Secrets the Instance Manager reads.
const (
	dataVolume         = "data"
	certificatesVolume = "certificates"  // TLS of the Instance Manager API
	internalAuthVolume = "internal-auth" // passwords of the internal users
	apiAccessVolume    = "kube-api-access"
)

// The suffixes of the client Services of an instance outside a RedisCluster:
// -rw selects the primary, -ro the replicas, -r every instance.
const (
	serviceRW = "rw"
	serviceRO = "ro"
	serviceR  = "r"
)

// clientServiceNames returns the names of the client Services, in the order
// rw, ro, r.
func clientServiceNames(instance *redisv1.RedisInstance) []string {
	return []string{instance.Name + "-" + serviceRW, instance.Name + "-" + serviceRO, instance.Name + "-" + serviceR}
}

// instancePodName returns the name of the Pod for the given ordinal.
func instancePodName(instance *redisv1.RedisInstance, ordinal int32) string {
	return ordinalName(instance.Name, ordinal)
}

// ordinalName returns name with an ordinal: a Pod of an instance, or a shard
// of a RedisCluster.
func ordinalName(name string, ordinal int32) string {
	return fmt.Sprintf("%s-%d", name, ordinal)
}

// headlessServiceName returns the name of the headless Service that gives
// every Pod a stable DNS record.
func headlessServiceName(instance *redisv1.RedisInstance) string {
	return imapi.HeadlessServiceName(instance.Name)
}

// podFQDN returns the stable DNS name of the instance with the given ordinal.
func podFQDN(instance *redisv1.RedisInstance, ordinal int32) string {
	return imapi.PodFQDN(instancePodName(instance, ordinal), instance.Name, instance.Namespace)
}

// instanceAccountName returns the name of the ServiceAccount, Role and
// RoleBinding of the Instance Managers.
func instanceAccountName(instance *redisv1.RedisInstance) string {
	return instance.Name + "-instance"
}

// serverSecretName returns the name of the Secret with the TLS certificate
// of the Instance Manager API.
func serverSecretName(instance *redisv1.RedisInstance) string {
	return instance.Name + "-im-tls"
}

// internalAuthSecretName returns the name of the Secret with the passwords of
// the internal Redis users, one for every shard of a RedisCluster.
func internalAuthSecretName(instance *redisv1.RedisInstance) string {
	if cluster := clusterOf(instance); cluster != "" {
		return clusterInternalAuthSecretName(cluster)
	}
	return instance.Name + "-internal-auth"
}

// clusterInternalAuthSecretName returns the Secret with the passwords of the
// internal users of every shard of the RedisCluster.
func clusterInternalAuthSecretName(cluster string) string {
	return cluster + "-internal-auth"
}

// serverCertDNSName returns the wildcard name that matches podFQDN of every
// ordinal, so one certificate serves the whole instance.
func serverCertDNSName(instance *redisv1.RedisInstance) string {
	return fmt.Sprintf("*.%s.%s.svc", headlessServiceName(instance), instance.Namespace)
}

// pvcName returns the PVC the spec chooses for the instance with the given
// ordinal. The second value is true when it comes from
// spec.storage.existingClaims. It is read only when the instance is bound to
// a volume; after that status.volumes decides.
func pvcName(instance *redisv1.RedisInstance, ordinal int32) (string, bool) {
	for _, c := range instance.Spec.Storage.ExistingClaims {
		if c.InstanceOrdinal == ordinal {
			return c.ClaimName, true
		}
	}
	return generatedPVCName(instance, ordinal), false
}

// generatedPVCName returns the name of the PVC the operator generates for the
// instance with the given ordinal from spec.storage.volumeClaimTemplate.
func generatedPVCName(instance *redisv1.RedisInstance, ordinal int32) string {
	return fmt.Sprintf("%s-%d-data", instance.Name, ordinal)
}

// primaryOrdinal returns the ordinal of the current primary: the Pod in
// status.currentPrimary, or 0 for a new instance that has none yet.
func primaryOrdinal(instance *redisv1.RedisInstance) int32 {
	ordinal, err := ordinalFromPodName(instance.Status.CurrentPrimary, instance.Name)
	if err != nil {
		return 0
	}
	return ordinal
}

// podRole returns the role of the instance with the given ordinal.
func podRole(instance *redisv1.RedisInstance, ordinal int32) string {
	if ordinal == primaryOrdinal(instance) {
		return rolePrimary
	}
	return roleReplica
}

// rolePodLabels returns the labels of a Pod of the RedisInstance in role.
func rolePodLabels(instance *redisv1.RedisInstance, role string) map[string]string {
	labels := map[string]string{labelName: appName, labelInstance: instance.Name, labelRole: role}
	if cluster := clusterOf(instance); cluster != "" {
		labels[labelCluster] = cluster
	}
	return labels
}

// instanceSelector matches every Pod of the RedisInstance.
func instanceSelector(instance *redisv1.RedisInstance) map[string]string {
	return map[string]string{labelInstance: instance.Name}
}

// clusterSelector matches every Pod of every shard of the RedisCluster.
func clusterSelector(cluster string) map[string]string {
	return map[string]string{labelCluster: cluster}
}
