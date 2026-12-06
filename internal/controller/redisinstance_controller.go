/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
	"github.com/MrPickle311/redis-operator/internal/imapi"
	"github.com/MrPickle311/redis-operator/internal/imclient"
	"github.com/MrPickle311/redis-operator/internal/pki"
)

// RedisInstanceReconciler reconciles a RedisInstance object
type RedisInstanceReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// OperatorImage is the image of the operator itself. Its initContainer
	// copies the Instance Manager binary into every Redis Pod.
	OperatorImage string
	// CA signs the certificates of the Instance Manager API; see EnsureCA.
	CA pki.KeyPair
	// InstanceManager reads the state of every instance over mTLS.
	InstanceManager *imclient.Client
	// Recorder emits the Events of RedisInstances.
	Recorder events.EventRecorder
	// OperatorNamespace is where the Pods of the operator run; the
	// NetworkPolicy of an instance lets them in.
	OperatorNamespace string
}

// +kubebuilder:rbac:groups=redis.operator.com,resources=redisinstances,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=redis.operator.com,resources=redisinstances/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=redis.operator.com,resources=redisinstances/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch
// +kubebuilder:rbac:groups=redis.operator.com,resources=redisusers,verbs=get;list;watch

// buildRedisPod returns the Pod of the instance with the given ordinal, with
// claimName, the PVC bound in status.volumes, as its data volume.
func buildRedisPod(instance *redisv1.RedisInstance, ordinal int32, operatorImage, claimName string) *corev1.Pod {
	security := &corev1.SecurityContext{
		AllowPrivilegeEscalation: new(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
	controllerMount := corev1.VolumeMount{Name: controllerVolume, MountPath: imapi.ControllerDir}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instancePodName(instance, ordinal),
			Namespace: instance.Namespace,
			Labels:    rolePodLabels(instance, podRole(instance, ordinal)),
		},
		Spec: corev1.PodSpec{
			Affinity:                     podAffinity(instance),
			Hostname:                     instancePodName(instance, ordinal),
			Subdomain:                    headlessServiceName(instance),
			ServiceAccountName:           instanceAccountName(instance),
			AutomountServiceAccountToken: new(false),
			SecurityContext: &corev1.PodSecurityContext{
				RunAsUser:      new(int64(999)),
				FSGroup:        new(int64(999)),
				RunAsNonRoot:   new(true),
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			InitContainers: []corev1.Container{{
				Name:            "bootstrap",
				Image:           operatorImage,
				Command:         []string{"/manager", imapi.CommandBootstrap, imapi.ManagerPath},
				VolumeMounts:    []corev1.VolumeMount{controllerMount},
				SecurityContext: security,
			}},
			Containers: []corev1.Container{redisContainer(instance, controllerMount, security)},
			Volumes:    podVolumes(instance, claimName),
		},
	}

	if instance.Spec.TLS.TLSEnabled() {
		mountRedisTLS(pod, instance)
	}
	if instance.Spec.Monitoring.Enabled {
		pod.Spec.Containers = append(pod.Spec.Containers, exporterContainer(instance, controllerMount, security))
	}
	pod.Annotations = map[string]string{annotationSpecHash: specHash(&pod.Spec)}
	return pod
}

// redisContainer runs the Instance Manager, which starts redis-server.
func redisContainer(instance *redisv1.RedisInstance, controllerMount corev1.VolumeMount,
	security *corev1.SecurityContext) corev1.Container {
	ports := []corev1.ContainerPort{
		{ContainerPort: imapi.RedisPort, Name: appName},
		{ContainerPort: imapi.ProbePort, Name: "probes"},
		{ContainerPort: imapi.StatusPort, Name: "status"},
	}
	if clusterOf(instance) != "" {
		ports = append(ports, corev1.ContainerPort{ContainerPort: imapi.ClusterBusPort, Name: "cluster-bus"})
	}
	return corev1.Container{
		Name:           appName,
		Image:          instance.Spec.Image,
		Ports:          ports,
		ReadinessProbe: imProbe("/readyz"),
		LivenessProbe:  imProbe("/healthz"),
		Command:        instanceCommand(instance),
		Env: []corev1.EnvVar{
			fieldEnv(imapi.EnvPodName, "metadata.name"),
			fieldEnv(imapi.EnvPodNamespace, "metadata.namespace"),
		},
		Resources: instance.Spec.Resources,
		VolumeMounts: []corev1.VolumeMount{
			{Name: dataVolume, MountPath: imapi.DataDir},
			controllerMount,
			{Name: certificatesVolume, MountPath: imapi.CertificatesDir, ReadOnly: true},
			{Name: internalAuthVolume, MountPath: imapi.InternalAuthDir, ReadOnly: true},
			{Name: apiAccessVolume, MountPath: serviceAccountDir, ReadOnly: true},
		},
		SecurityContext: security,
	}
}

// podVolumes returns the volumes of a Pod of the instance, with claimName as
// its data volume.
func podVolumes(instance *redisv1.RedisInstance, claimName string) []corev1.Volume {
	secret := func(name string) corev1.VolumeSource {
		return corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: name}}
	}
	return []corev1.Volume{
		{Name: controllerVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: apiAccessVolume, VolumeSource: apiAccessVolumeSource()},
		{Name: internalAuthVolume, VolumeSource: secret(internalAuthSecretName(instance))},
		{Name: dataVolume, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claimName},
		}},
		{Name: certificatesVolume, VolumeSource: secret(serverSecretName(instance))},
	}
}

// instanceCommand runs the Instance Manager, which starts redis-server.
func instanceCommand(instance *redisv1.RedisInstance) []string {
	opts := imapi.Options{
		Instance: instance.Name,
		// Only what Redis reads at start: the rest goes with POST /config.
		Databases:   int(instance.Spec.Redis.Startup.Databases),
		IOThreads:   int(instance.Spec.Redis.Startup.IOThreads),
		DefaultUser: instance.Spec.ACL.DefaultUser == redisv1.DefaultUserEnabled,
		Cluster:     clusterOf(instance) != "",
		TLS:         instance.Spec.TLS.TLSEnabled(),
		// A flag, so a change rolls the Pods: replicas first, which show their
		// certificate before the primary starts to ask for one.
		TLSClientAuth: string(instance.Spec.TLS.ClientAuth),
	}
	return append([]string{imapi.ManagerPath}, opts.Args()...)
}

// imProbe checks the given path on the probe port of the Instance Manager.
func imProbe(path string) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{Path: path, Port: intstr.FromInt32(imapi.ProbePort)},
		},
		PeriodSeconds: 5,
	}
}

// cleanupExcessPods deletes the Pods, of podExists, above spec.instances, with
// their generated PVCs. The primary stays until it has moved.
func (r *RedisInstanceReconciler) cleanupExcessPods(ctx context.Context, instance *redisv1.RedisInstance,
	podExists map[int32]bool) error {
	for _, ordinal := range slices.Sorted(maps.Keys(podExists)) {
		name := instancePodName(instance, ordinal)
		if ordinal < instance.Spec.Instances {
			continue
		}
		if name == instance.Status.CurrentPrimary {
			// Deleting the primary would lose the writes not yet replicated.
			// A shard moves its master on its own, see reconcileShardScaleDown.
			if clusterOf(instance) == "" {
				eventScaleDownBlocked.emit(r.Recorder, instance, "Pod %s is the primary; switch over to a remaining instance first", name)
			}
			continue
		}
		logf.FromContext(ctx).Info("Removing redundant Pod", "name", name)
		if err := r.deletePod(ctx, instance, ordinal); err != nil {
			return err
		}
		if err := r.deleteOwnedPVC(ctx, instance, ordinal); err != nil {
			return err
		}
	}
	return nil
}

func ordinalFromPodName(podName, instanceName string) (int32, error) {
	prefix := instanceName + "-"
	if !strings.HasPrefix(podName, prefix) {
		return 0, fmt.Errorf("name %q does not fit to the pattern", podName)
	}
	suffix := strings.TrimPrefix(podName, prefix)
	n, err := strconv.ParseInt(suffix, 10, 32)
	if err != nil {
		return 0, err
	}
	return int32(n), nil
}

// buildClientService returns the ClusterIP Service <name>-<suffix> for clients.
// It selects the Pods of the instance, narrowed down by the extra labels.
func buildClientService(instance *redisv1.RedisInstance, suffix string, extra map[string]string) *corev1.Service {
	selector := instanceSelector(instance)
	maps.Copy(selector, extra)

	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instance.Name + "-" + suffix,
			Namespace: instance.Namespace,
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: selector,
			Ports: []corev1.ServicePort{
				{Port: imapi.RedisPort, TargetPort: intstr.FromInt32(imapi.RedisPort), Name: appName},
			},
		},
	}
}

func buildHeadlessService(instance *redisv1.RedisInstance) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      headlessServiceName(instance),
			Namespace: instance.Namespace,
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: corev1.ClusterIPNone,
			// DNS records must exist before Pods are Ready: a replica has to
			// resolve the primary while it is still syncing.
			PublishNotReadyAddresses: true,
			Selector:                 instanceSelector(instance),
			Ports: []corev1.ServicePort{
				{
					Port:       imapi.RedisPort,
					TargetPort: intstr.FromInt32(imapi.RedisPort),
					Name:       appName,
				},
			},
		},
	}
}

// ensureService creates desired, owned by owner, unless it exists: an
// existing Service stays as it is.
func ensureService(ctx context.Context, c client.Client, scheme *runtime.Scheme, owner client.Object, desired *corev1.Service) error {
	if err := ctrl.SetControllerReference(owner, desired, scheme); err != nil {
		return err
	}
	var existing corev1.Service
	err := c.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	if apierrors.IsNotFound(err) {
		logf.FromContext(ctx).Info("Creating Service", "name", desired.Name)
		return ignoreAlreadyExists(c.Create(ctx, desired))
	}
	return err
}

func buildRedisPVC(instance *redisv1.RedisInstance, ordinal int32) *corev1.PersistentVolumeClaim {
	volumeClaimTemplate := instance.Spec.Storage.VolumeClaimTemplate
	name := generatedPVCName(instance, ordinal)

	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: instance.Namespace,
			// Lets a snapshot schedule select the volumes of the instance.
			Labels: instanceSelector(instance),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: volumeClaimTemplate.Size,
				},
			},
			StorageClassName: volumeClaimTemplate.StorageClassName,
		},
	}
}

// ensureRoleLabel sets the role label on an existing Pod. The -rw and -ro
// Services select Pods by this label, so it decides where client traffic goes.
func (r *RedisInstanceReconciler) ensureRoleLabel(ctx context.Context, instance *redisv1.RedisInstance, pod *corev1.Pod, role string) error {
	oldRole := pod.Labels[labelRole]
	if oldRole == role {
		return nil
	}

	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[labelRole] = role

	logf.FromContext(ctx).Info("Updated Pod role label", "name", pod.Name, "role", role)
	if err := r.Patch(ctx, pod, patch); err != nil || oldRole == "" {
		return err
	}
	// The disruption controller recounts only the budget the Pod now matches:
	// the budget of the old role would go on counting it, and let a drain
	// evict the primary. Any change of the budget makes it recount.
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: pdbName(instance, oldRole), Namespace: instance.Namespace}}
	recount := fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%q}}}`, annotationRecount, pod.ResourceVersion)
	return client.IgnoreNotFound(r.Patch(ctx, pdb, client.RawPatch(types.MergePatchType, recount)))
}

// deleteOwnedPVC deletes the generated PVC of the given ordinal, but only
// when the RedisInstance owns it. A PVC created by the user, even one with a
// matching name, holds data the operator must never touch.
func (r *RedisInstanceReconciler) deleteOwnedPVC(ctx context.Context, instance *redisv1.RedisInstance, ordinal int32) error {
	currentPvcName := generatedPVCName(instance, ordinal)

	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, types.NamespacedName{Name: currentPvcName, Namespace: instance.Namespace}, &pvc); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(&pvc, instance) {
		return nil
	}

	logf.FromContext(ctx).Info("Deleting PVC of removed instance", "name", pvc.Name)
	return client.IgnoreNotFound(r.Delete(ctx, &pvc))
}

// Reconcile brings the Pods, Services, Secrets and replication of a
// RedisInstance to its spec. A shard of a RedisCluster ends in
// reconcileShard, any other instance in reconcileStandalone.
func (r *RedisInstanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var instance redisv1.RedisInstance
	if err := r.Get(ctx, req.NamespacedName, &instance); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	saved := instance.Status.DeepCopy()
	// First: it compares with the volumes before this reconcile changes them.
	startScaling(ctx, &instance)
	// ponytail: the primary never changes before failover (step 4), so the epoch stays 1.
	instance.Status.PrimaryEpoch = max(instance.Status.PrimaryEpoch, 1)

	if err := r.ensureDependents(ctx, &instance); err != nil {
		return ctrl.Result{}, err
	}
	// Before anything reads the primary: Redis Cluster elects it in a shard.
	if clusterOf(&instance) != "" {
		if err := r.observeShardPrimary(ctx, &instance); err != nil {
			return ctrl.Result{}, err
		}
	}
	forgetRemovedRequests(&instance)
	if err := r.reconcileRecreate(ctx, &instance); err != nil {
		return ctrl.Result{}, err
	}
	podExists, err := r.existingPods(ctx, &instance)
	if err != nil {
		return ctrl.Result{}, err
	}
	claims, err := r.reconcileVolumes(ctx, &instance, podExists)
	if err != nil {
		return ctrl.Result{}, err
	}
	// Right away, before any Pod mounts a volume: the binding and the UID of
	// its PVC must be recorded even when this pass returns early below.
	if err := r.saveStatus(ctx, &instance, saved); err != nil {
		return ctrl.Result{}, err
	}
	pods, err := r.reconcilePods(ctx, &instance, claims, podExists)
	if err != nil {
		// A Pod created meanwhile: its event brings the next pass.
		return ctrl.Result{}, ignoreAlreadyExists(err)
	}

	if clusterOf(&instance) != "" {
		return r.reconcileShard(ctx, &instance, saved, pods)
	}
	return r.reconcileStandalone(ctx, &instance, saved, pods)
}

// ensureDependents creates or updates what the Pods of the instance use:
// Secrets, the ServiceAccount, PodDisruptionBudgets, the NetworkPolicy and
// Services. Before the Pods: they cannot start until the Secrets they mount
// exist.
func (r *RedisInstanceReconciler) ensureDependents(ctx context.Context, instance *redisv1.RedisInstance) error {
	for _, ensure := range []func(context.Context, *redisv1.RedisInstance) error{
		r.ensureServerSecret, r.reconcileRedisTLS, r.ensureInternalAuthSecret, r.ensureInstanceAccount,
		r.reconcilePDBs, r.reconcileNetworkPolicy, r.reconcileACLSecret, r.ensureServices,
	} {
		if err := ensure(ctx, instance); err != nil {
			return err
		}
	}
	return nil
}

// ensureServices creates the Services of the instance. A shard has no client
// Services: clients of a Redis Cluster reach every node by its name, after
// the seed Service of the RedisCluster.
func (r *RedisInstanceReconciler) ensureServices(ctx context.Context, instance *redisv1.RedisInstance) error {
	services := []*corev1.Service{buildHeadlessService(instance)}
	if clusterOf(instance) == "" {
		services = append(services,
			buildClientService(instance, serviceRW, map[string]string{labelRole: rolePrimary}),
			buildClientService(instance, serviceRO, map[string]string{labelRole: roleReplica}),
			buildClientService(instance, serviceR, nil),
		)
	}
	for _, svc := range services {
		if err := ensureService(ctx, r.Client, r.Scheme, instance, svc); err != nil {
			return err
		}
	}
	return nil
}

// saveStatus writes the status of the instance when it differs from saved,
// and then copies it into saved.
func (r *RedisInstanceReconciler) saveStatus(ctx context.Context, instance *redisv1.RedisInstance,
	saved *redisv1.RedisInstanceStatus) error {
	if err := updateStatus(ctx, r.Client, instance, saved, &instance.Status); err != nil {
		return err
	}
	instance.Status.DeepCopyInto(saved)
	return nil
}

// podsState is what reconcilePods found in the Pods of an instance.
type podsState struct {
	// ready holds the ordinals of the Pods that are Ready and not deleted.
	ready map[int32]bool
	// outdated holds the ordinals of the Pods the rollout has to update.
	outdated []int32
	// settled counts the Pods Ready for rolloutSettleTime, and settleWait is
	// how long until every Ready Pod is: the rollout waits for that.
	settled    int32
	settleWait time.Duration
	// memoryUnlimited reports a Pod without a memory limit.
	memoryUnlimited bool
	// healthy reports that every Pod has settled and every volume is Ready.
	healthy bool
}

func (p *podsState) readyCount() int32 {
	return int32(len(p.ready))
}

// countReady records the Pod of the ordinal when it is Ready: in ready, and
// in settled or settleWait. A deleted Pod is going down even while it still
// reports Ready.
func (p *podsState) countReady(ordinal int32, pod *corev1.Pod) {
	if !isPodReady(pod) || !pod.DeletionTimestamp.IsZero() {
		return
	}
	p.ready[ordinal] = true
	if wait := rolloutSettleTime - readyFor(pod); wait > 0 {
		p.settleWait = max(p.settleWait, wait)
	} else {
		p.settled++
	}
}

// recordPods writes what pods found to the status: the MemoryLimited
// condition, the number of Ready instances and the phase.
func (r *RedisInstanceReconciler) recordPods(instance *redisv1.RedisInstance, pods podsState) {
	r.setMemoryLimitedCondition(instance, pods.memoryUnlimited)
	instance.Status.ReadyInstances = pods.readyCount()
	instance.Status.Phase = fmt.Sprintf("%d/%d ready", pods.readyCount(), instance.Spec.Instances)
}

// reconcilePods creates the missing Pods of the instance, labels the others
// with their role and deletes those above spec.instances. A Pod is created
// only on a Ready volume, one of claims.
func (r *RedisInstanceReconciler) reconcilePods(ctx context.Context, instance *redisv1.RedisInstance,
	claims map[int32]string, podExists map[int32]bool) (podsState, error) {
	pods := podsState{ready: map[int32]bool{}}
	for ordinal := range instance.Spec.Instances {
		claimName, ok := claims[ordinal]
		if !ok && !podExists[ordinal] {
			continue // no usable volume, reported in StorageReady
		}
		if err := r.ensurePod(ctx, instance, ordinal, claimName, &pods); err != nil {
			return pods, err
		}
	}
	if err := r.cleanupExcessPods(ctx, instance, podExists); err != nil {
		return pods, err
	}
	pods.healthy = pods.settled == instance.Spec.Instances && len(claims) == int(instance.Spec.Instances)
	return pods, nil
}

// ensurePod creates the Pod of the ordinal, or labels the existing one with
// its role and records its state in pods. claimName is empty while the
// volume of the Pod is not Ready: then the Pod is neither created nor
// updated.
func (r *RedisInstanceReconciler) ensurePod(ctx context.Context, instance *redisv1.RedisInstance, ordinal int32,
	claimName string, pods *podsState) error {
	desired := buildRedisPod(instance, ordinal, r.OperatorImage, claimName)
	if err := ctrl.SetControllerReference(instance, desired, r.Scheme); err != nil {
		return err
	}

	var existing corev1.Pod
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	if apierrors.IsNotFound(err) {
		if claimName == "" {
			return nil // the Pod was deleted meanwhile, and its volume is not usable
		}
		logf.FromContext(ctx).Info("Creating Pod", "name", desired.Name)
		if err := r.Create(ctx, desired); err != nil {
			return err
		}
		pods.memoryUnlimited = pods.memoryUnlimited || !hasMemoryLimit(desired)
		return nil
	} else if err != nil {
		return err
	}

	if err := r.ensureRoleLabel(ctx, instance, &existing, podRole(instance, ordinal)); err != nil {
		return err
	}
	pods.countReady(ordinal, &existing)
	if claimName != "" && isOutdated(&existing, desired) {
		pods.outdated = append(pods.outdated, ordinal)
	}
	pods.memoryUnlimited = pods.memoryUnlimited || !hasMemoryLimit(&existing)
	return nil
}

// reconcileStandalone finishes the reconcile of an instance outside a
// RedisCluster once its Pods exist: it fails over, rolls out and switches
// over the primary, points the replicas at it and reports the state.
func (r *RedisInstanceReconciler) reconcileStandalone(ctx context.Context, instance *redisv1.RedisInstance,
	saved *redisv1.RedisInstanceStatus, pods podsState) (ctrl.Result, error) {
	// Before the rollout and the switchover: both need a primary that works.
	retryFailover, err := r.reconcileFailures(ctx, instance, pods.ready)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Before the switchover: the update of the primary starts one.
	retryRollout, rolloutErr := r.reconcileRollout(ctx, instance, pods.outdated, pods.healthy)
	if len(pods.outdated) > 0 && !pods.healthy && pods.settleWait > 0 {
		retryRollout = soonest(retryRollout, pods.settleWait)
	}
	endScaling(ctx, instance, pods.readyCount())
	// Written now, as a waiting switchover returns early below.
	meta.SetStatusCondition(&instance.Status.Conditions, readyCondition(instance, pods.readyCount(), len(pods.outdated)))
	if err := r.saveStatus(ctx, instance, saved); err != nil {
		return ctrl.Result{}, err
	}
	if rolloutErr != nil {
		return ctrl.Result{}, rolloutErr
	}
	// Before the primary is read: a completed switchover changes it, and
	// reconcileReplication then demotes the old primary.
	if result, err := r.reconcileSwitchover(ctx, instance); err != nil || !result.IsZero() {
		return result, err
	}
	var primaryPod corev1.Pod
	if err := r.Get(ctx, types.NamespacedName{
		Name:      instancePodName(instance, primaryOrdinal(instance)),
		Namespace: instance.Namespace,
	}, &primaryPod); err != nil {
		// A primary that is gone may still need a failover.
		return ctrl.Result{RequeueAfter: retryFailover}, client.IgnoreNotFound(err)
	}
	if primaryPod.Status.PodIP == "" {
		return ctrl.Result{RequeueAfter: requeueSoon}, nil
	}

	pending := r.reconcileReplication(ctx, instance)
	pending = r.reconcileConfig(ctx, instance) || pending
	pending = r.reconcileACLApplied(ctx, instance) || pending

	r.recordPods(instance, pods)
	instance.Status.CurrentPrimary = primaryPod.Name
	if err := r.saveStatus(ctx, instance, saved); err != nil {
		return ctrl.Result{}, err
	}
	if pending {
		return ctrl.Result{RequeueAfter: requeueSoon}, nil
	}
	return ctrl.Result{RequeueAfter: soonest(retryRollout, retryFailover)}, nil
}

// reconcileFailures handles a primary that failed or never started safely,
// failing volumes and cordoned nodes. It returns when to look again.
func (r *RedisInstanceReconciler) reconcileFailures(ctx context.Context, instance *redisv1.RedisInstance,
	ready map[int32]bool) (time.Duration, error) {
	retrySafeStart, err := r.reconcileSafeStart(ctx, instance)
	if err != nil {
		return 0, err
	}
	retryFailover, err := r.reconcileFailover(ctx, instance)
	if err != nil {
		return 0, err
	}
	endVolumeOperations(ctx, instance, ready)
	if err := r.reconcileVolumeFailures(ctx, instance, ready); err != nil {
		return 0, err
	}
	if err := r.reconcileCordon(ctx, instance); err != nil {
		return 0, err
	}
	return soonest(retryFailover, retrySafeStart), nil
}

// reconcileReplication points every running replica at the primary. It
// reports whether a replica could not be reached, to try again soon.
func (r *RedisInstanceReconciler) reconcileReplication(ctx context.Context, instance *redisv1.RedisInstance) bool {
	logger := logf.FromContext(ctx)
	primary := primaryOrdinal(instance)
	primaryHost := podFQDN(instance, primary)
	pending := false
	for ordinal := range instance.Spec.Instances {
		if ordinal == primary {
			continue
		}
		replicaName := instancePodName(instance, ordinal)
		var replicaPod corev1.Pod
		if err := r.Get(ctx, types.NamespacedName{Name: replicaName, Namespace: instance.Namespace}, &replicaPod); err != nil {
			continue
		}
		// Running, not Ready: a replica becomes Ready only after its first
		// sync, which never happens while it replicates from a wrong primary.
		if !isPodRunning(&replicaPod) {
			continue
		}

		changed, err := r.InstanceManager.ReplicaOf(ctx, podFQDN(instance, ordinal), instance.Status.PrimaryEpoch, primaryHost)
		if err != nil {
			pending = true
			if isPodReady(&replicaPod) {
				logger.Error(err, "Failed to configure replication", "pod", replicaName)
			} else {
				// A starting Instance Manager answers only once redis-server runs.
				logger.V(1).Info("Instance Manager not reachable yet", "pod", replicaName, "reason", err.Error())
			}
			continue
		}
		if changed {
			logger.Info("Configured replication", "pod", replicaName, "primary", primaryHost)
		}
	}
	return pending
}

// requeueSoon is how long a reconcile waits for something that is pending,
// such as an Instance Manager that does not answer yet.
const requeueSoon = 5 * time.Second

// clusterResyncInterval is how often a RedisCluster and its shards are read
// again while nothing is pending: Redis Cluster changes, e.g. fails over, on
// its own, without an event of Kubernetes.
const clusterResyncInterval = 30 * time.Second

// soonest returns the shortest of the positive durations, or 0 for none.
func soonest(durations ...time.Duration) time.Duration {
	var first time.Duration
	for _, d := range durations {
		if d > 0 && (first == 0 || d < first) {
			first = d
		}
	}
	return first
}

// existingPods tells which ordinals have a Pod, including one being deleted.
func (r *RedisInstanceReconciler) existingPods(ctx context.Context, instance *redisv1.RedisInstance) (map[int32]bool, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(instance.Namespace), client.MatchingLabels(instanceSelector(instance))); err != nil {
		return nil, err
	}
	exists := make(map[int32]bool, len(pods.Items))
	for _, pod := range pods.Items {
		if ordinal, err := ordinalFromPodName(pod.Name, instance.Name); err == nil {
			exists[ordinal] = true
		}
	}
	return exists, nil
}

// readyFor returns how long the Pod has been Ready, or 0 when it is not.
func readyFor(pod *corev1.Pod) time.Duration {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return time.Since(cond.LastTransitionTime.Time)
		}
	}
	return 0
}

// isPodRunning reports whether the Pod runs, with an address, and is not
// being deleted: its Instance Manager may answer.
func isPodRunning(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodRunning && pod.Status.PodIP != "" && pod.DeletionTimestamp.IsZero()
}

func isPodReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func ignoreAlreadyExists(err error) error {
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// instancesWhere returns a request for every RedisInstance in the namespace
// of event that keep selects. A failed list is logged, with the kind and the
// name of event, and gives none.
func (r *RedisInstanceReconciler) instancesWhere(ctx context.Context, event client.Object, kind string,
	keep func(*redisv1.RedisInstance) bool) []reconcile.Request {
	var instances redisv1.RedisInstanceList
	if err := r.List(ctx, &instances, client.InNamespace(event.GetNamespace())); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to list RedisInstances for an event", "kind", kind, "name", event.GetName())
		return nil
	}
	return requestsFor(instances.Items, keep)
}

// requestsFor returns a reconcile request for every object of items that
// keep selects.
func requestsFor[T any, P interface {
	*T
	client.Object
}](items []T, keep func(P) bool) []reconcile.Request {
	var requests []reconcile.Request
	for i := range items {
		if item := P(&items[i]); keep(item) {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(item)})
		}
	}
	return requests
}

// SetupWithManager sets up the controller with the Manager.
func (r *RedisInstanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&redisv1.RedisInstance{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		// External PVCs are not owned, but their deletion or replacement
		// changes the state of the volume of an instance.
		Watches(&corev1.PersistentVolumeClaim{}, handler.EnqueueRequestsFromMapFunc(r.instancesUsingPVC)).
		Owns(&corev1.Secret{}).
		// The certificate and the client CA of the user are not owned.
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.instancesUsingSecret)).
		// The users of the instance come from RedisUsers.
		Watches(&redisv1.RedisUser{}, handler.EnqueueRequestsFromMapFunc(r.instancesOfUser)).
		Owns(&corev1.ServiceAccount{}).
		Owns(&rbacv1.Role{}).
		Owns(&rbacv1.RoleBinding{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Owns(&networkingv1.NetworkPolicy{}).
		// A policy of the user may select the instances, see foreignPolicies.
		Watches(&networkingv1.NetworkPolicy{}, handler.EnqueueRequestsFromMapFunc(r.instancesWithNetworkPolicy)).
		// A cordoned node of a primary needs a switchover, see reconcileCordon.
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.instancesOnCordonedNode)).
		Named("redisinstance").
		Complete(Instrument(kindRedisInstance, r))
}
