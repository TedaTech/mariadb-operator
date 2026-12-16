package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/command"
	condition "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	replicationctrl "github.com/mariadb-operator/mariadb-operator/v26/pkg/controller/replication"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/metadata"
	podobj "github.com/mariadb-operator/mariadb-operator/v26/pkg/pod"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/refresolver"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/sql"
	stsobj "github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/wait"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// These errors will trigger the recovery process straight away
var recoverableIOErrorCodes = []int{
	// Error 1236: Got fatal error from master when reading data from binary log.
	// See: https://mariadb.com/docs/server/reference/error-codes/mariadb-error-codes-1200-to-1299/e1236
	1236,
}

func shouldReconcileReplicaRecovery(mdb *mariadbv1alpha1.MariaDB) bool {
	if !mdb.IsReplicationEnabled() || !mdb.HasConfiguredReplication() {
		return false
	}
	// Replica clusters part of a multi-cluster topology must be recovered using PhysicalBackups taken in in the primary cluster.
	if mdb.IsMultiClusterReplica() {
		return false
	}
	if mdb.IsSwitchingPrimary() || mdb.IsReplicationSwitchoverRequired() || mdb.IsInitializing() || mdb.IsScalingOut() ||
		mdb.IsRestoringBackup() || mdb.IsResizingStorage() {
		return false
	}
	// An update holds its primary switchover while a replica can not catch up, so a stalled replica must be rebuilt
	// for the update to finish.
	if mdb.IsUpdating() {
		return mdb.IsRecoveringReplicas() || hasRecoverableStalledReplica(mdb, time.Now())
	}
	return true
}

func hasRecoverableStalledReplica(mdb *mariadbv1alpha1.MariaDB, now time.Time) bool {
	replication := ptr.Deref(mdb.Status.Replication, mariadbv1alpha1.ReplicationStatus{})
	threshold := replicaErrorDurationThreshold(mdb)
	for _, status := range replication.Replicas {
		if replicationctrl.IsReplicaStallRecoverable(status, threshold, now) {
			return true
		}
	}
	return false
}

func (r *MariaDBReconciler) reconcileReplicaRecovery(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB) (ctrl.Result, error) {
	if !shouldReconcileReplicaRecovery(mariadb) {
		return ctrl.Result{}, nil
	}
	if !mariadb.IsReplicaRecoveryEnabled() {
		if err := r.resetReplicaRecovery(ctx, mariadb); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}
	logger := log.FromContext(ctx).
		WithName("replica-recovery")

	if !mariadb.IsRecoveringReplicas() || mariadb.ReplicaRecoveryError() != nil {
		if result, err := r.reconcileReplicaRecoveryError(ctx, mariadb, logger); !result.IsZero() || err != nil {
			return result, err
		}
	}
	failedReplicas := getReplicasToRecover(mariadb, logger)
	if blocked, err := r.blockUnsafeReplicaRecovery(ctx, mariadb, failedReplicas, logger); blocked || err != nil {
		return ctrl.Result{}, err
	}
	replicasToRecover := mergeReplicasToRecover(
		failedReplicas,
		r.getEmptyReplicasToRestore(ctx, mariadb, logger),
	)
	logger = logger.
		WithValues("replicas", replicasToRecover)

	if len(replicasToRecover) == 0 {
		return r.setReplicaRecoveredAndCleanup(ctx, mariadb, logger)
	}

	if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
		condition.SetReplicaRecovering(status)
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}
	logger.V(1).Info("Recovering replicas")
	physicalBackupKey := mariadb.PhysicalBackupReplicaRecoveryKey()

	if result, err := r.reconcileReplicaPhysicalBackup(ctx, physicalBackupKey, mariadb, logger); !result.IsZero() || err != nil {
		return result, err
	}
	physicalBackup, err := r.getPhysicalBackup(ctx, physicalBackupKey, mariadb)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting PhysicalBackup: %v", err)
	}
	snapshotKey, err := r.getVolumeSnapshotKey(ctx, mariadb, physicalBackup)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting VolumeSnapshot key: %v", err)
	}

	return r.reconcileReplicasToRecover(ctx, replicasToRecover, mariadb, physicalBackup, snapshotKey, logger)
}

func (r *MariaDBReconciler) blockUnsafeReplicaRecovery(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB,
	replicas []string, logger logr.Logger) (bool, error) {
	blockers := r.replicaRecoveryBlockers(ctx, mariadb, replicas)
	if len(blockers) == 0 {
		return false, nil
	}
	msg := strings.Join(blockers, "; ")
	logger.Info("Refusing to rebuild replicas from the primary", "reason", msg)

	previous := meta.FindStatusCondition(mariadb.Status.Conditions, mariadbv1alpha1.ConditionTypeReplicaRecovered)
	if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
		condition.SetReplicaRecoveryBlocked(status, msg)
		return nil
	}); err != nil {
		return true, fmt.Errorf("error patching MariaDB status: %v", err)
	}
	current := meta.FindStatusCondition(mariadb.Status.Conditions, mariadbv1alpha1.ConditionTypeReplicaRecovered)
	if previous == nil || previous.Message != current.Message {
		r.Recorder.Eventf(mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonMariaDBReplicaRecoveryError,
			mariadbv1alpha1.ReasonMariaDBReplicaRecoveryError,
			"Replica recovery blocked: %s. Annotate the MariaDB with '%s: <replica Pod names>' to rebuild them anyway",
			msg, metadata.ReplicaRecoveryForceAnnotation)
	}
	return true, nil
}

func (r *MariaDBReconciler) replicaRecoveryBlockers(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB,
	replicas []string) []string {
	forced := strings.Split(mariadb.Annotations[metadata.ReplicaRecoveryForceAnnotation], ",")
	var unverified []string
	for _, replica := range replicas {
		if mariadb.IsReplicaBeingRecovered(replica) || slices.Contains(forced, replica) {
			continue
		}
		unverified = append(unverified, replica)
	}
	if len(unverified) == 0 {
		return nil
	}

	primaryGtidHistory, err := readPrimaryGtidHistory(ctx, mariadb, r.RefResolver)
	if err != nil {
		return []string{fmt.Sprintf("unable to compare replicas %v with the primary: %v", unverified, err)}
	}
	replicationStatus := ptr.Deref(mariadb.Status.Replication, mariadbv1alpha1.ReplicationStatus{})
	var blockers []string
	for _, replica := range unverified {
		blocker, err := replicationctrl.ReplicaRecoveryBlocker(replicationStatus.Replicas[replica], primaryGtidHistory)
		if err != nil {
			blocker = fmt.Sprintf("unable to compare with the primary: %v", err)
		}
		if blocker != "" {
			blockers = append(blockers, fmt.Sprintf("%s: %s", replica, blocker))
		}
	}
	return blockers
}

func readPrimaryGtidHistory(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB, refResolver *refresolver.RefResolver) (string, error) {
	if mariadb.Status.CurrentPrimaryPodIndex == nil {
		return "", errors.New("'status.currentPrimaryPodIndex' must be set")
	}
	client, err := sql.NewInternalClientWithPodIndex(ctx, mariadb, refResolver, *mariadb.Status.CurrentPrimaryPodIndex,
		sql.WithTimeout(5*time.Second))
	if err != nil {
		return "", fmt.Errorf("error getting primary SQL client: %v", err)
	}
	defer client.Close()

	binlogState, err := client.GtidBinlogState(ctx)
	if err != nil {
		return "", fmt.Errorf("error getting primary gtid_binlog_state: %v", err)
	}
	slavePos, err := client.GtidSlavePos(ctx)
	if err != nil {
		return "", fmt.Errorf("error getting primary gtid_slave_pos: %v", err)
	}
	var history []string
	for _, pos := range []string{binlogState, slavePos} {
		if pos != "" {
			history = append(history, pos)
		}
	}
	return strings.Join(history, ","), nil
}

func (r *MariaDBReconciler) reconcileReplicaRecoveryError(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB,
	logger logr.Logger) (ctrl.Result, error) {
	replication := ptr.Deref(mariadb.Spec.Replication, mariadbv1alpha1.Replication{})

	if replication.Replica.ReplicaBootstrapFrom == nil {
		r.Recorder.Eventf(mariadb,
			nil,
			corev1.EventTypeWarning,
			mariadbv1alpha1.ReasonMariaDBReplicaRecoveryError,
			mariadbv1alpha1.ReasonMariaDBReplicaRecoveryError,
			"Unable to recover replicas: replica datasource not found (replication.replica.bootstrapFrom is nil)",
		)

		if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
			condition.SetReplicaRecoveryError(status, "replica datasource not found (replication.replica.bootstrapFrom is nil)")
			return nil
		}); err != nil {
			return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
		}

		logger.Info("Unable to recover replicas: replica datasource not found (replication.replica.bootstrapFrom is nil). Requeuing...")
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	return ctrl.Result{}, nil
}

func (r *MariaDBReconciler) reconcileReplicasToRecover(ctx context.Context, replicas []string, mariadb *mariadbv1alpha1.MariaDB,
	physicalBackup *mariadbv1alpha1.PhysicalBackup, snapshotKey *types.NamespacedName, logger logr.Logger) (ctrl.Result, error) {
	for _, replica := range replicas {
		replicaLogger := logger.WithValues("replica", replica)
		replicaLogger.V(1).Info("Recovering replica")

		if snapshotKey != nil {
			if result, err := r.reconcileSnapshotReplicaRecovery(
				ctx,
				replica,
				physicalBackup,
				mariadb,
				snapshotKey,
				replicaLogger.WithName("snapshot"),
			); !result.IsZero() || err != nil {
				return result, err
			}
		} else {
			if result, err := r.reconcileJobReplicaRecovery(
				ctx,
				replica,
				physicalBackup,
				mariadb,
				replicaLogger.WithName("job"),
			); !result.IsZero() || err != nil {
				return result, err
			}
		}

		if err := r.ensureReplicationConfiguredInPod(ctx, replica, mariadb, snapshotKey, replicaLogger); err != nil {
			return ctrl.Result{}, fmt.Errorf("error ensuring replica %s configured: %v", replica, err)
		}
		if err := r.ensureReplicaRecovered(ctx, replica, mariadb, replicaLogger); err != nil {
			return ctrl.Result{}, fmt.Errorf("error ensuring replica %s recovered: %v", replica, err)
		}
	}
	// Requeue to track replication status
	return ctrl.Result{Requeue: true}, nil //nolint:staticcheck // Requeue gives exponential backoff, which RequeueAfter cannot express.
}

func (r *MariaDBReconciler) reconcileJobReplicaRecovery(ctx context.Context, replica string, physicalBackup *mariadbv1alpha1.PhysicalBackup,
	mariadb *mariadbv1alpha1.MariaDB, logger logr.Logger) (ctrl.Result, error) {
	podKey := types.NamespacedName{
		Name:      replica,
		Namespace: mariadb.Namespace,
	}

	if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
		mariadb.SetReplicaToRecover(&replica)
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}

	isPodInitializing, err := r.isPodInitializing(ctx, podKey)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error checking Pod initializing: %v", err)
	}
	if !isPodInitializing {
		logger.Info("Restarting Pod")
		if err := r.ensurePodInitializing(ctx, podKey, logger); err != nil {
			return ctrl.Result{}, fmt.Errorf("error ensuring Pod initializing: %v", err)
		}
	}

	if result, err := r.reconcileAndWaitForRecoveryJob(
		ctx,
		physicalBackup,
		mariadb,
		podKey,
		logger,
	); !result.IsZero() || err != nil {
		return result, err
	}

	if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
		mariadb.SetReplicaToRecover(nil)
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}
	return ctrl.Result{}, nil
}

func (r *MariaDBReconciler) reconcileSnapshotReplicaRecovery(ctx context.Context, replica string,
	physicalBackup *mariadbv1alpha1.PhysicalBackup, mariadb *mariadbv1alpha1.MariaDB, snapshotKey *types.NamespacedName,
	logger logr.Logger) (ctrl.Result, error) {
	if snapshotKey == nil {
		return ctrl.Result{}, errors.New("VolumeSnapshot key must be set")
	}
	podIndex, err := stsobj.PodIndex(replica)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting replica pod index: %v", err)
	}
	podKey := types.NamespacedName{
		Name:      replica,
		Namespace: mariadb.Namespace,
	}
	pvcKey := mariadb.PVCKey(builder.StorageVolume, *podIndex)

	if result, err := r.waitForReadyVolumeSnapshot(ctx, *snapshotKey, logger); !result.IsZero() || err != nil {
		return result, err
	}

	if err := r.deleteStatefulSetLeavingOrphanPods(ctx, mariadb); err != nil {
		return ctrl.Result{}, fmt.Errorf("error deleting StatefulSet: %v", err)
	}
	defer func() {
		// requeuing not handled, as it only applies to updates
		if _, err := r.reconcileStatefulSet(ctx, mariadb); err != nil {
			logger.Error(err, "error reconciling StatefulSet: %v", err)
		}
	}()

	deletePodCtx, cancel := context.WithTimeout(ctx, 1*time.Minute)
	defer cancel()

	if err := wait.PollUntilSuccessOrContextCancelWithInterval(deletePodCtx, 5*time.Second, logger, func(ctx context.Context) error {
		var pod corev1.Pod
		if err := r.Get(ctx, podKey, &pod); err != nil {
			if apierrors.IsNotFound(err) {
				logger.Info("Pod deleted")
				return nil
			}
			return err
		}
		if err := r.Delete(ctx, &pod); err != nil {
			if apierrors.IsNotFound(err) {
				logger.Info("Pod deleted")
				return nil
			}
			return err
		}
		return errors.New("Pod still exists") //nolint:staticcheck
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error deleting Pod: %v", err)
	}

	deletePVCCtx, cancel := context.WithTimeout(ctx, 1*time.Minute)
	defer cancel()

	if err := wait.PollUntilSuccessOrContextCancelWithInterval(deletePVCCtx, 5*time.Second, logger, func(ctx context.Context) error {
		var pvc corev1.PersistentVolumeClaim
		if err := r.Get(ctx, pvcKey, &pvc); err != nil {
			if apierrors.IsNotFound(err) {
				logger.Info("PVC deleted")
				return nil
			}
			return err
		}
		if err := r.Delete(ctx, &pvc); err != nil {
			if apierrors.IsNotFound(err) {
				logger.Info("PVC deleted")
				return nil
			}
			return err
		}
		return errors.New("PVC still exists") //nolint:staticcheck
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error deleting PVC: %v", err)
	}

	logger.Info("Provisioning new PVC from VolumeSnapshot", "snapshot", snapshotKey.Name)
	if err := r.reconcilePVC(ctx, mariadb, pvcKey, builder.WithVolumeSnapshotDataSource(snapshotKey.Name)); err != nil {
		return ctrl.Result{}, fmt.Errorf("error reconciling PVC: %v", err)
	}

	logger.Info("Provisioning new Pod")
	return ctrl.Result{}, nil
}

func (r *MariaDBReconciler) isPodInitializing(ctx context.Context, key types.NamespacedName) (bool, error) {
	var pod corev1.Pod
	if err := r.Get(ctx, key, &pod); err != nil {
		return false, fmt.Errorf("error getting Pod %s: %v", key.Name, err)
	}
	return podobj.PodInitializing(&pod), nil
}

func (r *MariaDBReconciler) ensurePodInitializing(ctx context.Context, key types.NamespacedName, logger logr.Logger) error {
	var pod corev1.Pod
	if err := r.Get(ctx, key, &pod); err != nil {
		return fmt.Errorf("error getting Pod %s: %v", key.Name, err)
	}
	if podobj.PodInitializing(&pod) {
		return nil
	}

	oldUID := pod.UID
	if err := r.Delete(ctx, &pod); err != nil {
		return fmt.Errorf("error deleting Pod: %v", err)
	}

	pollCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()

	return wait.PollUntilSuccessOrContextCancelWithInterval(pollCtx, 5*time.Second, logger, func(ctx context.Context) error {
		var pod corev1.Pod
		if err := r.Get(ctx, key, &pod); err != nil {
			return fmt.Errorf("error getting Pod %s: %v", key.Name, err)
		}
		if pod.UID == oldUID {
			return errors.New("old Pod still present")
		}
		if podobj.PodInitializing(&pod) {
			return nil
		}
		return errors.New("Pod not initializing") //nolint:staticcheck
	})
}

func (r *MariaDBReconciler) reconcileAndWaitForRecoveryJob(ctx context.Context, physicalBackup *mariadbv1alpha1.PhysicalBackup,
	mariadb *mariadbv1alpha1.MariaDB, podKey types.NamespacedName, logger logr.Logger) (ctrl.Result, error) {
	podIndex, err := stsobj.PodIndex(podKey.Name)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting Pod index: %v", err)
	}

	var pod corev1.Pod
	if err := r.Get(ctx, podKey, &pod); err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting Pod: %v", err)
	}
	if pod.Spec.NodeName == "" {
		return ctrl.Result{}, errors.New("Pod must be scheduled: spec.nodeName is empty") //nolint:staticcheck
	}

	replication := ptr.Deref(mariadb.Spec.Replication, mariadbv1alpha1.Replication{})
	bootstrapFrom := ptr.Deref(replication.Replica.ReplicaBootstrapFrom, mariadbv1alpha1.ReplicaBootstrapFrom{})

	return r.reconcileAndWaitForInitJob(
		ctx,
		mariadb,
		mariadb.PhysicalBackupInitJobKey(*podIndex),
		*podIndex,
		logger,
		builder.WithPhysicalBackup(
			physicalBackup,
			time.Now(),
			bootstrapFrom.RestoreJob,
			command.WithCleanupDataDir(true),
		),
		builder.WithReplicaRecovery(&pod),
	)
}

func (r *MariaDBReconciler) ensureReplicaRecovered(ctx context.Context, replica string, mariadb *mariadbv1alpha1.MariaDB,
	logger logr.Logger) error {
	podIndex, err := stsobj.PodIndex(replica)
	if err != nil {
		return fmt.Errorf("error getting replica pod index: %v", err)
	}

	pollCtx, cancel := context.WithTimeout(ctx, 1*time.Minute)
	defer cancel()

	return wait.PollUntilSuccessOrContextCancel(pollCtx, logger, func(ctx context.Context) error {
		client, err := sql.NewInternalClientWithPodIndex(ctx, mariadb, r.RefResolver, *podIndex)
		if err != nil {
			return fmt.Errorf("error getting SQL client: %v", err)
		}
		defer client.Close()

		replStatus, err := client.ReplicaStatus(ctx, logger)
		if err != nil {
			return fmt.Errorf("error getting replica status: %v", err)
		}

		if replStatus.LastIOErrno != nil && *replStatus.LastIOErrno == 0 &&
			replStatus.LastSQLErrno != nil && *replStatus.LastSQLErrno == 0 {
			logger.Info("Replica recovered")
			return nil
		}
		return errors.New("replica not recovered")
	})
}

func (r *MariaDBReconciler) setReplicaRecoveredAndCleanup(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB,
	logger logr.Logger) (ctrl.Result, error) {
	if !mariadb.IsRecoveringReplicas() {
		return ctrl.Result{}, nil
	}
	jobs, err := r.listNamespaceJobs(ctx, mariadb)
	if err != nil {
		return ctrl.Result{}, err
	}
	if replicationctrl.IsPhysicalBackupJobRunning(mariadb.PhysicalBackupReplicaRecoveryKey().Name, jobs) {
		logger.Info("No replica to recover left. Waiting for the recovery PhysicalBackup Job to finish before cleaning it up")
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	if stopped := replicationctrl.UnintendedSQLThreadStops(mariadb, replicationctrl.ReplicasWithRunningJobs(mariadb, jobs)); len(stopped) > 0 {
		logger.Info("Waiting for replica SQL threads stopped without error to run again", "stopped", stopped)
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
		condition.SetReplicaRecovered(status)
		mariadb.SetReplicaToRecover(nil)
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}

	if err := r.cleanupPhysicalBackup(ctx, mariadb.PhysicalBackupReplicaRecoveryKey()); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.cleanupInitJobs(ctx, mariadb); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.patch(ctx, mariadb, func(mdb *mariadbv1alpha1.MariaDB) error {
		delete(mdb.Annotations, metadata.ReplicaRecoveryForceAnnotation)
		return nil
	})
}

func (r *MariaDBReconciler) resetReplicaRecovery(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB) error {
	if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
		mariadb.Status.RemoveCondition(mariadbv1alpha1.ConditionTypeReplicaRecovered)
		mariadb.SetReplicaToRecover(nil)
		return nil
	}); err != nil {
		return fmt.Errorf("error patching MariaDB status: %v", err)
	}
	return nil
}

func getReplicasToRecover(mdb *mariadbv1alpha1.MariaDB, logger logr.Logger) []string {
	replication := ptr.Deref(mdb.Status.Replication, mariadbv1alpha1.ReplicationStatus{})
	var replicas []string
	for replica, err := range replication.Replicas {
		if isRecoverableError(
			mdb,
			err,
			recoverableIOErrorCodes,
			logger.WithValues("replica", replica),
		) {
			replicas = append(replicas, replica)
		}
	}
	sort.Slice(replicas, func(i, j int) bool {
		return replicas[i] < replicas[j]
	})
	return replicas
}

func (r *MariaDBReconciler) getEmptyReplicasToRestore(ctx context.Context, mdb *mariadbv1alpha1.MariaDB,
	logger logr.Logger) []string {
	if !replicationctrl.RestoresEmptyReplicasFromBackup(mdb) || mdb.Status.CurrentPrimaryPodIndex == nil {
		return nil
	}
	var replicas []string
	for i := 0; i < int(mdb.Spec.Replicas); i++ {
		if i == *mdb.Status.CurrentPrimaryPodIndex {
			continue
		}
		pod := stsobj.PodName(mdb.ObjectMeta, i)
		if mdb.IsReplicaBeingRecovered(pod) {
			replicas = append(replicas, pod)
			continue
		}
		needsRestore, err := r.replicaNeedsBackupRestore(ctx, mdb, i)
		if err != nil {
			logger.V(1).Info("error checking whether replica needs a backup restore", "err", err, "replica", pod)
			continue
		}
		if needsRestore {
			logger.Info("Replica has an empty datadir, restoring it from a PhysicalBackup", "replica", pod)
			replicas = append(replicas, pod)
		}
	}
	return replicas
}

func (r *MariaDBReconciler) replicaNeedsBackupRestore(ctx context.Context, mdb *mariadbv1alpha1.MariaDB, podIndex int) (bool, error) {
	var pod corev1.Pod
	podKey := types.NamespacedName{Name: stsobj.PodName(mdb.ObjectMeta, podIndex), Namespace: mdb.Namespace}
	if err := r.Get(ctx, podKey, &pod); err == nil && replicationctrl.InitReportsEmptyDatadir(&pod) {
		return true, nil
	}
	client, err := sql.NewInternalClientWithPodIndex(ctx, mdb, r.RefResolver, podIndex)
	if err != nil {
		return false, fmt.Errorf("error getting SQL client: %v", err)
	}
	defer client.Close()
	return replicationctrl.ReplicaNeedsBackupRestore(ctx, mdb, client)
}

func mergeReplicasToRecover(replicaSets ...[]string) []string {
	var replicas []string
	for _, set := range replicaSets {
		for _, replica := range set {
			if !slices.Contains(replicas, replica) {
				replicas = append(replicas, replica)
			}
		}
	}
	slices.Sort(replicas)
	return replicas
}

func isRecoverableError(mdb *mariadbv1alpha1.MariaDB, status mariadbv1alpha1.ReplicaStatus,
	recoverableIOErrorCodes []int, logger logr.Logger) bool {
	for _, code := range recoverableIOErrorCodes {
		if status.LastIOErrno != nil && *status.LastIOErrno == code {
			logger.V(1).Info("Recoverable IO error code detected", "io-errno", *status.LastIOErrno)
			return true
		}
	}
	if replicationctrl.IsReplicaStallRecoverable(status, replicaErrorDurationThreshold(mdb), time.Now()) {
		logger.Info("Stalled replica surpassed threshold", "stalled-since", status.StalledSince.Time,
			"message", ptr.Deref(status.StalledMessage, ""))
		return true
	}
	lastIOErrno := ptr.Deref(status.LastIOErrno, 0)
	lastSQLErrno := ptr.Deref(status.LastSQLErrno, 0)

	if (lastIOErrno != 0 || lastSQLErrno != 0) && !status.LastErrorTransitionTime.IsZero() {
		errThreshold := replicaErrorDurationThreshold(mdb)
		age := time.Since(status.LastErrorTransitionTime.Time)

		logger.V(1).Info(
			"Current error",
			"io-errno", lastIOErrno,
			"sql-errno", lastSQLErrno,
			"age", age,
			"threshold", errThreshold,
		)
		if age > errThreshold {
			logger.V(1).Info(
				"Error surpassed threshold",
				"io-errno", lastIOErrno,
				"sql-errno", lastSQLErrno,
				"age", age,
				"threshold", errThreshold,
			)
			return true
		}
	}
	return false
}

func replicaErrorDurationThreshold(mdb *mariadbv1alpha1.MariaDB) time.Duration {
	replication := ptr.Deref(mdb.Spec.Replication, mariadbv1alpha1.Replication{})
	recovery := ptr.Deref(replication.Replica.ReplicaRecovery, mariadbv1alpha1.ReplicaRecovery{})
	return ptr.Deref(recovery.ErrorDurationThreshold, metav1.Duration{Duration: 5 * time.Minute}).Duration
}

func untilReplicaErrorThreshold(mdb *mariadbv1alpha1.MariaDB, now time.Time) (time.Duration, bool) {
	if !shouldReconcileReplicaRecovery(mdb) || !mdb.IsReplicaRecoveryEnabled() || mdb.Status.Replication == nil {
		return 0, false
	}
	threshold := replicaErrorDurationThreshold(mdb)
	var next time.Duration
	found := false
	for _, status := range mdb.Status.Replication.Replicas {
		var since []time.Time
		if (ptr.Deref(status.LastIOErrno, 0) != 0 || ptr.Deref(status.LastSQLErrno, 0) != 0) &&
			!status.LastErrorTransitionTime.IsZero() {
			since = append(since, status.LastErrorTransitionTime.Time)
		}
		if status.StalledSince != nil {
			since = append(since, status.StalledSince.Time)
		}
		for _, start := range since {
			remaining := start.Add(threshold).Sub(now)
			if remaining <= 0 {
				continue
			}
			if !found || remaining < next {
				next = remaining
				found = true
			}
		}
	}
	return next, found
}
