package replication

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	agentclient "github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/client"
	agenterrors "github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/errors"
	condition "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	mdbhttp "github.com/mariadb-operator/mariadb-operator/v26/pkg/http"
	mariadbpod "github.com/mariadb-operator/mariadb-operator/v26/pkg/pod"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/sql"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/wait"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
)

var (
	outgoingPrimaryBinlogRotateTimeout  = 10 * time.Second
	outgoingPrimaryBinlogArchiveTimeout = 30 * time.Second
	outgoingPrimaryKillTimeout          = 10 * time.Second
)

const (
	switchoverPhaseCheckReplicaSync = "Check replicas can sync"
	switchoverPhaseLockPrimary      = "Lock primary with read lock"
	switchoverBlockedRequeue        = 30 * time.Second
)

type switchoverPhase struct {
	name      string
	reconcile func(context.Context, *ReconcileRequest, logr.Logger) error
}

func isSwitchoverStale(mdb *mariadbv1alpha1.MariaDB) bool {
	return mdb.IsSwitchingPrimary() && !mdb.IsReplicationSwitchoverRequired()
}

func shouldReconcileSwitchover(mdb *mariadbv1alpha1.MariaDB) bool {
	if mdb.IsMaxScaleEnabled() || mdb.IsRestoringBackup() || mdb.IsResizingStorage() {
		return false
	}
	if !mdb.HasConfiguredReplica() {
		return false
	}
	return mdb.IsReplicationSwitchoverRequired()
}

func (r *ReplicationReconciler) reconcileSwitchover(ctx context.Context, req *ReconcileRequest,
	switchoverLogger logr.Logger) (ctrl.Result, error) {
	logger := switchoverLogger.WithValues("mariadb", req.mariadb.Name)

	currentPrimaryReady, err := r.currentPrimaryReady(ctx, req.mariadb, req.replClientSet)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting current primary readiness: %v", err)
	}
	req.currentPrimaryReady = currentPrimaryReady

	if err := r.reconcileStaleSwitchover(ctx, req, logger); err != nil {
		return ctrl.Result{}, fmt.Errorf("error reconciling stale switchover: %v", err)
	}
	if !shouldReconcileSwitchover(req.mariadb) {
		return ctrl.Result{}, nil
	}

	replication := ptr.Deref(req.mariadb.Spec.Replication, mariadbv1alpha1.Replication{})
	primary := req.mariadb.Status.CurrentPrimaryPodIndex
	newPrimary := *replication.Primary.PodIndex
	newPrimaryPodName := statefulset.PodName(req.mariadb.ObjectMeta, *replication.Primary.PodIndex)
	logger = logger.WithValues("primary", primary, "new-primary", newPrimary)

	// Pin the primary this switchover started from, so every phase acts on the same old
	// primary regardless of when status is patched.
	req.switchoverFromPodIndex = primary

	if err := r.patchStatus(ctx, req.mariadb, func(status *mariadbv1alpha1.MariaDBStatus) {
		condition.SetPrimarySwitching(&req.mariadb.Status, newPrimaryPodName)
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}

	if err := runSwitchoverPhases(ctx, req, r.switchoverPhases(), logger); err != nil {
		var blocked *switchoverBlockedError
		if errors.As(err, &blocked) {
			return r.refuseSwitchover(ctx, req, newPrimaryPodName, blocked, logger)
		}
		return ctrl.Result{}, err
	}

	if err := r.patchStatus(ctx, req.mariadb, func(status *mariadbv1alpha1.MariaDBStatus) {
		status.UpdateCurrentPrimary(req.mariadb, newPrimary)
		condition.SetPrimarySwitched(&req.mariadb.Status)
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}

	logger.Info("Primary switched")
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonPrimarySwitched,
		mariadbv1alpha1.ReasonPrimarySwitched, "Primary switched from index '%d' to index '%d'", *primary, newPrimary)
	return ctrl.Result{}, nil
}

func (r *ReplicationReconciler) switchoverPhases() []switchoverPhase {
	return []switchoverPhase{
		{
			name:      switchoverPhaseCheckReplicaSync,
			reconcile: r.checkReplicaSync,
		},
		{
			name:      switchoverPhaseLockPrimary,
			reconcile: r.lockPrimaryWithReadLock,
		},
		{
			name:      "Set read_only in primary",
			reconcile: r.setPrimaryReadOnly,
		},
		{
			name:      "Wait sync",
			reconcile: r.waitSyncOrReleasePrimary,
		},
		{
			name:      "Configure new primary",
			reconcile: r.configureNewPrimary,
		},
		{
			name:      "Connect replicas to new primary",
			reconcile: r.connectReplicasToNewPrimary,
		},
		{
			name:      "Change primary to replica",
			reconcile: r.changePrimaryToReplica,
		},
		{
			name:      "Reconcile semi-sync",
			reconcile: r.reconcileSemiSyncSwitchover,
		},
		{
			name:      "Disable read_only in new primary",
			reconcile: r.disableNewPrimaryReadOnly,
		},
		{
			name:      "Archive binary logs in previous primary",
			reconcile: r.archiveOutgoingPrimaryBinlogs,
		},
	}
}

func runSwitchoverPhases(ctx context.Context, req *ReconcileRequest, phases []switchoverPhase, logger logr.Logger) error {
	for _, p := range phases {
		if err := p.reconcile(ctx, req, logger.WithValues("phase", p.name)); err != nil {
			if apierrors.IsNotFound(err) {
				return err
			}
			var blocked *switchoverBlockedError
			if errors.As(err, &blocked) {
				return err
			}
			return fmt.Errorf("error in %s switchover reconcile phase: %w", p.name, err)
		}
	}
	return nil
}

func (r *ReplicationReconciler) checkReplicaSync(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	if !req.currentPrimaryReady {
		logger.Info("Skipped checking replica sync due to primary's non ready status")
		return nil
	}
	primaryPodIndex, err := req.fromPrimaryPodIndex()
	if err != nil {
		return err
	}
	blocker, err := SwitchoverSyncBlocker(ctx, req.mariadb, req.replClientSet.ClientSet, primaryPodIndex)
	if err != nil {
		return fmt.Errorf("error checking replica sync: %v", err)
	}
	if blocker != "" {
		return &switchoverBlockedError{reason: blocker}
	}
	return nil
}

func (r *ReplicationReconciler) refuseSwitchover(ctx context.Context, req *ReconcileRequest, newPrimaryPodName string,
	blocked *switchoverBlockedError, logger logr.Logger) (ctrl.Result, error) {
	logger.Info("Switchover refused before locking the primary. Requeuing...", "reason", blocked.reason)
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonReplicationSwitchoverBlocked,
		mariadbv1alpha1.ReasonReplicationSwitchoverBlocked,
		"Switchover to '%s' refused, the primary stays writable: %s", newPrimaryPodName, blocked.reason)
	if err := r.patchStatus(ctx, req.mariadb, func(status *mariadbv1alpha1.MariaDBStatus) {
		condition.SetPrimarySwitchoverBlocked(&req.mariadb.Status, newPrimaryPodName, blocked.reason)
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}
	return ctrl.Result{RequeueAfter: switchoverBlockedRequeue}, nil
}

func (r *ReplicationReconciler) reconcileStaleSwitchover(ctx context.Context, req *ReconcileRequest,
	logger logr.Logger) error {
	if !isSwitchoverStale(req.mariadb) {
		return nil
	}
	if !req.currentPrimaryReady {
		logger.Info("Skipped stale switchover reconciliation due to primary's non ready status")
		return nil
	}
	currentPrimaryClient, err := req.replClientSet.currentPrimaryClient(ctx)
	if err != nil {
		return fmt.Errorf("error getting current primary client: %v", err)
	}
	if err := releasePrimary(ctx, currentPrimaryClient, logger); err != nil {
		return err
	}

	if err := r.patchStatus(ctx, req.mariadb, func(status *mariadbv1alpha1.MariaDBStatus) {
		condition.SetPrimarySwitched(&req.mariadb.Status)
	}); err != nil {
		return fmt.Errorf("error patching MariaDB status: %v", err)
	}

	logger.Info("Stale switchover has been reset")
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationResetStaleSwitchover,
		mariadbv1alpha1.ReasonReplicationResetStaleSwitchover, "Stale switchover has been reset")
	return nil
}

func (r *ReplicationReconciler) lockPrimaryWithReadLock(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	if !req.currentPrimaryReady {
		logger.Info("Skipped locking primary with read lock due to primary's non ready status")
		return nil
	}
	client, err := req.replClientSet.currentPrimaryClient(ctx)
	if err != nil {
		return fmt.Errorf("error getting current primary client: %v", err)
	}

	logger.Info("Locking primary with read lock")
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationPrimaryLock,
		mariadbv1alpha1.ReasonReplicationPrimaryLock, "Locking primary with read lock")
	return client.LockTablesWithReadLock(ctx)
}

func (r *ReplicationReconciler) setPrimaryReadOnly(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	if !req.currentPrimaryReady {
		logger.Info("Skipped enabling readonly mode in primary due to primary's non ready status")
		return nil
	}
	client, err := req.replClientSet.currentPrimaryClient(ctx)
	if err != nil {
		return fmt.Errorf("error getting current primary client: %v", err)
	}

	logger.Info("Enabling readonly mode in primary")
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationPrimaryReadonly,
		mariadbv1alpha1.ReasonReplicationPrimaryReadonly, "Enabling readonly mode in primary")
	return client.EnableReadOnly(ctx)
}

func (r *ReplicationReconciler) waitSyncOrReleasePrimary(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	if !req.currentPrimaryReady {
		return r.waitForNewPrimarySync(ctx, req, logger)
	}
	syncErr := r.waitForReplicaSync(ctx, req, logger)
	if syncErr == nil {
		return nil
	}
	primaryClient, err := req.replClientSet.currentPrimaryClient(ctx)
	if err != nil {
		return errors.Join(syncErr, err)
	}
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonReplicationPrimaryUnlocked,
		mariadbv1alpha1.ReasonReplicationPrimaryUnlocked, "Replica sync failed, unlocking the primary and disabling read_only: %v",
		syncErr)
	return releasePrimaryAfterFailedSync(ctx, primaryClient, syncErr, logger)
}

func (r *ReplicationReconciler) waitForReplicaSync(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	primaryPodIndex, err := req.fromPrimaryPodIndex()
	if err != nil {
		return err
	}
	if !req.currentPrimaryReady {
		logger.Info("Skipped waiting for replicas to be synced with primary due to primary's non ready status")
		return nil
	}

	primaryClient, err := req.replClientSet.clientForIndex(ctx, primaryPodIndex)
	if err != nil {
		return fmt.Errorf("error getting current primary client: %v", err)
	}
	primaryGtid, err := primaryClient.GtidBinlogPos(ctx)
	if err != nil {
		return fmt.Errorf("error getting primary GTID binlog pos: %v", err)
	}
	if primaryGtid == "" {
		return errors.New("primary GTID (gtid_binlog_pos) is empty")
	}

	logger.Info("Waiting for replicas to be synced with primary", "gtid", primaryGtid)
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationReplicaSync,
		mariadbv1alpha1.ReasonReplicationReplicaSync, "Waiting for replicas to be synced with primary")
	syncTimeout := replicaSyncTimeout(req.mariadb)

	g := new(errgroup.Group)
	g.SetLimit(int(req.mariadb.Spec.Replicas))

	for i := 0; i < int(req.mariadb.Spec.Replicas); i++ {
		if i == primaryPodIndex {
			continue
		}
		g.Go(func() error {
			replClient, err := req.replClientSet.clientForIndex(ctx, i)
			if err != nil {
				return fmt.Errorf("error getting replica '%d' client: %v", i, err)
			}

			// This phase is not naturally re-entrant, and the switchover restarts from the
			// first phase whenever a later one fails. By then a later phase has repointed
			// this replica at the new primary and reset its gtid_slave_pos, so it will
			// never receive the old primary's GTID again — MASTER_GTID_WAIT burns the
			// whole syncTimeout, the routine restarts, and the loop is unbounded. A
			// replica that is no longer following this primary cannot be waited on, and
			// does not need to be: the barrier was passed on the attempt that moved it.
			if !r.replicaFollowsPrimary(ctx, req, i, primaryPodIndex, logger) {
				logger.Info("Replica no longer follows this primary, already repointed. Skipping sync wait", "replica", i)
				return nil
			}

			logger.V(1).Info("Syncing replica with primary GTID", "replica", i, "gtid", primaryGtid)
			if err := replClient.WaitForReplicaGtid(ctx, primaryGtid, syncTimeout); err != nil {
				logger.Error(err, "Error waiting for GTID in replica", "gtid", primaryGtid, "replica", i)
				r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonReplicationReplicaSyncErr,
					mariadbv1alpha1.ReasonReplicationReplicaSyncErr, "Error waiting for GTID '%s' in replica '%d': %v", primaryGtid, i, err)
				return err
			}

			logger.V(1).Info("Replica synced", "replica", i, "gtid", primaryGtid)
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return fmt.Errorf("error waiting for replica sync: %w", err)
	}

	req.replicasSynced = true
	return nil
}

func (r *ReplicationReconciler) waitForNewPrimarySync(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	newPrimaryClient, err := req.replClientSet.newPrimaryClient(ctx)
	if err != nil {
		return fmt.Errorf("error getting new primary client: %v", err)
	}

	// This phase is not naturally re-entrant, and the switchover routine is
	// restarted from the beginning whenever a later phase fails or syncTimeout
	// expires. configureNewPrimary, which runs next, stops and resets all slaves
	// on this Pod — so on the second pass through there is no replica status
	// left to read, HasRelayLogEvents fails on a nil GTID IO position, the poll
	// never succeeds, and the routine restarts again. That loop is unbounded:
	// the Pod parks in `status.replication.roles: Unknown` and the switchover
	// never completes. A node that is no longer a replica has, by definition,
	// no relay log left to apply, so there is nothing to wait for.
	isReplica, err := newPrimaryClient.IsReplicationReplica(ctx)
	if err != nil {
		return fmt.Errorf("error checking whether new primary is still a replica: %v", err)
	}
	if !isReplica {
		logger.Info("New primary is no longer a replica, already promoted. Skipping sync wait")
		return nil
	}

	logger.Info("Waiting for new primary to be synced")
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationPrimaryNewSync,
		mariadbv1alpha1.ReasonReplicationPrimaryNewSync, "Waiting for new primary to be synced")

	syncCtx, cancel := context.WithTimeout(ctx, replicaSyncTimeout(req.mariadb))
	defer cancel()

	if err := wait.PollUntilSuccessOrContextCancel(syncCtx, logger, func(ctx context.Context) error {
		status, err := newPrimaryClient.ReplicaStatus(ctx, logger)
		if err != nil {
			return fmt.Errorf("error getting new primary status: %v", err)
		}
		// SHOW REPLICA STATUS returned no rows, so every field is nil. Either
		// replication was torn down since the check above, or the IO thread
		// never received anything; both mean an empty relay log. Without this
		// the poll would burn the whole syncTimeout on HasRelayLogEvents
		// rejecting the nil GTID IO position, and restart the routine.
		if status.GtidIOPos == nil && status.GtidCurrentPos == nil {
			logger.Info("New primary reports no replica status, nothing to sync")
			return nil
		}
		gtidDomainId, err := newPrimaryClient.GtidDomainId(ctx)
		if err != nil {
			return fmt.Errorf("error getting GTID domain ID in new primary: %v", err)
		}
		hasRelayLogEvents, err := HasRelayLogEvents(status, *gtidDomainId, logger)
		if err != nil {
			return fmt.Errorf("error checking relay logs: %v", err)
		}
		if hasRelayLogEvents {
			return errors.New("relay log events detected")
		}
		return nil
	}); err != nil {
		logger.Error(err, "Error waiting for new primary to be synced")
		r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonReplicationPrimaryNewSyncErr,
			mariadbv1alpha1.ReasonReplicationPrimaryNewSyncErr, "Error waiting for new primary to be synced: %v", err)
		return err
	}

	logger.V(1).Info("New primary synced")
	return nil
}

func (r *ReplicationReconciler) configureNewPrimary(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	newPrimary := *ptr.Deref(req.mariadb.Spec.Replication, mariadbv1alpha1.Replication{}).Primary.PodIndex
	newPrimaryClient, err := req.replClientSet.newPrimaryClient(ctx)
	if err != nil {
		return fmt.Errorf("error getting new primary client: %v", err)
	}

	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationPrimaryNew,
		mariadbv1alpha1.ReasonReplicationPrimaryNew, "Configuring new primary at index '%d'", newPrimary)

	topology := r.topologyManager.TopologyForMariaDB(req.mariadb, logger)

	if err := topology.ConfigurePrimary(ctx, newPrimaryClient); err != nil {
		return fmt.Errorf("error configuring new primary vars: %v", err)
	}
	return nil
}

func (r *ReplicationReconciler) connectReplicasToNewPrimary(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	oldPrimary, err := req.fromPrimaryPodIndex()
	if err != nil {
		return err
	}

	newPrimary := *ptr.Deref(req.mariadb.Spec.Replication, mariadbv1alpha1.Replication{}).Primary.PodIndex
	newPrimaryClient, err := req.replClientSet.newPrimaryClient(ctx)
	if err != nil {
		return fmt.Errorf("error getting new primary client: %v", err)
	}

	logger.Info("Connecting replicas to new primary")
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationReplicaConn,
		mariadbv1alpha1.ReasonReplicationReplicaConn, "Connecting replicas to new primary at '%d'", newPrimary)

	replicaOpts, err := r.configureReplicaOpts(ctx, req, newPrimaryClient, logger)
	if err != nil {
		return fmt.Errorf("error getting replica options: %v", err)
	}

	g := new(errgroup.Group)
	g.SetLimit(int(req.mariadb.Spec.Replicas))

	for i := 0; i < int(req.mariadb.Spec.Replicas); i++ {
		if i == oldPrimary || i == newPrimary {
			continue
		}
		g.Go(func() error {
			key := types.NamespacedName{
				Name:      statefulset.PodName(req.mariadb.ObjectMeta, i),
				Namespace: req.mariadb.Namespace,
			}
			var pod corev1.Pod
			if err := r.Get(ctx, key, &pod); err != nil {
				logger.V(1).Info("Error getting Pod when connecting replicas to new primary", "pod", key.Name)
				if apierrors.IsNotFound(err) {
					return nil
				}
				return fmt.Errorf("error getting pod: %w", err)
			}
			if !mariadbpod.PodReady(&pod) {
				// On the failover path this gate skips EVERY replica: they all
				// lost their IO thread when the primary died, so their
				// replication-aware readiness probe fails, so none of them is
				// repointed and all of them keep replicating from a primary
				// that no longer exists. That is precisely the state that has
				// to be repaired by hand — CHANGE MASTER on each survivor —
				// after an otherwise successful failover. It also starves the
				// new primary of connected replicas, which is what leaves it
				// classified as Unknown.
				//
				// Reachability is established for real by the SQL client below,
				// so all that is needed here is a Pod that is actually running.
				if req.currentPrimaryReady || pod.Status.Phase != corev1.PodRunning {
					logger.V(1).Info("Skipping non ready Pod when connecting replicas to new primary", "pod", key.Name)
					return nil
				}
			}

			replClient, err := req.replClientSet.clientForIndex(ctx, i)
			if err != nil {
				// One unreachable replica must not fail the phase: that
				// restarts the whole switchover from the top, and on a
				// permanently dead node it would never stop. The steady-state
				// reconcile picks this replica up once it is back.
				logger.Info("Skipping unreachable replica when connecting to new primary", "replica", i, "err", err)
				return nil
			}
			topology := r.topologyManager.TopologyForMariaDB(req.mariadb, logger.WithValues("replica", i))

			if err := topology.ConfigureReplica(ctx, replClient, newPrimary, replicaOpts...); err != nil {
				return fmt.Errorf("error configuring replica '%d': %v", i, err)
			}

			return nil
		})
	}

	return g.Wait()
}

func (r *ReplicationReconciler) changePrimaryToReplica(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	if !req.currentPrimaryReady {
		logger.Info("Skipped changing primary to be a replica due to primary's non ready status")
		return nil
	}

	// Deliberately not currentPrimaryClient: the promotion has already been committed, so
	// the status now names the NEW primary and this phase would demote the node it just
	// promoted.
	currentPrimary, err := req.fromPrimaryPodIndex()
	if err != nil {
		return err
	}
	currentPrimaryClient, err := req.replClientSet.clientForIndex(ctx, currentPrimary)
	if err != nil {
		return fmt.Errorf("error getting current primary client: %v", err)
	}
	newPrimary := *ptr.Deref(req.mariadb.Spec.Replication, mariadbv1alpha1.Replication{}).Primary.PodIndex
	newPrimaryClient, err := req.replClientSet.newPrimaryClient(ctx)
	if err != nil {
		return fmt.Errorf("error getting new primary client: %v", err)
	}

	logger.Info("Change primary to be a replica")
	r.recorder.Eventf(
		req.mariadb,
		nil,
		corev1.EventTypeNormal,
		mariadbv1alpha1.ReasonReplicationPrimaryToReplica,
		mariadbv1alpha1.ReasonReplicationPrimaryToReplica,
		"Unlocking primary '%d' and configuring it to be a replica. New primary at '%d'",
		currentPrimary,
		newPrimary,
	)

	replicaOpts, err := r.configureReplicaOpts(ctx, req, newPrimaryClient, logger)
	if err != nil {
		return fmt.Errorf("error getting replica options: %v", err)
	}

	if err := fenceOutgoingPrimary(ctx, currentPrimaryClient, logger); err != nil {
		return err
	}

	logger.Info("Unlocking primary")
	r.recorder.Eventf(req.mariadb, nil, corev1.EventTypeNormal, mariadbv1alpha1.ReasonReplicationPrimaryLock,
		mariadbv1alpha1.ReasonReplicationPrimaryLock, "Unlocking primary")
	if err := currentPrimaryClient.UnlockTables(ctx); err != nil {
		return fmt.Errorf("error unlocking primary: %v", err)
	}

	r.rotateOutgoingPrimaryBinlog(ctx, req, currentPrimaryClient, logger)

	topology := r.topologyManager.TopologyForMariaDB(req.mariadb, logger)

	return topology.ConfigureReplica(
		ctx,
		currentPrimaryClient,
		newPrimary,
		replicaOpts...,
	)
}

// configureReplicaOpts returns the options used to configure the replicas as part of a switchover.
//
// Synced replicas are configured with the new primary's gtid_binlog_pos, i.e. the tip of the binary log they are about
// to stream from. It must be the new primary's, and not the position the replicas were synced to: log_slave_updates is
// only enabled in multi-cluster topologies (see 'defaultConfig' in the MariaDB controller), so a promoted primary's
// binary log has no history prior to its promotion, and a replica requesting an earlier GTID is rejected by it:
//
//	Got fatal error 1236 from master when reading data from binary log: 'Error: connecting slave requested to start
//	from GTID 0-10-9, which is not in the master's binlog. Since the master's binlog contains GTIDs with higher
//	sequence numbers, it probably means that the slave has diverged due to executing extra erroneous transactions'
//
// This relies on 'ConfigurePrimary' having advanced the new primary's gtid_binlog_pos past any binary log left over
// from a previous primary term of its own.
func (r *ReplicationReconciler) configureReplicaOpts(ctx context.Context, req *ReconcileRequest, primaryClient *sql.Client,
	logger logr.Logger) ([]ConfigureReplicaOpt, error) {
	var replicaOpts []ConfigureReplicaOpt

	if req.replicasSynced {
		// gtid_current_pos, not gtid_binlog_pos. log_slave_updates is off in single-cluster
		// topology, so a node that has been replicating records what it applied in
		// gtid_slave_pos and nothing of it reaches its own binary log. Read at the moment
		// of promotion this node is exactly that: gtid_binlog_pos holds only whatever it
		// wrote locally, which is behind the stream every replica has already consumed.
		// Handing that out rewinds them, and rewinds the demoted primary past its own
		// binary log — the assignment MariaDB rejects with error 1947.
		//
		// gtid_current_pos is the union of the two, so it is the only reading that means
		// "everything this node has applied".
		primaryGtid, err := primaryClient.GtidCurrentPos(ctx)
		if err != nil {
			return nil, fmt.Errorf("error getting primary current position: %v", err)
		}
		logger.Info("Configuring replicas with primary GTID", "gtid", primaryGtid)
		replicaOpts = append(replicaOpts, WithGtidSlavePos(primaryGtid))
	} else {
		replicaOpts = append(replicaOpts, WithResetGtidSlavePos())
	}
	return replicaOpts, nil
}

func fenceOutgoingPrimary(ctx context.Context, primaryClient *sql.Client, logger logr.Logger) error {
	logger.Info("Enabling readonly mode in primary")
	if err := primaryClient.EnableReadOnly(ctx); err != nil {
		return fmt.Errorf("error enabling readonly mode in primary: %v", err)
	}

	killCtx, cancel := context.WithTimeout(ctx, outgoingPrimaryKillTimeout)
	defer cancel()

	logger.Info("Killing client connections in primary")
	if err := primaryClient.KillClientConnections(killCtx); err != nil {
		return fmt.Errorf("error killing client connections in primary: %v", err)
	}
	return nil
}

func shouldArchiveOutgoingPrimaryBinlogs(mariadb *mariadbv1alpha1.MariaDB, currentPrimaryReady bool) bool {
	return currentPrimaryReady && mariadb.IsPointInTimeRecoveryEnabled()
}

func (r *ReplicationReconciler) rotateOutgoingPrimaryBinlog(ctx context.Context, req *ReconcileRequest, primaryClient *sql.Client,
	logger logr.Logger) {
	if !shouldArchiveOutgoingPrimaryBinlogs(req.mariadb, req.currentPrimaryReady) {
		return
	}
	rotateCtx, cancel := context.WithTimeout(ctx, outgoingPrimaryBinlogRotateTimeout)
	defer cancel()

	logger.Info("Closing the active binary log in primary")
	if err := primaryClient.FlushBinaryLogs(rotateCtx); err != nil {
		r.warnOutgoingPrimaryBinlogArchival(req.mariadb, logger, "Error closing the active binary log in primary: %v", err)
	}
}

func (r *ReplicationReconciler) archiveOutgoingPrimaryBinlogs(ctx context.Context, req *ReconcileRequest, logger logr.Logger) error {
	if !shouldArchiveOutgoingPrimaryBinlogs(req.mariadb, req.currentPrimaryReady) {
		return nil
	}
	previousPrimary, err := req.fromPrimaryPodIndex()
	if err != nil {
		return err
	}
	agentClient, err := agentclient.NewClientWithMariaDB(ctx, req.mariadb, r.env, r.refResolver, previousPrimary,
		mdbhttp.WithTimeout(outgoingPrimaryBinlogArchiveTimeout))
	if err != nil {
		r.warnOutgoingPrimaryBinlogArchival(req.mariadb, logger, "Error getting agent client for previous primary: %v", err)
		return nil
	}

	logger.Info("Archiving binary logs in previous primary", "pod-index", previousPrimary)
	if err := agentClient.Binlog.ArchiveClosedBinaryLogs(ctx); err != nil {
		if agenterrors.IsNotFound(err) {
			r.warnOutgoingPrimaryBinlogArchival(req.mariadb, logger,
				"Agent in previous primary does not support binary log archival on request, its last binary log is not archived")
			return nil
		}
		r.warnOutgoingPrimaryBinlogArchival(req.mariadb, logger, "Error archiving binary logs in previous primary: %v", err)
	}
	return nil
}

func (r *ReplicationReconciler) warnOutgoingPrimaryBinlogArchival(mariadb *mariadbv1alpha1.MariaDB, logger logr.Logger,
	format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	logger.Info(msg)
	r.recorder.Eventf(mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonBinlogArchivalError,
		mariadbv1alpha1.ReasonBinlogArchivalError, "%s", msg)
}

func (r *ReplicationReconciler) currentPrimaryReady(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB,
	clientSet *ReplicationClientSet) (bool, error) {
	if mariadb.Status.CurrentPrimaryPodIndex == nil {
		return false, errors.New("'status.currentPrimaryPodIndex' must be set")
	}
	_, err := clientSet.clientForIndex(ctx, *mariadb.Status.CurrentPrimaryPodIndex, sql.WithTimeout(1*time.Second))
	return err == nil, nil
}
