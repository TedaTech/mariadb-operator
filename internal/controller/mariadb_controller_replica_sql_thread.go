package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-logr/logr"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	condition "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	replicationctrl "github.com/mariadb-operator/mariadb-operator/v26/pkg/controller/replication"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/sql"
	stsobj "github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const stoppedSQLThreadRequeueInterval = 30 * time.Second

func shouldReconcileReplicaSQLThreads(mdb *mariadbv1alpha1.MariaDB) bool {
	return mdb.IsReplicationEnabled() && mdb.HasConfiguredReplication() && !mdb.IsInitializing() &&
		!mdb.IsRestoringBackup() && !mdb.IsResizingStorage() && !mdb.IsScalingOut()
}

func (r *MariaDBReconciler) reconcileReplicaSQLThreads(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB) (ctrl.Result, error) {
	if !shouldReconcileReplicaSQLThreads(mariadb) {
		return ctrl.Result{}, nil
	}
	logger := log.FromContext(ctx).WithName("replica-sql-thread")

	jobs, err := r.listNamespaceJobs(ctx, mariadb)
	if err != nil {
		return ctrl.Result{}, err
	}
	stopped := replicationctrl.UnintendedSQLThreadStops(mariadb, replicationctrl.ReplicasWithRunningJobs(mariadb, jobs))
	if len(stopped) == 0 {
		if meta.IsStatusConditionFalse(mariadb.Status.Conditions, mariadbv1alpha1.ConditionTypeReplicaSQLThreadsRunning) &&
			!replicationctrl.HasStoppedSQLThread(mariadb) {
			return ctrl.Result{}, r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
				condition.SetReplicaSQLThreadsRunning(status)
				return nil
			})
		}
		return ctrl.Result{}, nil
	}

	if err := r.patchStatus(ctx, mariadb, func(status *mariadbv1alpha1.MariaDBStatus) error {
		condition.SetReplicaSQLThreadStopped(status, strings.Join(stopped, ", "))
		return nil
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("error patching MariaDB status: %v", err)
	}
	for _, replica := range stopped {
		replicaLogger := logger.WithValues("replica", replica)
		started, err := r.startStoppedReplicaSQLThread(ctx, mariadb, replica, replicaLogger)
		if err != nil {
			replicaLogger.Error(err, "error starting the replica SQL thread")
			r.Recorder.Eventf(mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonReplicationReplicaSQLThreadStartErr,
				mariadbv1alpha1.ReasonReplicationReplicaSQLThreadStartErr,
				"Error starting the SQL thread of replica '%s', stopped without error: %v", replica, err)
			continue
		}
		if started {
			replicaLogger.Info("Started the replica SQL thread, stopped without error and held by nothing")
			r.Recorder.Eventf(mariadb, nil, corev1.EventTypeWarning, mariadbv1alpha1.ReasonReplicationReplicaSQLThreadStarted,
				mariadbv1alpha1.ReasonReplicationReplicaSQLThreadStarted,
				"Started the SQL thread of replica '%s': it was stopped without error, with no backup, switchover or "+
					"suspension holding it stopped", replica)
		}
	}
	return ctrl.Result{}, nil
}

func (r *MariaDBReconciler) startStoppedReplicaSQLThread(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB, replica string,
	logger logr.Logger) (bool, error) {
	podIndex, err := stsobj.PodIndex(replica)
	if err != nil {
		return false, fmt.Errorf("error getting replica Pod index: %v", err)
	}
	if mariadb.Status.CurrentPrimaryPodIndex == nil || *podIndex == *mariadb.Status.CurrentPrimaryPodIndex {
		return false, errors.New("refusing to touch the primary")
	}
	client, err := sql.NewInternalClientWithPodIndex(ctx, mariadb, r.RefResolver, *podIndex, sql.WithTimeout(5*time.Second))
	if err != nil {
		return false, fmt.Errorf("error getting SQL client: %v", err)
	}
	defer client.Close()

	isReplica, err := client.IsReplicationReplica(ctx)
	if err != nil {
		return false, fmt.Errorf("error checking replica: %v", err)
	}
	if !isReplica {
		return false, nil
	}
	status, err := client.ReplicaStatus(ctx, logger)
	if err != nil {
		return false, fmt.Errorf("error getting replica status: %v", err)
	}
	if !replicationctrl.IsSQLThreadStoppedWithoutError(*status) {
		return false, nil
	}
	if err := client.StartSlaveSQLThread(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (r *MariaDBReconciler) listNamespaceJobs(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB) ([]batchv1.Job, error) {
	var jobList batchv1.JobList
	if err := r.List(ctx, &jobList, client.InNamespace(mariadb.Namespace)); err != nil {
		return nil, fmt.Errorf("error listing Jobs: %v", err)
	}
	return jobList.Items, nil
}

func untilStoppedSQLThreadCheck(mdb *mariadbv1alpha1.MariaDB) (time.Duration, bool) {
	if !shouldReconcileReplicaSQLThreads(mdb) || len(replicationctrl.UnintendedSQLThreadStops(mdb, nil)) == 0 {
		return 0, false
	}
	return stoppedSQLThreadRequeueInterval, true
}
