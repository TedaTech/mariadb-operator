package replication

import (
	"slices"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	jobpkg "github.com/mariadb-operator/mariadb-operator/v26/pkg/job"
	stsobj "github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func IsSQLThreadStoppedWithoutError(status mariadbv1alpha1.ReplicaStatusVars) bool {
	return ptr.Deref(status.SlaveIORunning, false) &&
		ptr.Deref(status.LastIOErrno, 0) == 0 &&
		status.SlaveSQLRunning != nil && !*status.SlaveSQLRunning &&
		ptr.Deref(status.LastSQLErrno, 0) == 0
}

func ReplicasWithRunningJobs(mdb *mariadbv1alpha1.MariaDB, jobs []batchv1.Job) []string {
	claims := make(map[string]string, mdb.Spec.Replicas)
	for i := 0; i < int(mdb.Spec.Replicas); i++ {
		claims[mdb.PVCKey(builder.StorageVolume, i).Name] = stsobj.PodName(mdb.ObjectMeta, i)
	}
	var replicas []string
	for _, job := range jobs {
		if !jobpkg.IsJobRunning(&job) {
			continue
		}
		for _, volume := range job.Spec.Template.Spec.Volumes {
			if volume.PersistentVolumeClaim == nil {
				continue
			}
			replica, ok := claims[volume.PersistentVolumeClaim.ClaimName]
			if ok && !slices.Contains(replicas, replica) {
				replicas = append(replicas, replica)
			}
		}
	}
	slices.Sort(replicas)
	return replicas
}

func UnintendedSQLThreadStops(mdb *mariadbv1alpha1.MariaDB, replicasInUse []string) []string {
	if !mdb.IsReplicationEnabled() || mdb.Status.CurrentPrimaryPodIndex == nil || mdb.Status.Replication == nil {
		return nil
	}
	if mdb.IsSuspended() || mdb.IsMaintenanceModeEnabled() || mdb.IsMultiClusterEnabled() ||
		mdb.IsSwitchingPrimary() || mdb.IsReplicationSwitchoverRequired() {
		return nil
	}
	primary := stsobj.PodName(mdb.ObjectMeta, *mdb.Status.CurrentPrimaryPodIndex)
	var replicas []string
	for replica, status := range mdb.Status.Replication.Replicas {
		if replica == primary || mdb.IsReplicaBeingRecovered(replica) || slices.Contains(replicasInUse, replica) {
			continue
		}
		if IsSQLThreadStoppedWithoutError(status.ReplicaStatusVars) {
			replicas = append(replicas, replica)
		}
	}
	slices.Sort(replicas)
	return replicas
}

func HasStoppedSQLThread(mdb *mariadbv1alpha1.MariaDB) bool {
	replication := ptr.Deref(mdb.Status.Replication, mariadbv1alpha1.ReplicationStatus{})
	for _, status := range replication.Replicas {
		if IsSQLThreadStoppedWithoutError(status.ReplicaStatusVars) {
			return true
		}
	}
	return false
}

func IsPhysicalBackupJobRunning(backupName string, jobs []batchv1.Job) bool {
	for _, job := range jobs {
		owner := metav1.GetControllerOf(&job)
		if owner != nil && owner.Kind == mariadbv1alpha1.PhysicalBackupKind && owner.Name == backupName && jobpkg.IsJobRunning(&job) {
			return true
		}
	}
	return false
}
