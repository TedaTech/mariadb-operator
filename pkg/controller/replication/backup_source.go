package replication

import (
	"fmt"
	"time"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"k8s.io/utils/ptr"
)

func BackupSourceBlocker(mariadb *mariadbv1alpha1.MariaDB, replica string, observed mariadbv1alpha1.ReplicaStatusVars,
	primaryGtidHistory string) (string, error) {
	if mariadb.IsReplicaBeingRecovered(replica) {
		return "replica is being recovered", nil
	}
	recorded := ptr.Deref(mariadb.Status.Replication, mariadbv1alpha1.ReplicationStatus{}).Replicas[replica]
	if blocker := replicationErrorBlocker(recorded.ReplicaStatusVars); blocker != "" {
		return fmt.Sprintf("MariaDB status records %s", blocker), nil
	}
	if recorded.StalledSince != nil {
		return fmt.Sprintf("replica stalled since %s: %s", recorded.StalledSince.UTC().Format(time.RFC3339),
			ptr.Deref(recorded.StalledMessage, "")), nil
	}
	if blocker := ReplicationStreamBlocker(mariadb, observed); blocker != "" {
		return blocker, nil
	}
	return ReplicaRecoveryBlocker(mariadbv1alpha1.ReplicaStatus{ReplicaStatusVars: observed}, primaryGtidHistory)
}

func ReplicationStreamBlocker(mariadb *mariadbv1alpha1.MariaDB, observed mariadbv1alpha1.ReplicaStatusVars) string {
	if blocker := replicationErrorBlocker(observed); blocker != "" {
		return blocker
	}
	if !ptr.Deref(observed.SlaveIORunning, false) {
		return "IO thread not running"
	}
	if !ptr.Deref(observed.SlaveSQLRunning, false) {
		return "SQL thread not running"
	}
	if observed.SecondsBehindMaster == nil {
		return "replication lag unknown"
	}
	if maxLag := maxLagSeconds(mariadb); *observed.SecondsBehindMaster > maxLag {
		return fmt.Sprintf("replica lags %d seconds behind the primary (max %d)", *observed.SecondsBehindMaster, maxLag)
	}
	return ""
}

func maxLagSeconds(mariadb *mariadbv1alpha1.MariaDB) int {
	replication := ptr.Deref(mariadb.Spec.Replication, mariadbv1alpha1.Replication{})
	return ptr.Deref(replication.Replica.MaxLagSeconds, 0)
}

func replicationErrorBlocker(status mariadbv1alpha1.ReplicaStatusVars) string {
	if errno := ptr.Deref(status.LastIOErrno, 0); errno != 0 {
		return fmt.Sprintf("IO thread error %d", errno)
	}
	if errno := ptr.Deref(status.LastSQLErrno, 0); errno != 0 {
		return fmt.Sprintf("SQL thread error %d", errno)
	}
	return ""
}
