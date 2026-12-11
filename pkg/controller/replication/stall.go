package replication

import (
	"fmt"
	"time"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// ObserveReplicaStall classifies a replica observation, read after the primary's gtid_binlog_pos, against the previous
// one. A replica is stalled when both threads run without error, Seconds_Behind_Master is 0, every transaction it
// received is applied, nothing new arrived since the previous observation, and the primary's binary log is still ahead
// of it. Seconds_Behind_Master alone reports such a replica as healthy. It returns when the stall was first observed,
// or nil, and the GTID gap of a stalled replica.
func ObserveReplicaStall(previous *mariadbv1alpha1.ReplicaStatus, observed mariadbv1alpha1.ReplicaStatusVars,
	primaryGtidBinlogPos string, now metav1.Time) (*metav1.Time, string, error) {
	if previous == nil || primaryGtidBinlogPos == "" || !isReplicationStreamIdle(observed) {
		return nil, "", nil
	}
	if !ptr.Equal(previous.GtidIOPos, observed.GtidIOPos) || !ptr.Equal(previous.GtidCurrentPos, observed.GtidCurrentPos) {
		return nil, "", nil
	}
	unapplied, err := replication.ParseGtidGap(ptr.Deref(observed.GtidIOPos, ""), ptr.Deref(observed.GtidCurrentPos, ""))
	if err != nil {
		return nil, "", err
	}
	if len(unapplied.Behind) > 0 {
		return nil, "", nil
	}
	gap, err := replication.ParseGtidGap(primaryGtidBinlogPos, ptr.Deref(observed.GtidCurrentPos, ""))
	if err != nil {
		return nil, "", err
	}
	if len(gap.Behind) == 0 {
		return nil, "", nil
	}

	since := now
	if previous.StalledSince != nil {
		since = *previous.StalledSince
	}
	return &since, fmt.Sprintf("replica receives no transactions while it is %s: both threads run and its relay log is applied",
		gap.String()), nil
}

func isReplicationStreamIdle(status mariadbv1alpha1.ReplicaStatusVars) bool {
	return replicationErrorBlocker(status) == "" &&
		ptr.Deref(status.SlaveIORunning, false) &&
		ptr.Deref(status.SlaveSQLRunning, false) &&
		status.SecondsBehindMaster != nil && *status.SecondsBehindMaster == 0
}

// IsReplicaStallRecoverable reports whether a replica has been stalled for longer than threshold.
func IsReplicaStallRecoverable(status mariadbv1alpha1.ReplicaStatus, threshold time.Duration, now time.Time) bool {
	return status.StalledSince != nil && now.Sub(status.StalledSince.Time) > threshold
}
