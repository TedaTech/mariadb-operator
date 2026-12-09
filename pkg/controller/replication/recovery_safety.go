package replication

import (
	"fmt"
	"slices"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	"k8s.io/utils/ptr"
)

var dataDivergenceSQLErrnos = []int{1062, 1032}

func ReplicaRecoveryBlocker(replica mariadbv1alpha1.ReplicaStatus, primaryGtidBinlogPos string) (string, error) {
	if sqlErrno := ptr.Deref(replica.LastSQLErrno, 0); slices.Contains(dataDivergenceSQLErrnos, sqlErrno) {
		return fmt.Sprintf("replica SQL thread stopped on error %d, its data diverged from the primary", sqlErrno), nil
	}

	var replicaGtids []replication.Gtid
	for _, pos := range []*string{replica.GtidCurrentPos, replica.GtidIOPos} {
		if ptr.Deref(pos, "") == "" {
			continue
		}
		gtids, err := replication.ParseAllGtids(*pos)
		if err != nil {
			return "", fmt.Errorf("error parsing replica GTID position %q: %v", *pos, err)
		}
		replicaGtids = append(replicaGtids, gtids...)
	}
	var primaryGtids []replication.Gtid
	if primaryGtidBinlogPos != "" {
		gtids, err := replication.ParseAllGtids(primaryGtidBinlogPos)
		if err != nil {
			return "", fmt.Errorf("error parsing primary gtid_binlog_pos %q: %v", primaryGtidBinlogPos, err)
		}
		primaryGtids = gtids
	}

	if ahead := replication.GtidsAhead(replicaGtids, primaryGtids); len(ahead) > 0 {
		return fmt.Sprintf("replica holds transactions up to %s (gtid_current_pos %q, gtid_io_pos %q) "+
			"that are not in the primary gtid_binlog_pos %q",
			replication.GtidsToString(ahead...), ptr.Deref(replica.GtidCurrentPos, ""), ptr.Deref(replica.GtidIOPos, ""),
			primaryGtidBinlogPos), nil
	}
	return "", nil
}
