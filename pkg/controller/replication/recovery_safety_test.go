package replication

import (
	"strings"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"k8s.io/utils/ptr"
)

func TestReplicaRecoveryBlocker(t *testing.T) {
	replicaStatus := func(currentPos, ioPos string, sqlErrno, ioErrno int) mariadbv1alpha1.ReplicaStatus {
		return mariadbv1alpha1.ReplicaStatus{
			ReplicaStatusVars: mariadbv1alpha1.ReplicaStatusVars{
				GtidCurrentPos: ptr.To(currentPos),
				GtidIOPos:      ptr.To(ioPos),
				LastSQLErrno:   ptr.To(sqlErrno),
				LastIOErrno:    ptr.To(ioErrno),
			},
		}
	}

	tests := []struct {
		name                 string
		replica              mariadbv1alpha1.ReplicaStatus
		primaryGtidBinlogPos string
		wantBlocker          string
		wantErr              bool
	}{
		{
			name:                 "duplicate key on a replica the primary has overtaken",
			replica:              replicaStatus("0-10-15117498", "0-10-15120372", 1062, 0),
			primaryGtidBinlogPos: "0-10-15130000",
			wantBlocker:          "error 1062",
		},
		{
			name:                 "missing row",
			replica:              replicaStatus("0-10-100", "0-10-100", 1032, 0),
			primaryGtidBinlogPos: "0-10-200",
			wantBlocker:          "error 1032",
		},
		{
			name:                 "replica applied transactions the primary lost",
			replica:              replicaStatus("0-10-15117498", "0-10-15117498", 0, 1236),
			primaryGtidBinlogPos: "0-10-15117301",
			wantBlocker:          "0-10-15117498",
		},
		{
			name:                 "replica received transactions the primary lost",
			replica:              replicaStatus("0-10-15117301", "0-10-15120372", 0, 1236),
			primaryGtidBinlogPos: "0-10-15117301",
			wantBlocker:          "0-10-15120372",
		},
		{
			name:                 "replica domain unknown to the primary",
			replica:              replicaStatus("0-10-5,1-11-3", "0-10-5", 0, 1236),
			primaryGtidBinlogPos: "0-10-5",
			wantBlocker:          "1-11-3",
		},
		{
			name:                 "lagging replica with a broken relay log",
			replica:              replicaStatus("0-10-90", "0-10-95", 1594, 0),
			primaryGtidBinlogPos: "0-10-100",
			wantBlocker:          "",
		},
		{
			name:                 "replica whose binlog position was purged on the primary",
			replica:              replicaStatus("0-10-90", "0-10-90", 0, 1236),
			primaryGtidBinlogPos: "0-10-100",
			wantBlocker:          "",
		},
		{
			name:                 "bogus binlog tail on a primary that kept every replica transaction",
			replica:              replicaStatus("0-10-15117498", "0-10-15117498", 0, 1236),
			primaryGtidBinlogPos: "0-10-15117498",
			wantBlocker:          "",
		},
		{
			name:                 "bogus binlog tail on a primary that lost replica transactions",
			replica:              replicaStatus("0-10-15117498", "0-10-15117498", 0, 1236),
			primaryGtidBinlogPos: "0-10-15117420",
			wantBlocker:          "0-10-15117498",
		},
		{
			name:                 "unparseable primary position",
			replica:              replicaStatus("0-10-90", "0-10-90", 0, 1236),
			primaryGtidBinlogPos: "garbage",
			wantErr:              true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blocker, err := ReplicaRecoveryBlocker(tt.replica, tt.primaryGtidBinlogPos)
			if (err != nil) != tt.wantErr {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.wantBlocker == "" && blocker != "" {
				t.Errorf("expected no blocker, got %q", blocker)
			}
			if tt.wantBlocker != "" && !strings.Contains(blocker, tt.wantBlocker) {
				t.Errorf("expected blocker containing %q, got %q", tt.wantBlocker, blocker)
			}
		})
	}
}
