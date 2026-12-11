package replication

import (
	"strings"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestBackupSourceBlocker(t *testing.T) {
	const replica = "mariadb-1"
	healthy := func() mariadbv1alpha1.ReplicaStatusVars {
		return mariadbv1alpha1.ReplicaStatusVars{
			LastIOErrno:         ptr.To(0),
			LastSQLErrno:        ptr.To(0),
			SlaveIORunning:      ptr.To(true),
			SlaveSQLRunning:     ptr.To(true),
			SecondsBehindMaster: ptr.To(0),
			GtidIOPos:           ptr.To("0-10-5724"),
			GtidCurrentPos:      ptr.To("0-10-5724"),
		}
	}
	withObserved := func(mutate func(*mariadbv1alpha1.ReplicaStatusVars)) mariadbv1alpha1.ReplicaStatusVars {
		status := healthy()
		mutate(&status)
		return status
	}
	mariadb := func(mutate func(*mariadbv1alpha1.MariaDB)) *mariadbv1alpha1.MariaDB {
		mdb := &mariadbv1alpha1.MariaDB{
			Spec: mariadbv1alpha1.MariaDBSpec{
				Replication: &mariadbv1alpha1.Replication{Enabled: true},
			},
			Status: mariadbv1alpha1.MariaDBStatus{
				Replication: &mariadbv1alpha1.ReplicationStatus{
					Replicas: map[string]mariadbv1alpha1.ReplicaStatus{
						replica: {ReplicaStatusVars: healthy()},
					},
				},
			},
		}
		if mutate != nil {
			mutate(mdb)
		}
		return mdb
	}

	tests := []struct {
		name               string
		mariadb            *mariadbv1alpha1.MariaDB
		observed           mariadbv1alpha1.ReplicaStatusVars
		primaryGtidHistory string
		wantBlocker        string
		wantErr            bool
	}{
		{
			name:               "healthy replica caught up with the primary",
			mariadb:            mariadb(nil),
			observed:           healthy(),
			primaryGtidHistory: "0-10-5724",
		},
		{
			name:               "primary history carrying replicated server_ids",
			mariadb:            mariadb(nil),
			observed:           healthy(),
			primaryGtidHistory: "0-12-5716,0-10-5724,0-11-5730",
		},
		{
			name: "replica being recovered",
			mariadb: mariadb(func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Status.Conditions = []metav1.Condition{{
					Type:   mariadbv1alpha1.ConditionTypeReplicaRecovered,
					Status: metav1.ConditionFalse,
					Reason: mariadbv1alpha1.ConditionReasonReplicaRecovering,
				}}
				mdb.Status.Replication.ReplicaToRecover = ptr.To(replica)
			}),
			observed:           healthy(),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "being recovered",
		},
		{
			name: "1236 recorded in status while the restarted IO thread looks clean",
			mariadb: mariadb(func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Status.Replication.Replicas[replica] = mariadbv1alpha1.ReplicaStatus{
					ReplicaStatusVars: withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.LastIOErrno = ptr.To(1236) }),
				}
			}),
			observed:           healthy(),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "IO thread error 1236",
		},
		{
			name: "stalled replica that looks healthy",
			mariadb: mariadb(func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Status.Replication.Replicas[replica] = mariadbv1alpha1.ReplicaStatus{
					ReplicaStatusVars: healthy(),
					StalledSince:      ptr.To(metav1.Now()),
					StalledMessage:    ptr.To("replica receives no transactions while it is 9 transactions behind"),
				}
			}),
			observed:           healthy(),
			primaryGtidHistory: "0-10-5733",
			wantBlocker:        "stalled",
		},
		{
			name:               "observed IO thread error",
			mariadb:            mariadb(nil),
			observed:           withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.LastIOErrno = ptr.To(1236) }),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "IO thread error 1236",
		},
		{
			name:               "observed SQL thread error",
			mariadb:            mariadb(nil),
			observed:           withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.LastSQLErrno = ptr.To(1594) }),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "SQL thread error 1594",
		},
		{
			name:               "IO thread reconnecting",
			mariadb:            mariadb(nil),
			observed:           withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SlaveIORunning = ptr.To(false) }),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "IO thread not running",
		},
		{
			name:               "SQL thread stopped",
			mariadb:            mariadb(nil),
			observed:           withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SlaveSQLRunning = ptr.To(false) }),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "SQL thread not running",
		},
		{
			name:               "not a replica",
			mariadb:            mariadb(nil),
			observed:           mariadbv1alpha1.ReplicaStatusVars{},
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "IO thread not running",
		},
		{
			name:               "unknown lag",
			mariadb:            mariadb(nil),
			observed:           withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SecondsBehindMaster = nil }),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "lag unknown",
		},
		{
			name:               "lagging behind the primary",
			mariadb:            mariadb(nil),
			observed:           withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SecondsBehindMaster = ptr.To(3) }),
			primaryGtidHistory: "0-10-5724",
			wantBlocker:        "lags 3 seconds",
		},
		{
			name: "lag within maxLagSeconds",
			mariadb: mariadb(func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Spec.Replication.Replica.MaxLagSeconds = ptr.To(5)
			}),
			observed:           withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SecondsBehindMaster = ptr.To(3) }),
			primaryGtidHistory: "0-10-5724",
		},
		{
			name:    "errant GTID of a demoted primary",
			mariadb: mariadb(nil),
			observed: withObserved(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.GtidCurrentPos = ptr.To("0-11-5819")
				s.GtidIOPos = ptr.To("0-10-5900")
			}),
			primaryGtidHistory: "0-10-5900",
			wantBlocker:        "0-11-5819",
		},
		{
			name:               "unparsable primary history",
			mariadb:            mariadb(nil),
			observed:           healthy(),
			primaryGtidHistory: "garbage",
			wantErr:            true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blocker, err := BackupSourceBlocker(tt.mariadb, replica, tt.observed, tt.primaryGtidHistory)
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
