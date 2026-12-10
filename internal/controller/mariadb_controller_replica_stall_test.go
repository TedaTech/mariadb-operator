package controller

import (
	"testing"
	"time"

	"github.com/go-logr/logr"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func stalledReplicaMariaDB(stalledFor time.Duration, now time.Time) *mariadbv1alpha1.MariaDB {
	return &mariadbv1alpha1.MariaDB{
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas: 3,
			Replication: &mariadbv1alpha1.Replication{
				Enabled: true,
				ReplicationSpec: mariadbv1alpha1.ReplicationSpec{
					Replica: mariadbv1alpha1.ReplicaReplication{
						ReplicaRecovery: &mariadbv1alpha1.ReplicaRecovery{Enabled: true},
					},
				},
			},
		},
		Status: mariadbv1alpha1.MariaDBStatus{
			Conditions: []metav1.Condition{{
				Type:   mariadbv1alpha1.ConditionTypeReplicationConfigured,
				Status: metav1.ConditionTrue,
			}},
			Replication: &mariadbv1alpha1.ReplicationStatus{
				Replicas: map[string]mariadbv1alpha1.ReplicaStatus{
					"mariadb-1": {
						ReplicaStatusVars: mariadbv1alpha1.ReplicaStatusVars{
							LastIOErrno:         ptr.To(0),
							LastSQLErrno:        ptr.To(0),
							SlaveIORunning:      ptr.To(true),
							SlaveSQLRunning:     ptr.To(true),
							SecondsBehindMaster: ptr.To(0),
							GtidIOPos:           ptr.To("0-10-15117498"),
							GtidCurrentPos:      ptr.To("0-10-15117498"),
						},
						StalledSince: ptr.To(metav1.NewTime(now.Add(-stalledFor))),
					},
				},
			},
		},
	}
}

func TestStalledReplicaIsRecoverable(t *testing.T) {
	now := time.Now()
	for _, tt := range []struct {
		stalledFor time.Duration
		want       bool
	}{
		{stalledFor: time.Minute, want: false},
		{stalledFor: 10 * time.Minute, want: true},
	} {
		mdb := stalledReplicaMariaDB(tt.stalledFor, now)
		status := mdb.Status.Replication.Replicas["mariadb-1"]
		if got := isRecoverableError(mdb, status, recoverableIOErrorCodes, logr.Discard()); got != tt.want {
			t.Errorf("stalled for %v: expected recoverable %v, got %v", tt.stalledFor, tt.want, got)
		}
	}
}

func TestUntilReplicaStallThreshold(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	after, ok := untilReplicaErrorThreshold(stalledReplicaMariaDB(time.Minute, now), now)
	if !ok || after != 4*time.Minute {
		t.Errorf("expected a requeue when the stall reaches the threshold (4m, true), got (%v, %v)", after, ok)
	}
}

func TestReplicaRecoveryRunsDuringAnUpdateOnlyForAStalledReplica(t *testing.T) {
	now := time.Now()
	updating := func(mdb *mariadbv1alpha1.MariaDB) *mariadbv1alpha1.MariaDB {
		mdb.Status.Conditions = append(mdb.Status.Conditions, metav1.Condition{
			Type:   mariadbv1alpha1.ConditionTypeUpdated,
			Status: metav1.ConditionFalse,
			Reason: mariadbv1alpha1.ConditionReasonUpdating,
		})
		return mdb
	}

	if !shouldReconcileReplicaRecovery(updating(stalledReplicaMariaDB(10*time.Minute, now))) {
		t.Error("an update waiting on a stalled replica must let replica recovery rebuild it")
	}
	if shouldReconcileReplicaRecovery(updating(stalledReplicaMariaDB(time.Minute, now))) {
		t.Error("a stall below the threshold must not start replica recovery during an update")
	}
	healthy := stalledReplicaMariaDB(0, now)
	replica := healthy.Status.Replication.Replicas["mariadb-1"]
	replica.StalledSince = nil
	healthy.Status.Replication.Replicas["mariadb-1"] = replica
	if shouldReconcileReplicaRecovery(updating(healthy)) {
		t.Error("replica recovery must stay off during an update without a stalled replica")
	}
}

func TestMergeReplicaStatusRecordsStall(t *testing.T) {
	frozen := mariadbv1alpha1.ReplicaStatusVars{
		LastIOErrno:         ptr.To(0),
		LastSQLErrno:        ptr.To(0),
		SlaveIORunning:      ptr.To(true),
		SlaveSQLRunning:     ptr.To(true),
		SecondsBehindMaster: ptr.To(0),
		GtidIOPos:           ptr.To("0-10-15117498"),
		GtidCurrentPos:      ptr.To("0-10-15117498"),
	}
	current := &mariadbv1alpha1.ReplicaStatus{ReplicaStatusVars: frozen}

	merged := mergeReplicaStatus(current, &frozen, "0-10-15215341", logr.Discard())
	if merged.StalledSince == nil || ptr.Deref(merged.StalledMessage, "") == "" {
		t.Fatalf("expected a frozen replica behind the primary to be recorded stalled, got %+v", merged)
	}

	moving := frozen
	moving.GtidIOPos = ptr.To("0-10-15117600")
	moving.GtidCurrentPos = ptr.To("0-10-15117600")
	merged = mergeReplicaStatus(merged, &moving, "0-10-15215341", logr.Discard())
	if merged.StalledSince != nil || merged.StalledMessage != nil {
		t.Errorf("expected a replica receiving transactions not to be stalled, got %+v", merged)
	}
}
