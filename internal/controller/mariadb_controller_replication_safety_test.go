package controller

import (
	"testing"
	"time"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestFailoverRetryInterval(t *testing.T) {
	tests := []struct {
		failingFor time.Duration
		want       time.Duration
	}{
		{failingFor: 0, want: 5 * time.Second},
		{failingFor: time.Minute, want: 30 * time.Second},
		{failingFor: 10 * time.Minute, want: time.Minute},
	}
	for _, tt := range tests {
		if got := failoverRetryInterval(tt.failingFor); got != tt.want {
			t.Errorf("failing for %v: expected %v, got %v", tt.failingFor, tt.want, got)
		}
	}
}

func TestUntilReplicaErrorThreshold(t *testing.T) {
	now := time.Date(2026, 12, 9, 18, 0, 0, 0, time.UTC)
	mariadbWithReplica := func(sqlErrno int, erroredFor time.Duration) *mariadbv1alpha1.MariaDB {
		return &mariadbv1alpha1.MariaDB{
			Spec: mariadbv1alpha1.MariaDBSpec{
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
							ReplicaStatusVars:       mariadbv1alpha1.ReplicaStatusVars{LastSQLErrno: ptr.To(sqlErrno)},
							LastErrorTransitionTime: metav1.NewTime(now.Add(-erroredFor)),
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name      string
		mariadb   *mariadbv1alpha1.MariaDB
		wantAfter time.Duration
		wantOK    bool
	}{
		{name: "healthy replica", mariadb: mariadbWithReplica(0, time.Minute), wantOK: false},
		{name: "error below threshold", mariadb: mariadbWithReplica(1594, time.Minute), wantAfter: 4 * time.Minute, wantOK: true},
		{name: "error past threshold", mariadb: mariadbWithReplica(1594, 10*time.Minute), wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			after, ok := untilReplicaErrorThreshold(tt.mariadb, now)
			if ok != tt.wantOK || after != tt.wantAfter {
				t.Errorf("expected (%v, %v), got (%v, %v)", tt.wantAfter, tt.wantOK, after, ok)
			}
		})
	}
}
