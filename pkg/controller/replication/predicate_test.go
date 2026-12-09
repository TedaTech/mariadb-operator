package replication

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func TestIgnoreReplicaPositionUpdates(t *testing.T) {
	replicaStatus := func(currentPos string, lag int, sqlErrno int) *mariadbv1alpha1.MariaDB {
		return &mariadbv1alpha1.MariaDB{
			ObjectMeta: metav1.ObjectMeta{Name: "mariadb", ResourceVersion: currentPos},
			Status: mariadbv1alpha1.MariaDBStatus{
				Replication: &mariadbv1alpha1.ReplicationStatus{
					Replicas: map[string]mariadbv1alpha1.ReplicaStatus{
						"mariadb-1": {
							ReplicaStatusVars: mariadbv1alpha1.ReplicaStatusVars{
								GtidCurrentPos:      ptr.To(currentPos),
								GtidIOPos:           ptr.To(currentPos),
								SecondsBehindMaster: ptr.To(lag),
								LastSQLErrno:        ptr.To(sqlErrno),
							},
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name        string
		old         *mariadbv1alpha1.MariaDB
		new         *mariadbv1alpha1.MariaDB
		wantTrigger bool
	}{
		{
			name:        "only GTID positions and lag changed",
			old:         replicaStatus("0-10-100", 0, 0),
			new:         replicaStatus("0-10-101", 1, 0),
			wantTrigger: false,
		},
		{
			name:        "replication error changed",
			old:         replicaStatus("0-10-100", 0, 0),
			new:         replicaStatus("0-10-100", 0, 1062),
			wantTrigger: true,
		},
		{
			name: "spec changed",
			old:  replicaStatus("0-10-100", 0, 0),
			new: func() *mariadbv1alpha1.MariaDB {
				mdb := replicaStatus("0-10-101", 0, 0)
				mdb.Generation = 2
				return mdb
			}(),
			wantTrigger: true,
		},
		{
			name: "condition changed",
			old:  replicaStatus("0-10-100", 0, 0),
			new: func() *mariadbv1alpha1.MariaDB {
				mdb := replicaStatus("0-10-100", 0, 0)
				mdb.Status.Conditions = []metav1.Condition{{Type: mariadbv1alpha1.ConditionTypeReady}}
				return mdb
			}(),
			wantTrigger: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IgnoreReplicaPositionUpdates().Update(event.UpdateEvent{ObjectOld: tt.old, ObjectNew: tt.new})
			if got != tt.wantTrigger {
				t.Errorf("expected trigger %v, got %v", tt.wantTrigger, got)
			}
		})
	}
}
