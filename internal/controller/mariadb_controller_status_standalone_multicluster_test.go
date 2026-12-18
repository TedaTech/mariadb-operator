package controller

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func standaloneMultiClusterMember(primary string) *mariadbv1alpha1.MariaDB {
	return &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb-gen-2"},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas: 1,
			MultiCluster: &mariadbv1alpha1.MultiCluster{
				Enabled:          true,
				MultiClusterSpec: mariadbv1alpha1.MultiClusterSpec{Primary: primary},
			},
		},
		Status: mariadbv1alpha1.MariaDBStatus{CurrentPrimaryPodIndex: ptr.To(0)},
	}
}

func TestStandaloneMultiClusterReplicaReportsItsReplicationConnection(t *testing.T) {
	tests := []struct {
		name    string
		mariadb *mariadbv1alpha1.MariaDB
		want    bool
	}{
		{
			name:    "standalone replica member",
			mariadb: standaloneMultiClusterMember("mariadb-gen-1"),
			want:    true,
		},
		{
			name:    "standalone primary member",
			mariadb: standaloneMultiClusterMember("mariadb-gen-2"),
			want:    false,
		},
		{
			name: "standalone",
			mariadb: &mariadbv1alpha1.MariaDB{
				ObjectMeta: metav1.ObjectMeta{Name: "mariadb-gen-2"},
				Spec:       mariadbv1alpha1.MariaDBSpec{Replicas: 1},
				Status:     mariadbv1alpha1.MariaDBStatus{CurrentPrimaryPodIndex: ptr.To(0)},
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldReconcileReplicationRoleForPod(tt.mariadb, 0); got != tt.want {
				t.Errorf("shouldReconcileReplicationRoleForPod() = %v, want %v", got, tt.want)
			}
			if got := shouldReconcileReplicaStatusForPod(tt.mariadb, 0); got != tt.want {
				t.Errorf("shouldReconcileReplicaStatusForPod() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestStandaloneMultiClusterReplicaConnectionNeedsConfiguration(t *testing.T) {
	withRole := func(role mariadbv1alpha1.ReplicationRole) *mariadbv1alpha1.MariaDB {
		mdb := standaloneMultiClusterMember("mariadb-gen-1")
		mdb.Status.CurrentPrimary = ptr.To("mariadb-gen-2-0")
		mdb.Status.Replication = &mariadbv1alpha1.ReplicationStatus{
			Roles: map[string]mariadbv1alpha1.ReplicationRole{"mariadb-gen-2-0": role},
		}
		return mdb
	}
	tests := []struct {
		name    string
		mariadb *mariadbv1alpha1.MariaDB
		want    bool
	}{
		{
			name: "no role yet",
			mariadb: func() *mariadbv1alpha1.MariaDB {
				mdb := standaloneMultiClusterMember("mariadb-gen-1")
				mdb.Status.CurrentPrimary = ptr.To("mariadb-gen-2-0")
				return mdb
			}(),
			want: true,
		},
		{
			name:    "not replicating",
			mariadb: withRole(mariadbv1alpha1.ReplicationRolePrimary),
			want:    true,
		},
		{
			name:    "replicating",
			mariadb: withRole(mariadbv1alpha1.ReplicationRolePrimaryReplica),
			want:    false,
		},
		{
			name: "standalone primary member",
			mariadb: func() *mariadbv1alpha1.MariaDB {
				mdb := withRole(mariadbv1alpha1.ReplicationRolePrimary)
				mdb.Spec.MultiCluster.Primary = mdb.Name
				return mdb
			}(),
			want: false,
		},
		{
			name: "replication member",
			mariadb: func() *mariadbv1alpha1.MariaDB {
				mdb := withRole(mariadbv1alpha1.ReplicationRolePrimary)
				mdb.Spec.Replicas = 3
				mdb.Spec.Replication = &mariadbv1alpha1.Replication{Enabled: true}
				return mdb
			}(),
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := standaloneReplicaConnectionNeedsConfiguration(tt.mariadb); got != tt.want {
				t.Errorf("standaloneReplicaConnectionNeedsConfiguration() = %v, want %v", got, tt.want)
			}
		})
	}
}
