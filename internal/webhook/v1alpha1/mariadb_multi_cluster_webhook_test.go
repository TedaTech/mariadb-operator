package v1alpha1

import (
	"context"
	"testing"

	"github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

const generationMoveSource = "mariadb-gen-1"

func generationMoveMember(name string, replicas int32, replication *v1alpha1.Replication) *v1alpha1.MariaDB {
	return &v1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1alpha1.MariaDBSpec{
			Replicas:    replicas,
			Replication: replication,
			Storage: v1alpha1.Storage{
				Size: ptr.To(resource.MustParse("1Gi")),
			},
			MultiCluster: &v1alpha1.MultiCluster{
				Enabled: true,
				MultiClusterSpec: v1alpha1.MultiClusterSpec{
					Primary: generationMoveSource,
					Members: []v1alpha1.MultiClusterMember{
						{Name: generationMoveSource},
						{Name: "mariadb-gen-2"},
					},
				},
			},
		},
	}
}

func replicatedMariaDB(replicas int32, currentPrimaryPodIndex int) *v1alpha1.MariaDB {
	mdb := storageClassMariaDB("standard", "1Gi")
	mdb.Spec.Replicas = replicas
	mdb.Status.CurrentPrimaryPodIndex = ptr.To(currentPrimaryPodIndex)
	return mdb
}

func TestValidateCreateAdmitsStandaloneMultiClusterMember(t *testing.T) {
	validator := storageClassValidator(t)
	tests := []struct {
		name    string
		mariadb *v1alpha1.MariaDB
		wantErr bool
	}{
		{
			name:    "standalone primary member",
			mariadb: generationMoveMember(generationMoveSource, 1, nil),
		},
		{
			name: "standalone replica member with its own GTID domain and server ID",
			mariadb: generationMoveMember("mariadb-gen-2", 1, &v1alpha1.Replication{
				ReplicationSpec: v1alpha1.ReplicationSpec{
					GtidDomainID:       ptr.To(1),
					ServerIDStartIndex: ptr.To(20),
				},
			}),
		},
		{
			name:    "several replicas without replication",
			mariadb: generationMoveMember("mariadb-gen-2", 3, nil),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := validator.ValidateCreate(context.Background(), tt.mariadb)
			if tt.wantErr != (err != nil) {
				t.Fatalf("ValidateCreate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateUpdateRefusesToRemoveTheCurrentPrimaryPod(t *testing.T) {
	validator := storageClassValidator(t)
	tests := []struct {
		name    string
		old     *v1alpha1.MariaDB
		update  func(mdb *v1alpha1.MariaDB)
		wantErr bool
	}{
		{
			name:    "decrease keeping the primary",
			old:     replicatedMariaDB(3, 1),
			update:  func(mdb *v1alpha1.MariaDB) { mdb.Spec.Replicas = 2 },
			wantErr: false,
		},
		{
			name:    "decrease removing the primary",
			old:     replicatedMariaDB(3, 2),
			update:  func(mdb *v1alpha1.MariaDB) { mdb.Spec.Replicas = 2 },
			wantErr: true,
		},
		{
			name:    "increase with the primary on the last Pod",
			old:     replicatedMariaDB(3, 2),
			update:  func(mdb *v1alpha1.MariaDB) { mdb.Spec.Replicas = 4 },
			wantErr: false,
		},
		{
			name: "disabling replication with the primary on Pod 0",
			old:  replicatedMariaDB(3, 0),
			update: func(mdb *v1alpha1.MariaDB) {
				mdb.Spec.Replicas = 1
				mdb.Spec.Replication.Enabled = false
			},
			wantErr: false,
		},
		{
			name: "disabling replication with the primary on another Pod",
			old:  replicatedMariaDB(3, 1),
			update: func(mdb *v1alpha1.MariaDB) {
				mdb.Spec.Replicas = 1
				mdb.Spec.Replication.Enabled = false
			},
			wantErr: true,
		},
		{
			name: "decrease before the primary is known",
			old: func() *v1alpha1.MariaDB {
				mdb := replicatedMariaDB(3, 0)
				mdb.Status.CurrentPrimaryPodIndex = nil
				return mdb
			}(),
			update:  func(mdb *v1alpha1.MariaDB) { mdb.Spec.Replicas = 2 },
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mdb := tt.old.DeepCopy()
			tt.update(mdb)
			_, err := validator.ValidateUpdate(context.Background(), tt.old, mdb)
			if tt.wantErr != (err != nil) {
				t.Fatalf("ValidateUpdate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateUpdateLeavesMultiClusterOnlyAsPrimary(t *testing.T) {
	validator := storageClassValidator(t)
	leave := func(mdb *v1alpha1.MariaDB) { mdb.Spec.MultiCluster = nil }
	disable := func(mdb *v1alpha1.MariaDB) { mdb.Spec.MultiCluster.Enabled = false }
	tests := []struct {
		name                       string
		currentMultiClusterPrimary *string
		update                     func(mdb *v1alpha1.MariaDB)
		wantErr                    bool
	}{
		{
			name:                       "promoted member removes multi-cluster",
			currentMultiClusterPrimary: ptr.To("mariadb-gen-2"),
			update:                     leave,
		},
		{
			name:                       "promoted member disables multi-cluster",
			currentMultiClusterPrimary: ptr.To("mariadb-gen-2"),
			update:                     disable,
		},
		{
			name:                       "replica member removes multi-cluster",
			currentMultiClusterPrimary: ptr.To(generationMoveSource),
			update:                     leave,
			wantErr:                    true,
		},
		{
			name:                       "replica member disables multi-cluster",
			currentMultiClusterPrimary: ptr.To(generationMoveSource),
			update:                     disable,
			wantErr:                    true,
		},
		{
			name:   "member that never joined removes multi-cluster",
			update: leave,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old := generationMoveMember("mariadb-gen-2", 1, nil)
			old.Spec.MultiCluster.Primary = "mariadb-gen-2"
			old.Status.CurrentMultiClusterPrimary = tt.currentMultiClusterPrimary
			mdb := old.DeepCopy()
			tt.update(mdb)
			_, err := validator.ValidateUpdate(context.Background(), old, mdb)
			if tt.wantErr != (err != nil) {
				t.Fatalf("ValidateUpdate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
