package init

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	conditions "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/filemanager"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestIsReplica(t *testing.T) {
	tests := []struct {
		name         string
		primaryIndex *int
		podIndex     int
		want         bool
	}{
		{name: "current primary", primaryIndex: ptr.To(0), podIndex: 0, want: false},
		{name: "replica", primaryIndex: ptr.To(0), podIndex: 2, want: true},
		{name: "primary not known yet", primaryIndex: nil, podIndex: 1, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mdb := &mariadbv1alpha1.MariaDB{
				Status: mariadbv1alpha1.MariaDBStatus{CurrentPrimaryPodIndex: tt.primaryIndex},
			}
			if got := isReplica(mdb, tt.podIndex); got != tt.want {
				t.Errorf("expected %v, got %v", tt.want, got)
			}
		})
	}
}

func TestEnsureReplicaDatadirRestored(t *testing.T) {
	rebuildable := func() *mariadbv1alpha1.MariaDB {
		mdb := &mariadbv1alpha1.MariaDB{
			ObjectMeta: metav1.ObjectMeta{Name: "mariadb-repl"},
			Spec: mariadbv1alpha1.MariaDBSpec{
				Replication: &mariadbv1alpha1.Replication{
					Enabled: true,
					ReplicationSpec: mariadbv1alpha1.ReplicationSpec{
						Replica: mariadbv1alpha1.ReplicaReplication{
							ReplicaBootstrapFrom: &mariadbv1alpha1.ReplicaBootstrapFrom{
								PhysicalBackupTemplateRef: mariadbv1alpha1.LocalObjectReference{Name: "physicalbackup-tpl"},
							},
							ReplicaRecovery: &mariadbv1alpha1.ReplicaRecovery{Enabled: true},
						},
					},
				},
			},
			Status: mariadbv1alpha1.MariaDBStatus{CurrentPrimaryPodIndex: ptr.To(0)},
		}
		conditions.SetReplicationConfigured(&mdb.Status)
		return mdb
	}

	tests := []struct {
		name         string
		mdb          func() *mariadbv1alpha1.MariaDB
		podIndex     int
		hasDatadir   bool
		wantEmptyErr bool
	}{
		{
			name:         "replica with an empty datadir refuses to boot",
			mdb:          rebuildable,
			podIndex:     2,
			hasDatadir:   false,
			wantEmptyErr: true,
		},
		{
			name:         "replica with a restored datadir boots",
			mdb:          rebuildable,
			podIndex:     2,
			hasDatadir:   true,
			wantEmptyErr: false,
		},
		{
			name:         "primary with an empty datadir boots",
			mdb:          rebuildable,
			podIndex:     0,
			hasDatadir:   false,
			wantEmptyErr: false,
		},
		{
			name: "initial bootstrap boots on an empty datadir",
			mdb: func() *mariadbv1alpha1.MariaDB {
				mdb := rebuildable()
				mdb.Status.Conditions = nil
				return mdb
			},
			podIndex:     2,
			hasDatadir:   false,
			wantEmptyErr: false,
		},
		{
			name: "replica without a backup to restore from keeps booting on an empty datadir",
			mdb: func() *mariadbv1alpha1.MariaDB {
				mdb := rebuildable()
				mdb.Spec.Replication.Replica.ReplicaBootstrapFrom = nil
				return mdb
			},
			podIndex:     2,
			hasDatadir:   false,
			wantEmptyErr: false,
		},
		{
			name: "replica without replica recovery keeps booting on an empty datadir",
			mdb: func() *mariadbv1alpha1.MariaDB {
				mdb := rebuildable()
				mdb.Spec.Replication.Replica.ReplicaRecovery = nil
				return mdb
			},
			podIndex:     2,
			hasDatadir:   false,
			wantEmptyErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stateDir := t.TempDir()
			if tt.hasDatadir {
				if err := os.Mkdir(filepath.Join(stateDir, "mysql"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			fileManager, err := filemanager.NewFileManager(t.TempDir(), stateDir)
			if err != nil {
				t.Fatal(err)
			}

			err = ensureReplicaDatadirRestored(tt.mdb(), tt.podIndex, fileManager)
			if gotEmptyErr := errors.Is(err, errEmptyReplicaDatadir); gotEmptyErr != tt.wantEmptyErr {
				t.Errorf("expected empty datadir error %v, got: %v", tt.wantEmptyErr, err)
			}
			if !tt.wantEmptyErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}
