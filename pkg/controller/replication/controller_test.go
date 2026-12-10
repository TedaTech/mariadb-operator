package replication

import (
	"context"
	"errors"
	"testing"

	volumesnapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	conditions "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/metadata"
	replicationresources "github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

func TestShouldWaitForPrimaryRole(t *testing.T) {
	replicationConfigured := metav1.Condition{
		Type:   mariadbv1alpha1.ConditionTypeReplicationConfigured,
		Status: metav1.ConditionTrue,
		Reason: mariadbv1alpha1.ConditionReasonReplicationConfigured,
	}
	tests := []struct {
		name            string
		configured      bool
		replication     *mariadbv1alpha1.ReplicationStatus
		primaryPodIndex int
		want            bool
	}{
		{
			name:            "never configured, no replication status",
			configured:      false,
			replication:     nil,
			primaryPodIndex: 0,
			want:            true,
		},
		{
			name:       "never configured, roles only for the replicas",
			configured: false,
			replication: &mariadbv1alpha1.ReplicationStatus{
				Roles: map[string]mariadbv1alpha1.ReplicationRole{
					"mariadb-repl-1": mariadbv1alpha1.ReplicationRoleReplica,
					"mariadb-repl-2": mariadbv1alpha1.ReplicationRoleReplica,
				},
			},
			primaryPodIndex: 0,
			want:            true,
		},
		{
			name:       "never configured, primary role unknown but assigned",
			configured: false,
			replication: &mariadbv1alpha1.ReplicationStatus{
				Roles: map[string]mariadbv1alpha1.ReplicationRole{
					"mariadb-repl-0": mariadbv1alpha1.ReplicationRoleUnknown,
				},
			},
			primaryPodIndex: 0,
			want:            false,
		},
		{
			name:       "never configured, role assigned to the primary of another index",
			configured: false,
			replication: &mariadbv1alpha1.ReplicationStatus{
				Roles: map[string]mariadbv1alpha1.ReplicationRole{
					"mariadb-repl-0": mariadbv1alpha1.ReplicationRoleReplica,
				},
			},
			primaryPodIndex: 1,
			want:            true,
		},
		{
			name:            "configured, no replication status",
			configured:      true,
			replication:     nil,
			primaryPodIndex: 0,
			want:            false,
		},
		{
			name:       "configured, roles only for the replicas",
			configured: true,
			replication: &mariadbv1alpha1.ReplicationStatus{
				Roles: map[string]mariadbv1alpha1.ReplicationRole{
					"mariadb-repl-1": mariadbv1alpha1.ReplicationRoleReplica,
				},
			},
			primaryPodIndex: 0,
			want:            false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mdb := &mariadbv1alpha1.MariaDB{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "mariadb-repl",
					Namespace: "default",
				},
				Status: mariadbv1alpha1.MariaDBStatus{
					Replication: tt.replication,
				},
			}
			if tt.configured {
				meta.SetStatusCondition(&mdb.Status.Conditions, replicationConfigured)
			}
			assert.Equal(t, tt.want, shouldWaitForPrimaryRole(mdb, tt.primaryPodIndex))
		})
	}
}

// TestFromPrimaryPodIndex covers the index the post-promotion switchover phases read.
//
// Once the promotion is committed, status.currentPrimaryPodIndex names the NEW primary. A
// phase that demotes "the current primary" by reading the status would then demote the node
// it just promoted, so the switchover pins where it started from instead.
func TestFromPrimaryPodIndex(t *testing.T) {
	statusIndex := 1
	pinned := 0

	cases := []struct {
		name    string
		req     *ReconcileRequest
		want    int
		wantErr bool
	}{
		{
			name: "pinned index wins over a status that has already moved",
			req: &ReconcileRequest{
				mariadb:                &mariadbv1alpha1.MariaDB{Status: mariadbv1alpha1.MariaDBStatus{CurrentPrimaryPodIndex: &pinned}},
				switchoverFromPodIndex: &statusIndex,
			},
			want: statusIndex,
		},
		{
			name: "falls back to the status outside a switchover",
			req: &ReconcileRequest{
				mariadb: &mariadbv1alpha1.MariaDB{Status: mariadbv1alpha1.MariaDBStatus{CurrentPrimaryPodIndex: &statusIndex}},
			},
			want: statusIndex,
		},
		{
			name:    "errors when neither is set",
			req:     &ReconcileRequest{mariadb: &mariadbv1alpha1.MariaDB{}},
			wantErr: true,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.req.fromPrimaryPodIndex()
			if tt.wantErr {
				if err == nil {
					t.Fatal("fromPrimaryPodIndex() error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("fromPrimaryPodIndex() error = %v", err)
			}
			if got != tt.want {
				t.Errorf("fromPrimaryPodIndex() = %d, want %d", got, tt.want)
			}
		})
	}
}

func freshMariadbWithReplication() *mariadbv1alpha1.MariaDB {
	return &mariadbv1alpha1.MariaDB{
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replication: &mariadbv1alpha1.Replication{Enabled: true},
		},
	}
}

// TestShouldSkipPrimaryReconciliation covers the decision that gates primary
// configuration on a fresh replication cluster.
//
// The status phase infers role=Primary for the currentPrimaryPodIndex as soon
// as currentPrimaryPodIndex is defaulted, which happens before ConfigurePrimary
// has ever run. Skipping primary configuration on role alone then leaves a
// fresh cluster with no replication user and no read_only assertion, so
// replicas never establish replication and the agent readiness probe never
// clears. The skip must additionally require that replication has been
// configured at least once.
func TestShouldSkipPrimaryReconciliation(t *testing.T) {
	configured := func() *mariadbv1alpha1.MariaDB {
		mdb := freshMariadbWithReplication()
		conditions.SetReplicationConfigured(&mdb.Status)
		return mdb
	}

	tests := []struct {
		name       string
		mdb        *mariadbv1alpha1.MariaDB
		roles      map[string]mariadbv1alpha1.ReplicationRole
		expectSkip bool
	}{
		{
			name:       "fresh cluster: primary role alone must not skip configuration",
			mdb:        freshMariadbWithReplication(),
			roles:      map[string]mariadbv1alpha1.ReplicationRole{"mariadb-0": mariadbv1alpha1.ReplicationRolePrimary},
			expectSkip: false,
		},
		{
			name:       "converged cluster: primary role skips reconfiguration",
			mdb:        configured(),
			roles:      map[string]mariadbv1alpha1.ReplicationRole{"mariadb-0": mariadbv1alpha1.ReplicationRolePrimary},
			expectSkip: true,
		},
		{
			name:       "role not yet assigned still skips",
			mdb:        freshMariadbWithReplication(),
			roles:      map[string]mariadbv1alpha1.ReplicationRole{},
			expectSkip: true,
		},
		{
			name:       "fresh cluster: unknown role does not skip",
			mdb:        freshMariadbWithReplication(),
			roles:      map[string]mariadbv1alpha1.ReplicationRole{"mariadb-0": mariadbv1alpha1.ReplicationRoleUnknown},
			expectSkip: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := shouldSkipPrimaryReconciliation(tt.mdb, tt.roles, "mariadb-0", logf.Log)
			if got != tt.expectSkip {
				t.Errorf("shouldSkipPrimaryReconciliation() = %v, want %v", got, tt.expectSkip)
			}
		})
	}
}

// TestFromPrimaryPodIndex covers the index the post-promotion switchover phases read.
//
// Once the promotion is committed, status.currentPrimaryPodIndex names the NEW primary. A
// phase that demotes "the current primary" by reading the status would then demote the node
// it just promoted, so the switchover pins where it started from instead.

func TestReplicaNeedsBackupRestore(t *testing.T) {
	rebuildable := func() *mariadbv1alpha1.MariaDB {
		mdb := freshMariadbWithReplication()
		mdb.Spec.Replication.Replica = mariadbv1alpha1.ReplicaReplication{
			ReplicaBootstrapFrom: &mariadbv1alpha1.ReplicaBootstrapFrom{
				PhysicalBackupTemplateRef: mariadbv1alpha1.LocalObjectReference{Name: "physicalbackup-tpl"},
			},
			ReplicaRecovery: &mariadbv1alpha1.ReplicaRecovery{Enabled: true},
		}
		conditions.SetReplicationConfigured(&mdb.Status)
		return mdb
	}

	tests := []struct {
		name                string
		mdb                 func() *mariadbv1alpha1.MariaDB
		isReplicaConfigured bool
		gtidCurrentPos      string
		want                bool
	}{
		{
			name:                "empty datadir with bootstrapFrom is restored, never configured at GTID ''",
			mdb:                 rebuildable,
			isReplicaConfigured: false,
			gtidCurrentPos:      "",
			want:                true,
		},
		{
			name: "empty datadir without bootstrapFrom keeps configuring at GTID ''",
			mdb: func() *mariadbv1alpha1.MariaDB {
				mdb := rebuildable()
				mdb.Spec.Replication.Replica.ReplicaBootstrapFrom = nil
				return mdb
			},
			isReplicaConfigured: false,
			gtidCurrentPos:      "",
			want:                false,
		},
		{
			name: "empty datadir with replica recovery disabled keeps configuring",
			mdb: func() *mariadbv1alpha1.MariaDB {
				mdb := rebuildable()
				mdb.Spec.Replication.Replica.ReplicaRecovery = nil
				return mdb
			},
			isReplicaConfigured: false,
			gtidCurrentPos:      "",
			want:                false,
		},
		{
			name: "initial bootstrap keeps configuring",
			mdb: func() *mariadbv1alpha1.MariaDB {
				mdb := rebuildable()
				mdb.Status.Conditions = nil
				return mdb
			},
			isReplicaConfigured: false,
			gtidCurrentPos:      "",
			want:                false,
		},
		{
			name:                "replica already replicating at an empty position is left alone",
			mdb:                 rebuildable,
			isReplicaConfigured: true,
			gtidCurrentPos:      "",
			want:                false,
		},
		{
			name:                "unconfigured replica holding data is configured",
			mdb:                 rebuildable,
			isReplicaConfigured: false,
			gtidCurrentPos:      "0-10-42",
			want:                false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := replicaNeedsBackupRestore(tt.mdb(), tt.isReplicaConfigured, tt.gtidCurrentPos)
			if got != tt.want {
				t.Errorf("replicaNeedsBackupRestore() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestInitReportsEmptyDatadir(t *testing.T) {
	emptyDatadir := &corev1.ContainerStateTerminated{ExitCode: 1, Message: replicationresources.EmptyDatadirTerminationMessage}
	tests := []struct {
		name   string
		status corev1.ContainerStatus
		want   bool
	}{
		{
			name:   "init container exited on an empty datadir",
			status: corev1.ContainerStatus{Name: builder.InitContainerName, State: corev1.ContainerState{Terminated: emptyDatadir}},
			want:   true,
		},
		{
			name: "init container backing off after exiting on an empty datadir",
			status: corev1.ContainerStatus{
				Name:                 builder.InitContainerName,
				State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: emptyDatadir},
			},
			want: true,
		},
		{
			name: "init container running again after exiting on an empty datadir",
			status: corev1.ContainerStatus{
				Name:                 builder.InitContainerName,
				State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				LastTerminationState: corev1.ContainerState{Terminated: emptyDatadir},
			},
			want: false,
		},
		{
			name: "init container completed after a restore",
			status: corev1.ContainerStatus{
				Name:                 builder.InitContainerName,
				State:                corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				LastTerminationState: corev1.ContainerState{Terminated: emptyDatadir},
			},
			want: false,
		},
		{
			name: "init container failed for another reason",
			status: corev1.ContainerStatus{
				Name:  builder.InitContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: "boom"}},
			},
			want: false,
		},
		{
			name:   "another init container reporting the message",
			status: corev1.ContainerStatus{Name: "user-init", State: corev1.ContainerState{Terminated: emptyDatadir}},
			want:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &corev1.Pod{Status: corev1.PodStatus{InitContainerStatuses: []corev1.ContainerStatus{tt.status}}}
			if got := InitReportsEmptyDatadir(pod); got != tt.want {
				t.Errorf("InitReportsEmptyDatadir() = %v, want %v", got, tt.want)
			}
		})
	}
}

type fakeReplicaDatadir struct {
	gtidCurrentPos string
	hasUserTables  bool
}

func (f fakeReplicaDatadir) GtidCurrentPos(context.Context) (string, error) {
	return f.gtidCurrentPos, nil
}

func (f fakeReplicaDatadir) HasUserTables(context.Context) (bool, error) {
	return f.hasUserTables, nil
}

func TestForcedReplicaConfigurationRefusesEmptyDatadir(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := volumesnapshotv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	snapshotKey := types.NamespacedName{Name: "mariadb-repl-pb-scaleout", Namespace: "default"}
	snapshot := &volumesnapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        snapshotKey.Name,
			Namespace:   snapshotKey.Namespace,
			Annotations: map[string]string{metadata.GtidAnnotation: "0-10-42"},
		},
	}
	configured := func() *mariadbv1alpha1.MariaDB {
		mdb := freshMariadbWithReplication()
		conditions.SetReplicationConfigured(&mdb.Status)
		return mdb
	}
	empty := fakeReplicaDatadir{}

	tests := []struct {
		name    string
		mdb     *mariadbv1alpha1.MariaDB
		opts    []ReconcilePodOpt
		replica fakeReplicaDatadir
		wantErr error
	}{
		{
			name:    "agent GTID branch refuses an empty datadir",
			mdb:     configured(),
			opts:    []ReconcilePodOpt{WithForceReplicaConfiguration(true)},
			replica: empty,
			wantErr: errEmptyReplicaDatadir,
		},
		{
			name:    "VolumeSnapshot GTID branch refuses an empty datadir",
			mdb:     configured(),
			opts:    []ReconcilePodOpt{WithForceReplicaConfiguration(true), WithVolumeSnapshotKey(&snapshotKey)},
			replica: empty,
			wantErr: errEmptyReplicaDatadir,
		},
		{
			name:    "VolumeSnapshot GTID branch configures a datadir holding a GTID position",
			mdb:     configured(),
			opts:    []ReconcilePodOpt{WithForceReplicaConfiguration(true), WithVolumeSnapshotKey(&snapshotKey)},
			replica: fakeReplicaDatadir{gtidCurrentPos: "0-10-42"},
		},
		{
			name:    "VolumeSnapshot GTID branch configures a datadir holding user tables",
			mdb:     configured(),
			opts:    []ReconcilePodOpt{WithForceReplicaConfiguration(true), WithVolumeSnapshotKey(&snapshotKey)},
			replica: fakeReplicaDatadir{hasUserTables: true},
		},
		{
			name:    "initial bootstrap configures replicas without checking the datadir",
			mdb:     freshMariadbWithReplication(),
			opts:    []ReconcilePodOpt{WithForceReplicaConfiguration(true), WithVolumeSnapshotKey(&snapshotKey)},
			replica: empty,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &ReplicationReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(snapshot).Build()}
			req := &ReconcileRequest{mariadb: tt.mdb}

			_, err := r.getReplicaOpts(context.Background(), req, "mariadb-repl-2", 2, tt.replica, logf.Log, tt.opts...)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("expected error %v, got: %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
