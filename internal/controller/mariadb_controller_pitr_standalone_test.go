package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/metadata"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestStartGtidSourceFor(t *testing.T) {
	tests := []struct {
		name    string
		mariadb *mariadbv1alpha1.MariaDB
		want    startGtidSource
	}{
		{
			name: "VolumeSnapshot bootstrap",
			mariadb: &mariadbv1alpha1.MariaDB{Spec: mariadbv1alpha1.MariaDBSpec{
				BootstrapFrom: &mariadbv1alpha1.BootstrapFrom{
					VolumeSnapshotRef: &mariadbv1alpha1.LocalObjectReference{Name: "snapshot"},
				},
				Replication: &mariadbv1alpha1.Replication{Enabled: true},
			}},
			want: startGtidFromVolumeSnapshot,
		},
		{
			name: "replication",
			mariadb: &mariadbv1alpha1.MariaDB{Spec: mariadbv1alpha1.MariaDBSpec{
				BootstrapFrom: &mariadbv1alpha1.BootstrapFrom{},
				Replication:   &mariadbv1alpha1.Replication{Enabled: true},
			}},
			want: startGtidFromAgent,
		},
		{
			name: "Galera",
			mariadb: &mariadbv1alpha1.MariaDB{Spec: mariadbv1alpha1.MariaDBSpec{
				BootstrapFrom: &mariadbv1alpha1.BootstrapFrom{},
				Galera:        &mariadbv1alpha1.Galera{Enabled: true},
			}},
			want: startGtidFromAgent,
		},
		{
			name: "standalone",
			mariadb: &mariadbv1alpha1.MariaDB{Spec: mariadbv1alpha1.MariaDBSpec{
				BootstrapFrom: &mariadbv1alpha1.BootstrapFrom{},
				Replicas:      1,
			}},
			want: startGtidFromRestoredServer,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := startGtidSourceFor(tt.mariadb); got != tt.want {
				t.Errorf("startGtidSourceFor() = %v, want %v", got, tt.want)
			}
		})
	}
}

type fakeRestoredServer struct {
	gtidCurrentPos string
	err            error
}

func (f fakeRestoredServer) GtidCurrentPos(context.Context) (string, error) {
	return f.gtidCurrentPos, f.err
}

func TestRestoredServerStartGtid(t *testing.T) {
	restoreCreated := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	lastBackup := restoreCreated.Add(-2 * time.Hour)
	backupCompleted := lastBackup.Add(10 * time.Minute)

	restore := func(targetRecoveryTime *time.Time) *mariadbv1alpha1.MariaDB {
		mdb := &mariadbv1alpha1.MariaDB{
			ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(restoreCreated)},
			Spec: mariadbv1alpha1.MariaDBSpec{
				BootstrapFrom: &mariadbv1alpha1.BootstrapFrom{
					PointInTimeRecoveryRef: &mariadbv1alpha1.LocalObjectReference{Name: "pitr"},
				},
			},
		}
		if targetRecoveryTime != nil {
			mdb.Spec.BootstrapFrom.TargetRecoveryTime = &metav1.Time{Time: *targetRecoveryTime}
		}
		return mdb
	}
	physicalBackup := func(mutate func(*mariadbv1alpha1.PhysicalBackup)) *mariadbv1alpha1.PhysicalBackup {
		pb := &mariadbv1alpha1.PhysicalBackup{
			ObjectMeta: metav1.ObjectMeta{
				Annotations: map[string]string{metadata.LastGtidAnnotation: "0-10-500"},
			},
			Status: mariadbv1alpha1.PhysicalBackupStatus{
				LastScheduleTime: &metav1.Time{Time: lastBackup},
				Conditions: []metav1.Condition{{
					Type:               mariadbv1alpha1.ConditionTypeComplete,
					Status:             metav1.ConditionTrue,
					Reason:             mariadbv1alpha1.ConditionReasonJobComplete,
					LastTransitionTime: metav1.NewTime(backupCompleted),
				}},
			},
		}
		if mutate != nil {
			mutate(pb)
		}
		return pb
	}
	setComplete := func(status metav1.ConditionStatus, reason string, at time.Time) func(*mariadbv1alpha1.PhysicalBackup) {
		return func(pb *mariadbv1alpha1.PhysicalBackup) {
			pb.Status.Conditions[0].Status = status
			pb.Status.Conditions[0].Reason = reason
			pb.Status.Conditions[0].LastTransitionTime = metav1.NewTime(at)
		}
	}
	earlyTarget := lastBackup.Add(-time.Hour)
	lateTarget := lastBackup.Add(time.Hour)
	replicaPos := fakeRestoredServer{gtidCurrentPos: "0-11-1779"}
	primaryPos := fakeRestoredServer{}

	tests := []struct {
		name           string
		mariadb        *mariadbv1alpha1.MariaDB
		physicalBackup *mariadbv1alpha1.PhysicalBackup
		server         fakeRestoredServer
		want           string
		wantErr        string
	}{
		{
			name:           "a primary-taken backup uses the GTID of the backup it restored",
			mariadb:        restore(nil),
			physicalBackup: physicalBackup(nil),
			server:         primaryPos,
			want:           "0-10-500",
		},
		{
			name:           "the backup GTID wins over a stale gtid_current_pos",
			mariadb:        restore(nil),
			physicalBackup: physicalBackup(nil),
			server:         fakeRestoredServer{gtidCurrentPos: "0-11-12"},
			want:           "0-10-500",
		},
		{
			name:           "a target time after the last backup still restores that backup",
			mariadb:        restore(&lateTarget),
			physicalBackup: physicalBackup(nil),
			server:         primaryPos,
			want:           "0-10-500",
		},
		{
			name:           "a target time before the last backup restored an older one",
			mariadb:        restore(&earlyTarget),
			physicalBackup: physicalBackup(nil),
			server:         replicaPos,
			want:           "0-11-1779",
		},
		{
			name:    "a backup completed after the restore began is not the restored one",
			mariadb: restore(nil),
			physicalBackup: physicalBackup(
				setComplete(metav1.ConditionTrue, mariadbv1alpha1.ConditionReasonJobComplete, restoreCreated.Add(time.Minute)),
			),
			server: replicaPos,
			want:   "0-11-1779",
		},
		{
			name:    "a backup scheduled after its last completion is not the restored one",
			mariadb: restore(nil),
			physicalBackup: physicalBackup(func(pb *mariadbv1alpha1.PhysicalBackup) {
				pb.Status.LastScheduleTime = &metav1.Time{Time: backupCompleted.Add(time.Minute)}
			}),
			server: replicaPos,
			want:   "0-11-1779",
		},
		{
			name:           "a failed last backup leaves an annotation from an older one",
			mariadb:        restore(nil),
			physicalBackup: physicalBackup(setComplete(metav1.ConditionTrue, mariadbv1alpha1.ConditionReasonJobFailed, backupCompleted)),
			server:         replicaPos,
			want:           "0-11-1779",
		},
		{
			name:           "a running last backup has not written its annotation",
			mariadb:        restore(nil),
			physicalBackup: physicalBackup(setComplete(metav1.ConditionFalse, mariadbv1alpha1.ConditionReasonJobRunning, backupCompleted)),
			server:         replicaPos,
			want:           "0-11-1779",
		},
		{
			name:    "a PhysicalBackup without a GTID annotation",
			mariadb: restore(nil),
			physicalBackup: physicalBackup(func(pb *mariadbv1alpha1.PhysicalBackup) {
				pb.Annotations = nil
			}),
			server: replicaPos,
			want:   "0-11-1779",
		},
		{
			name:    "a deleted PhysicalBackup",
			mariadb: restore(nil),
			server:  replicaPos,
			want:    "0-11-1779",
		},
		{
			name:    "no usable backup GTID and an empty gtid_current_pos",
			mariadb: restore(nil),
			server:  primaryPos,
			want:    "",
		},
		{
			name:    "a failing gtid_current_pos query is reported",
			mariadb: restore(nil),
			server:  fakeRestoredServer{err: errors.New("connection refused")},
			wantErr: "error getting gtid_current_pos: connection refused",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := restoredServerStartGtid(context.Background(), tt.mariadb, tt.physicalBackup, tt.server)
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("restoredServerStartGtid() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSurfaceReplayBinlogsFailure(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := mariadbv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	pitrRestore := func() *mariadbv1alpha1.MariaDB {
		return &mariadbv1alpha1.MariaDB{
			ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "default"},
			Spec: mariadbv1alpha1.MariaDBSpec{
				Replicas: 1,
				BootstrapFrom: &mariadbv1alpha1.BootstrapFrom{
					PointInTimeRecoveryRef: &mariadbv1alpha1.LocalObjectReference{Name: "pitr"},
				},
			},
		}
	}
	replayFailure := errors.New("error getting start GTID: GTID not found")
	failingReplay := func(context.Context, *mariadbv1alpha1.MariaDB) (ctrl.Result, error) {
		return ctrl.Result{}, replayFailure
	}

	tests := []struct {
		name          string
		mariadb       *mariadbv1alpha1.MariaDB
		replay        func(context.Context, *mariadbv1alpha1.MariaDB) (ctrl.Result, error)
		wantErr       bool
		wantReplayErr bool
	}{
		{
			name:          "a failing replay is recorded",
			mariadb:       pitrRestore(),
			replay:        failingReplay,
			wantErr:       true,
			wantReplayErr: true,
		},
		{
			name:    "a successful replay records nothing",
			mariadb: pitrRestore(),
			replay: func(context.Context, *mariadbv1alpha1.MariaDB) (ctrl.Result, error) {
				return ctrl.Result{}, nil
			},
		},
		{
			name: "a failure without a PITR bootstrap records nothing",
			mariadb: &mariadbv1alpha1.MariaDB{
				ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "default"},
				Spec:       mariadbv1alpha1.MariaDBSpec{Replicas: 1},
			},
			replay:  failingReplay,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k8sClient := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(tt.mariadb).WithStatusSubresource(tt.mariadb).Build()
			r := &MariaDBReconciler{Client: k8sClient}

			_, err := r.surfaceReplayBinlogsFailure(context.Background(), tt.mariadb, tt.replay)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}

			var got mariadbv1alpha1.MariaDB
			if err := k8sClient.Get(context.Background(), client.ObjectKeyFromObject(tt.mariadb), &got); err != nil {
				t.Fatal(err)
			}
			replayErr := got.ReplayBinlogsError()
			if !tt.wantReplayErr {
				if replayErr != nil {
					t.Errorf("ReplayBinlogsError() = %v, want nil", replayErr)
				}
				return
			}
			if replayErr == nil || !strings.Contains(replayErr.Error(), replayFailure.Error()) {
				t.Fatalf("ReplayBinlogsError() = %v, want it to carry %q", replayErr, replayFailure)
			}
			if !got.IsReplayingBinlogs() {
				t.Error("IsReplayingBinlogs() = false, want true so Ready reports the failure")
			}
		})
	}
}

func TestWarnSkippedBinlogReplay(t *testing.T) {
	recorder := events.NewFakeRecorder(1)
	r := &MariaDBReconciler{Recorder: recorder}
	mdb := &mariadbv1alpha1.MariaDB{ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "default"}}
	pitr := &mariadbv1alpha1.PointInTimeRecovery{ObjectMeta: metav1.ObjectMeta{Name: "pitr", Namespace: "default"}}

	r.warnSkippedBinlogReplay(mdb, pitr, errors.New("binlogs for server server-10 not found: no binlogs available"))

	select {
	case event := <-recorder.Events:
		for _, want := range []string{"Warning", mariadbv1alpha1.ReasonBinlogReplaySkipped, "server-10"} {
			if !strings.Contains(event, want) {
				t.Errorf("event %q does not contain %q", event, want)
			}
		}
	default:
		t.Fatal("no event recorded")
	}
}
