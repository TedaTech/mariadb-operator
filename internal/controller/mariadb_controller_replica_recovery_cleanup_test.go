package controller

import (
	"testing"

	"github.com/go-logr/logr"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	condition "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func recoveringMariaDB(replicas map[string]mariadbv1alpha1.ReplicaStatusVars) *mariadbv1alpha1.MariaDB {
	mdb := &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb-repl", Namespace: "default"},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas:    3,
			Replication: &mariadbv1alpha1.Replication{Enabled: true},
		},
		Status: mariadbv1alpha1.MariaDBStatus{
			CurrentPrimaryPodIndex: ptr.To(0),
			Replication:            &mariadbv1alpha1.ReplicationStatus{Replicas: map[string]mariadbv1alpha1.ReplicaStatus{}},
		},
	}
	for replica, status := range replicas {
		mdb.Status.Replication.Replicas[replica] = mariadbv1alpha1.ReplicaStatus{ReplicaStatusVars: status}
	}
	condition.SetReplicaRecovering(&mdb.Status)
	return mdb
}

func recoveryBackupJob(mdb *mariadbv1alpha1.MariaDB, backup *mariadbv1alpha1.PhysicalBackup, sourceIndex int) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      backup.Name + "-20261216",
			Namespace: backup.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: mariadbv1alpha1.GroupVersion.String(),
				Kind:       mariadbv1alpha1.PhysicalBackupKind,
				Name:       backup.Name,
				UID:        backup.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: "storage",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: mdb.PVCKey("storage", sourceIndex).Name,
			}},
		}}}}},
	}
}

func newRecoveryCleanupReconciler(t *testing.T, objs ...client.Object) *MariaDBReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, batchv1.AddToScheme, mariadbv1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&mariadbv1alpha1.MariaDB{}, &batchv1.Job{}).
		Build()
	return &MariaDBReconciler{Client: c}
}

func sqlThreadStopped() mariadbv1alpha1.ReplicaStatusVars {
	return mariadbv1alpha1.ReplicaStatusVars{
		LastIOErrno:     ptr.To(0),
		LastSQLErrno:    ptr.To(0),
		SlaveIORunning:  ptr.To(true),
		SlaveSQLRunning: ptr.To(false),
	}
}

func sqlThreadRunning() mariadbv1alpha1.ReplicaStatusVars {
	status := sqlThreadStopped()
	status.SlaveSQLRunning = ptr.To(true)
	return status
}

func TestReplicaRecoveryCleanupWaitsForRunningBackupJob(t *testing.T) {
	mdb := recoveringMariaDB(map[string]mariadbv1alpha1.ReplicaStatusVars{
		"mariadb-repl-1": sqlThreadStopped(),
		"mariadb-repl-2": sqlThreadRunning(),
	})
	backupKey := mdb.PhysicalBackupReplicaRecoveryKey()
	backup := &mariadbv1alpha1.PhysicalBackup{
		ObjectMeta: metav1.ObjectMeta{Name: backupKey.Name, Namespace: backupKey.Namespace, UID: "pb-recovery"},
	}
	job := recoveryBackupJob(mdb, backup, 1)
	r := newRecoveryCleanupReconciler(t, mdb, backup, job)

	result, err := r.setReplicaRecoveredAndCleanup(testCtx, mdb, logr.Discard())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Error("expected a requeue while the recovery PhysicalBackup Job runs")
	}
	if err := r.Get(testCtx, backupKey, &mariadbv1alpha1.PhysicalBackup{}); err != nil {
		t.Fatalf("expected the recovery PhysicalBackup to be kept while its Job runs: %v", err)
	}
	if !mdb.IsRecoveringReplicas() {
		t.Error("expected ReplicaRecovered to stay False while the recovery PhysicalBackup Job runs")
	}

	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if err := r.Status().Update(testCtx, job); err != nil {
		t.Fatal(err)
	}
	mdb.Status.Replication.Replicas["mariadb-repl-1"] = mariadbv1alpha1.ReplicaStatus{ReplicaStatusVars: sqlThreadRunning()}

	if _, err := r.setReplicaRecoveredAndCleanup(testCtx, mdb, logr.Discard()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := r.Get(testCtx, backupKey, &mariadbv1alpha1.PhysicalBackup{}); !apierrors.IsNotFound(err) {
		t.Errorf("expected the recovery PhysicalBackup to be deleted once its Job finished, got %v", err)
	}
	if !meta.IsStatusConditionTrue(mdb.Status.Conditions, mariadbv1alpha1.ConditionTypeReplicaRecovered) {
		t.Error("expected ReplicaRecovered to be True once the Job finished and every SQL thread runs")
	}
}

func TestReplicaRecoveryCleanupWaitsForUnintendedSQLThreadStop(t *testing.T) {
	mdb := recoveringMariaDB(map[string]mariadbv1alpha1.ReplicaStatusVars{
		"mariadb-repl-1": sqlThreadStopped(),
		"mariadb-repl-2": sqlThreadRunning(),
	})
	r := newRecoveryCleanupReconciler(t, mdb)

	result, err := r.setReplicaRecoveredAndCleanup(testCtx, mdb, logr.Discard())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Error("expected a requeue while a replica SQL thread is stopped without error")
	}
	if meta.IsStatusConditionTrue(mdb.Status.Conditions, mariadbv1alpha1.ConditionTypeReplicaRecovered) {
		t.Error("expected ReplicaRecovered not to be True while a replica SQL thread is stopped without error")
	}
}
