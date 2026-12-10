package controller

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	condition "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestCleanupPhysicalBackupDeletesStoragePVC(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := mariadbv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mdb := &mariadbv1alpha1.MariaDB{ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "default"}}
	key := mdb.PhysicalBackupReplicaRecoveryKey()

	tests := []struct {
		name         string
		storage      mariadbv1alpha1.PhysicalBackupStorage
		wantPVCExist bool
	}{
		{
			name: "persistentVolumeClaim storage PVC is deleted",
			storage: mariadbv1alpha1.PhysicalBackupStorage{
				PersistentVolumeClaim: &mariadbv1alpha1.PersistentVolumeClaimSpec{},
			},
			wantPVCExist: false,
		},
		{
			// The user-provided PVC has the same name as the PhysicalBackup on purpose,
			// to assert that only the storage type decides whether the PVC is deleted.
			name: "volume persistentVolumeClaim PVC is not deleted",
			storage: mariadbv1alpha1.PhysicalBackupStorage{
				Volume: &mariadbv1alpha1.StorageVolumeSource{
					PersistentVolumeClaim: &mariadbv1alpha1.PersistentVolumeClaimVolumeSource{
						ClaimName: key.Name,
					},
				},
			},
			wantPVCExist: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			physicalBackup := &mariadbv1alpha1.PhysicalBackup{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
				Spec: mariadbv1alpha1.PhysicalBackupSpec{
					Storage: tt.storage,
				},
			}
			pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(physicalBackup, pvc).Build()
			r := &MariaDBReconciler{Client: fakeClient}

			if err := r.cleanupPhysicalBackup(testCtx, key); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := r.Get(testCtx, key, &mariadbv1alpha1.PhysicalBackup{}); !apierrors.IsNotFound(err) {
				t.Errorf("expected PhysicalBackup to be deleted, got: %v", err)
			}
			err := r.Get(testCtx, client.ObjectKeyFromObject(pvc), &corev1.PersistentVolumeClaim{})
			if tt.wantPVCExist && err != nil {
				t.Errorf("expected PVC to be kept, got: %v", err)
			}
			if !tt.wantPVCExist && !apierrors.IsNotFound(err) {
				t.Errorf("expected storage PVC to be deleted, got: %v", err)
			}
		})
	}
}

func TestIsScalingOut(t *testing.T) {
	configured := func(replicas int32) *mariadbv1alpha1.MariaDB {
		mdb := &mariadbv1alpha1.MariaDB{
			Spec: mariadbv1alpha1.MariaDBSpec{
				Replication: &mariadbv1alpha1.Replication{Enabled: true},
				Replicas:    replicas,
			},
		}
		condition.SetReplicationConfigured(&mdb.Status)
		return mdb
	}
	scalingOut := func(replicas int32) *mariadbv1alpha1.MariaDB {
		mdb := configured(replicas)
		condition.SetScalingOut(&mdb.Status)
		return mdb
	}
	sts := func(specReplicas, statusReplicas, readyReplicas int32) *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(specReplicas)},
			Status: appsv1.StatefulSetStatus{
				Replicas:      statusReplicas,
				ReadyReplicas: readyReplicas,
			},
		}
	}

	tests := []struct {
		name string
		mdb  *mariadbv1alpha1.MariaDB
		sts  *appsv1.StatefulSet
		want bool
	}{
		{
			name: "a deleted replica Pod is not a scale out",
			mdb:  configured(3),
			sts:  sts(3, 2, 2),
			want: false,
		},
		{
			name: "a deleted replica Pod does not keep an ongoing scale out alive",
			mdb:  scalingOut(3),
			sts:  sts(3, 2, 2),
			want: false,
		},
		{
			name: "more desired replicas than the StatefulSet starts a scale out",
			mdb:  configured(4),
			sts:  sts(3, 3, 3),
			want: true,
		},
		{
			name: "scale out waits for every StatefulSet replica to be ready",
			mdb:  configured(4),
			sts:  sts(3, 3, 2),
			want: false,
		},
		{
			name: "scale out waits for a deleted replica Pod to come back",
			mdb:  configured(4),
			sts:  sts(3, 2, 2),
			want: false,
		},
		{
			name: "an ongoing scale out continues while the StatefulSet is upscaled one Pod at a time",
			mdb:  scalingOut(5),
			sts:  sts(4, 3, 3),
			want: true,
		},
		{
			name: "matching the StatefulSet replicas rolls the scale out back",
			mdb:  scalingOut(3),
			sts:  sts(3, 3, 3),
			want: false,
		},
		{
			name: "a scale in is not a scale out",
			mdb:  configured(2),
			sts:  sts(3, 3, 3),
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &MariaDBReconciler{}
			got, err := r.isScalingOut(tt.mdb, tt.sts)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("isScalingOut() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPodAndPVCDeletionTakesReplicaRecovery(t *testing.T) {
	mdb := &mariadbv1alpha1.MariaDB{
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replication: &mariadbv1alpha1.Replication{Enabled: true},
			Replicas:    3,
		},
	}
	condition.SetReplicationConfigured(&mdb.Status)
	sts := &appsv1.StatefulSet{
		Spec:   appsv1.StatefulSetSpec{Replicas: ptr.To(int32(3))},
		Status: appsv1.StatefulSetStatus{Replicas: 2, ReadyReplicas: 2},
	}

	isScalingOut, err := (&MariaDBReconciler{}).isScalingOut(mdb, sts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if isScalingOut {
		t.Fatal("expected a deleted replica Pod and PVC not to start a scale out")
	}
	if !shouldReconcileReplicaRecovery(mdb) {
		t.Error("expected a deleted replica Pod and PVC to be left to replica recovery")
	}
}
