package controller

import (
	"context"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	labels "github.com/mariadb-operator/mariadb-operator/v26/pkg/builder/labels"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func storageSizeMariaDB(size string) *mariadbv1alpha1.MariaDB {
	return &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb-storage", Namespace: "default"},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas:    3,
			Replication: &mariadbv1alpha1.Replication{Enabled: true},
			Storage: mariadbv1alpha1.Storage{
				Size:               ptr.To(resource.MustParse(size)),
				ResizeInUseVolumes: ptr.To(true),
			},
		},
	}
}

func storageSizeStatefulSet(mdb *mariadbv1alpha1.MariaDB, size string) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: mdb.Name, Namespace: mdb.Namespace},
		Spec: appsv1.StatefulSetSpec{
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: builder.StorageVolume},
				Spec: corev1.PersistentVolumeClaimSpec{
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
					},
				},
			}},
		},
	}
}

func storageSizePVC(mdb *mariadbv1alpha1.MariaDB, size string) *corev1.PersistentVolumeClaim {
	key := mdb.PVCKey(builder.StorageVolume, 0)
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
			Labels: labels.NewLabelsBuilder().
				WithMariaDBSelectorLabels(mdb).
				WithPVCRole(builder.StorageVolumeRole).
				Build(),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			},
		},
	}
}

func newStorageReconciler(t *testing.T, objs ...client.Object) *MariaDBReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, mariadbv1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&mariadbv1alpha1.MariaDB{}).
		Build()
	return &MariaDBReconciler{Client: c}
}

func TestReconcileStorageLeavesStorageAloneWhenNotGrown(t *testing.T) {
	tests := []struct {
		name        string
		desiredSize string
	}{
		{name: "smaller size than the StatefulSet claim template", desiredSize: "5Gi"},
		{name: "same size as the StatefulSet claim template", desiredSize: "10Gi"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			mdb := storageSizeMariaDB(tt.desiredSize)
			sts := storageSizeStatefulSet(mdb, "10Gi")
			pvc := storageSizePVC(mdb, "10Gi")
			r := newStorageReconciler(t, mdb, sts, pvc)

			result, err := r.reconcileStorage(ctx, mdb)
			if err != nil {
				t.Fatalf("reconcileStorage: %v", err)
			}
			if !result.IsZero() {
				t.Fatalf("reconcileStorage result = %+v, want zero", result)
			}

			var gotPVC corev1.PersistentVolumeClaim
			if err := r.Get(ctx, client.ObjectKeyFromObject(pvc), &gotPVC); err != nil {
				t.Fatal(err)
			}
			if got := gotPVC.Spec.Resources.Requests[corev1.ResourceStorage]; got.Cmp(resource.MustParse("10Gi")) != 0 {
				t.Fatalf("PVC size = %s, want 10Gi", got.String())
			}

			var gotSts appsv1.StatefulSet
			if err := r.Get(ctx, client.ObjectKeyFromObject(sts), &gotSts); err != nil {
				t.Fatalf("StatefulSet: %v", err)
			}
			if gotSts.ResourceVersion != sts.ResourceVersion {
				t.Fatalf("StatefulSet resourceVersion = %s, want %s", gotSts.ResourceVersion, sts.ResourceVersion)
			}

			var gotMdb mariadbv1alpha1.MariaDB
			if err := r.Get(ctx, client.ObjectKeyFromObject(mdb), &gotMdb); err != nil {
				t.Fatal(err)
			}
			if c := meta.FindStatusCondition(gotMdb.Status.Conditions, mariadbv1alpha1.ConditionTypeReady); c != nil {
				t.Fatalf("Ready condition = %+v, want none", c)
			}
		})
	}
}
