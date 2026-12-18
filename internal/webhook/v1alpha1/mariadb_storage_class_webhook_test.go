package v1alpha1

import (
	"context"
	"testing"

	"github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func storageClassMariaDB(storageClassName string, size string) *v1alpha1.MariaDB {
	return &v1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb-storage-class", Namespace: "default"},
		Spec: v1alpha1.MariaDBSpec{
			Replicas: 3,
			Replication: &v1alpha1.Replication{
				Enabled: true,
			},
			Storage: v1alpha1.Storage{
				Size:             ptr.To(resource.MustParse(size)),
				StorageClassName: storageClassName,
				VolumeClaimTemplate: &v1alpha1.VolumeClaimTemplate{
					PersistentVolumeClaimSpec: v1alpha1.PersistentVolumeClaimSpec{
						StorageClassName: ptr.To(storageClassName),
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
						},
						AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					},
				},
			},
		},
	}
}

func galeraStorageClassMariaDB(storageClassName string) *v1alpha1.MariaDB {
	mdb := storageClassMariaDB(storageClassName, "1Gi")
	mdb.Spec.Replication = nil
	mdb.Spec.Galera = &v1alpha1.Galera{Enabled: true}
	return mdb
}

func storageStatefulSet(mdb *v1alpha1.MariaDB, storageClassName string) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: mdb.Name, Namespace: mdb.Namespace},
		Spec: appsv1.StatefulSetSpec{
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
				{
					ObjectMeta: metav1.ObjectMeta{Name: builder.StorageVolume},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: ptr.To(storageClassName),
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
						},
					},
				},
			},
		},
	}
}

func storageClassValidator(t *testing.T, objects ...client.Object) *MariaDBCustomValidator {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return &MariaDBCustomValidator{
		statefulSetReader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(),
	}
}

func TestMariaDBStorageClassFollowsStatefulSet(t *testing.T) {
	tests := []struct {
		name    string
		old     *v1alpha1.MariaDB
		new     *v1alpha1.MariaDB
		objects func(old *v1alpha1.MariaDB) []client.Object
		wantErr bool
	}{
		{
			name: "class change allowed when the StatefulSet claim template already uses the new class",
			old:  storageClassMariaDB("local-encrypted", "1Gi"),
			new:  storageClassMariaDB("local", "1Gi"),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local")}
			},
			wantErr: false,
		},
		{
			name: "class change rejected when the StatefulSet claim template uses another class",
			old:  storageClassMariaDB("local-encrypted", "1Gi"),
			new:  storageClassMariaDB("local", "1Gi"),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local-encrypted")}
			},
			wantErr: true,
		},
		{
			name: "class change rejected when the StatefulSet does not exist",
			old:  storageClassMariaDB("local-encrypted", "1Gi"),
			new:  storageClassMariaDB("local", "1Gi"),
			objects: func(*v1alpha1.MariaDB) []client.Object {
				return nil
			},
			wantErr: true,
		},
		{
			name: "class change rejected when the StatefulSet has no storage claim template",
			old:  storageClassMariaDB("local-encrypted", "1Gi"),
			new:  storageClassMariaDB("local", "1Gi"),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				sts := storageStatefulSet(old, "local")
				sts.Spec.VolumeClaimTemplates[0].Name = "galera"
				return []client.Object{sts}
			},
			wantErr: true,
		},
		{
			name: "volumeClaimTemplate class change allowed when the StatefulSet claim template already uses it",
			old: func() *v1alpha1.MariaDB {
				mdb := storageClassMariaDB("local-encrypted", "1Gi")
				mdb.Spec.Storage.StorageClassName = ""
				mdb.Spec.Storage.Size = nil
				return mdb
			}(),
			new: func() *v1alpha1.MariaDB {
				mdb := storageClassMariaDB("local", "1Gi")
				mdb.Spec.Storage.StorageClassName = ""
				mdb.Spec.Storage.Size = nil
				return mdb
			}(),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local")}
			},
			wantErr: false,
		},
		{
			name: "volumeClaimTemplate class change rejected when the StatefulSet claim template uses another class",
			old: func() *v1alpha1.MariaDB {
				mdb := storageClassMariaDB("local-encrypted", "1Gi")
				mdb.Spec.Storage.StorageClassName = ""
				mdb.Spec.Storage.Size = nil
				return mdb
			}(),
			new: func() *v1alpha1.MariaDB {
				mdb := storageClassMariaDB("local", "1Gi")
				mdb.Spec.Storage.StorageClassName = ""
				mdb.Spec.Storage.Size = nil
				return mdb
			}(),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local-encrypted")}
			},
			wantErr: true,
		},
		{
			name: "volumeClaimTemplate catching up with storageClassName needs no StatefulSet",
			old: func() *v1alpha1.MariaDB {
				mdb := storageClassMariaDB("local", "1Gi")
				mdb.Spec.Storage.VolumeClaimTemplate.StorageClassName = ptr.To("local-encrypted")
				return mdb
			}(),
			new: storageClassMariaDB("local", "1Gi"),
			objects: func(*v1alpha1.MariaDB) []client.Object {
				return nil
			},
			wantErr: false,
		},
		{
			name: "Galera class change allowed when the StatefulSet claim template already uses the new class",
			old:  galeraStorageClassMariaDB("local-encrypted"),
			new:  galeraStorageClassMariaDB("local"),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local")}
			},
			wantErr: false,
		},
		{
			name: "Galera class change rejected when the StatefulSet claim template uses another class",
			old:  galeraStorageClassMariaDB("local-encrypted"),
			new:  galeraStorageClassMariaDB("local"),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local-encrypted")}
			},
			wantErr: true,
		},
		{
			name: "size increase without a StatefulSet allowed",
			old:  storageClassMariaDB("local", "1Gi"),
			new:  storageClassMariaDB("local", "2Gi"),
			objects: func(*v1alpha1.MariaDB) []client.Object {
				return nil
			},
			wantErr: false,
		},
		{
			name: "size decrease rejected",
			old:  storageClassMariaDB("local", "2Gi"),
			new:  storageClassMariaDB("local", "1Gi"),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local")}
			},
			wantErr: true,
		},
		{
			name: "other immutable field change still rejected",
			old: func() *v1alpha1.MariaDB {
				mdb := storageClassMariaDB("local", "1Gi")
				mdb.Spec.Replication.GtidDomainID = ptr.To(1)
				return mdb
			}(),
			new: func() *v1alpha1.MariaDB {
				mdb := storageClassMariaDB("local", "1Gi")
				mdb.Spec.Replication.GtidDomainID = ptr.To(5)
				return mdb
			}(),
			objects: func(old *v1alpha1.MariaDB) []client.Object {
				return []client.Object{storageStatefulSet(old, "local")}
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			validator := storageClassValidator(t, tt.objects(tt.old)...)
			_, err := validator.ValidateUpdate(context.Background(), tt.old, tt.new)
			if tt.wantErr && err == nil {
				t.Fatal("expected the update to be rejected")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("expected the update to be allowed, got: %v", err)
			}
		})
	}
}
