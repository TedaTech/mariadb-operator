package configmap

import (
	"context"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestReconcilePatchesOnlyChangedData(t *testing.T) {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(mariadbv1alpha1.AddToScheme(scheme))

	owner := &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "default", UID: "uid"},
	}
	key := types.NamespacedName{Name: "mariadb-config", Namespace: "default"}

	tests := []struct {
		name        string
		liveData    map[string]string
		desiredData map[string]string
		wantPatches int
	}{
		{
			name:        "unchanged data",
			liveData:    map[string]string{"0-default.cnf": "[mariadb]\n"},
			desiredData: map[string]string{"0-default.cnf": "[mariadb]\n"},
			wantPatches: 0,
		},
		{
			name:        "changed data",
			liveData:    map[string]string{"0-default.cnf": "[mariadb]\n"},
			desiredData: map[string]string{"0-default.cnf": "[mariadb]\nskip-name-resolve\n"},
			wantPatches: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			live := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
				Data:       tt.liveData,
			}
			patches := 0
			k8sClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(live).
				WithInterceptorFuncs(interceptor.Funcs{
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						patches++
						return c.Patch(ctx, obj, patch, opts...)
					},
				}).
				Build()
			r := NewConfigMapReconciler(k8sClient, builder.NewBuilder(scheme, nil, nil))

			if err := r.Reconcile(context.Background(), &ReconcileRequest{
				Owner: owner,
				Key:   key,
				Data:  tt.desiredData,
			}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if patches != tt.wantPatches {
				t.Errorf("expected %d patches, got %d", tt.wantPatches, patches)
			}

			var got corev1.ConfigMap
			if err := k8sClient.Get(context.Background(), key, &got); err != nil {
				t.Fatalf("unexpected error getting ConfigMap: %v", err)
			}
			if got.Data["0-default.cnf"] != tt.desiredData["0-default.cnf"] {
				t.Errorf("expected data %q, got %q", tt.desiredData["0-default.cnf"], got.Data["0-default.cnf"])
			}
		})
	}
}
