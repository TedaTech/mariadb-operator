package controller

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	condition "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	replicationresources "github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestEmptyReplicaBlockedInInitIsRestored(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mdb := &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb-repl", Namespace: "default"},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas: 3,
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
	condition.SetReplicationConfigured(&mdb.Status)
	blockedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb-repl-2", Namespace: "default"},
		Status: corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name:  builder.InitContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 1,
					Message:  replicationresources.EmptyDatadirTerminationMessage,
				}},
			}},
		},
	}
	r := &MariaDBReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(blockedPod).Build()}

	needsRestore, err := r.replicaNeedsBackupRestore(testCtx, mdb, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !needsRestore {
		t.Error("expected a replica blocked in init on an empty datadir to be restored, without reaching its SQL")
	}
}
