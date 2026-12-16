package controller

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/discovery"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/environment"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	operatorImageV1 = "ghcr.io/tedatech/mariadb-operator:26.10.2-teda.12"
	operatorImageV2 = "ghcr.io/tedatech/mariadb-operator:26.10.2-teda.13"
)

func standalonePitrMariaDB(t *testing.T, operatorImage string) *mariadbv1alpha1.MariaDB {
	t.Helper()
	mdb := &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "test"},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Image:                  "mariadb:11.8.5",
			Replicas:               1,
			PointInTimeRecoveryRef: &mariadbv1alpha1.LocalObjectReference{Name: "pitr"},
			UpdateStrategy: mariadbv1alpha1.UpdateStrategy{
				Type:                mariadbv1alpha1.ReplicasFirstPrimaryLastUpdateType,
				AutoUpdateDataPlane: ptr.To(true),
			},
		},
	}
	setStandaloneDefaults(t, mdb, operatorImage)
	return mdb
}

func setStandaloneDefaults(t *testing.T, mdb *mariadbv1alpha1.MariaDB, operatorImage string) {
	t.Helper()
	if err := mdb.SetDefaults(&environment.OperatorEnv{MariadbOperatorImage: operatorImage}); err != nil {
		t.Fatalf("unexpected error setting defaults: %v", err)
	}
}

func buildStandaloneStatefulSet(t *testing.T, mdb *mariadbv1alpha1.MariaDB) *appsv1.StatefulSet {
	t.Helper()
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(mariadbv1alpha1.AddToScheme(scheme))
	disc, err := discovery.NewFakeDiscovery()
	if err != nil {
		t.Fatal(err)
	}
	pitr := &mariadbv1alpha1.PointInTimeRecovery{
		ObjectMeta: metav1.ObjectMeta{Name: "pitr", Namespace: "test"},
		Spec: mariadbv1alpha1.PointInTimeRecoverySpec{
			PointInTimeRecoveryStorage: mariadbv1alpha1.PointInTimeRecoveryStorage{
				S3: &mariadbv1alpha1.S3{Bucket: "binlogs", Endpoint: "s3.test.svc:8333"},
			},
		},
	}
	sts, err := builder.NewBuilder(scheme, fakeMetricsEnv, disc).
		BuildMariadbStatefulSet(mdb, client.ObjectKeyFromObject(mdb), nil, pitr)
	if err != nil {
		t.Fatalf("unexpected error building StatefulSet: %v", err)
	}
	return sts
}

// asPersisted adds the defaults the API server fills in, which the builder leaves unset.
func asPersisted(sts *appsv1.StatefulSet) *appsv1.StatefulSet {
	persisted := sts.DeepCopy()
	spec := &persisted.Spec.Template.Spec
	spec.RestartPolicy = corev1.RestartPolicyAlways
	spec.DNSPolicy = corev1.DNSClusterFirst
	spec.SchedulerName = corev1.DefaultSchedulerName
	for i := range spec.Containers {
		spec.Containers[i].TerminationMessagePath = corev1.TerminationMessagePathDefault
		spec.Containers[i].TerminationMessagePolicy = corev1.TerminationMessageReadFile
		if spec.Containers[i].ImagePullPolicy == "" {
			spec.Containers[i].ImagePullPolicy = corev1.PullIfNotPresent
		}
	}
	return persisted
}

func containerImage(t *testing.T, sts *appsv1.StatefulSet, name string) string {
	t.Helper()
	for _, c := range sts.Spec.Template.Spec.Containers {
		if c.Name == name {
			return c.Image
		}
	}
	t.Fatalf("container %q not found", name)
	return ""
}

func TestStandaloneAgentImageBumpAloneNeverRollsThePod(t *testing.T) {
	mdb := standalonePitrMariaDB(t, operatorImageV1)
	existing := asPersisted(buildStandaloneStatefulSet(t, mdb))

	setStandaloneDefaults(t, mdb, operatorImageV2)
	if mdb.Spec.Replication.Agent.Image != operatorImageV2 {
		t.Fatalf("autoUpdateDataPlane must bump the agent image in the spec, got %q", mdb.Spec.Replication.Agent.Image)
	}
	desired := holdBackStandaloneAgentImage(buildStandaloneStatefulSet(t, mdb), existing)

	if got := containerImage(t, desired, builder.AgentContainerName); got != operatorImageV1 {
		t.Errorf("an agent-only change must keep the running agent image %q, got %q", operatorImageV1, got)
	}
	if !equality.Semantic.DeepDerivative(desired.Spec.Template, existing.Spec.Template) {
		t.Errorf("an agent-only change must leave the Pod template unchanged")
	}
}

func TestStandaloneAgentImageBumpRidesAlongWithTheServerImageBump(t *testing.T) {
	mdb := standalonePitrMariaDB(t, operatorImageV1)
	existing := asPersisted(buildStandaloneStatefulSet(t, mdb))

	mdb.Spec.Image = "mariadb:11.8.6"
	setStandaloneDefaults(t, mdb, operatorImageV2)
	desired := holdBackStandaloneAgentImage(buildStandaloneStatefulSet(t, mdb), existing)

	if got := containerImage(t, desired, builder.MariadbContainerName); got != "mariadb:11.8.6" {
		t.Errorf("expected the new server image, got %q", got)
	}
	if got := containerImage(t, desired, builder.AgentContainerName); got != operatorImageV2 {
		t.Errorf("the agent image must change in the same template change as the server image, got %q", got)
	}
}

func TestStandaloneAgentAddedWithItsSpecImage(t *testing.T) {
	mdb := standalonePitrMariaDB(t, operatorImageV1)
	existing := asPersisted(buildStandaloneStatefulSet(t, mdb))
	containers := existing.Spec.Template.Spec.Containers[:0]
	for _, c := range existing.Spec.Template.Spec.Containers {
		if c.Name != builder.AgentContainerName {
			containers = append(containers, c)
		}
	}
	existing.Spec.Template.Spec.Containers = containers

	setStandaloneDefaults(t, mdb, operatorImageV2)
	desired := holdBackStandaloneAgentImage(buildStandaloneStatefulSet(t, mdb), existing)

	if got := containerImage(t, desired, builder.AgentContainerName); got != operatorImageV2 {
		t.Errorf("a newly added agent must use its spec image, got %q", got)
	}
}
