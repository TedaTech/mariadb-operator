package builder

import (
	"reflect"
	"slices"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func standaloneMariaDB(pitrRef *mariadbv1alpha1.LocalObjectReference) *mariadbv1alpha1.MariaDB {
	mariadb := &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mariadb-standalone",
			Namespace: "test",
		},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas:               1,
			PointInTimeRecoveryRef: pitrRef,
			UpdateStrategy: mariadbv1alpha1.UpdateStrategy{
				Type: mariadbv1alpha1.ReplicasFirstPrimaryLastUpdateType,
			},
		},
	}
	if pitrRef != nil {
		mariadb.Spec.Replication = &mariadbv1alpha1.Replication{
			ReplicationSpec: mariadbv1alpha1.ReplicationSpec{
				Agent: mariadbv1alpha1.Agent{
					Image:          "mariadb-operator:test",
					Port:           5555,
					ProbePort:      5566,
					KubernetesAuth: &mariadbv1alpha1.KubernetesAuth{Enabled: true},
				},
			},
		}
	}
	return mariadb
}

func buildStandalonePodSpec(t *testing.T, mariadb *mariadbv1alpha1.MariaDB,
	pitr *mariadbv1alpha1.PointInTimeRecovery) corev1.PodSpec {
	t.Helper()
	sts, err := newDefaultTestBuilder(t).BuildMariadbStatefulSet(mariadb, client.ObjectKeyFromObject(mariadb), nil, pitr)
	if err != nil {
		t.Fatalf("unexpected error building StatefulSet: %v", err)
	}
	return sts.Spec.Template.Spec
}

func containerNamed(containers []corev1.Container, name string) *corev1.Container {
	for i := range containers {
		if containers[i].Name == name {
			return &containers[i]
		}
	}
	return nil
}

func TestStandaloneWithPointInTimeRecoveryRunsTheArchivingAgent(t *testing.T) {
	standalone := buildStandalonePodSpec(t, standaloneMariaDB(nil), nil)
	podSpec := buildStandalonePodSpec(t, standaloneMariaDB(&mariadbv1alpha1.LocalObjectReference{Name: "pitr"}),
		pitrWithS3TLS(nil))

	agent := containerNamed(podSpec.Containers, AgentContainerName)
	if agent == nil {
		t.Fatalf("expected the %q container, got %v", AgentContainerName, podSpec.Containers)
	}
	for _, arg := range []string{"agent", "replication", "--binary-log-archival", "--config-dir=" + ConfigMountPath, "--kubernetes-auth"} {
		if !slices.Contains(agent.Args, arg) {
			t.Errorf("expected agent arg %q, got %v", arg, agent.Args)
		}
	}
	if containerNamed(podSpec.InitContainers, InitContainerName) != nil {
		t.Errorf("a standalone must not run the replication init container, got %v", podSpec.InitContainers)
	}
	if !slices.ContainsFunc(podSpec.Volumes, func(v corev1.Volume) bool { return v.Name == ServiceAccountVolume }) {
		t.Errorf("expected the %q volume for the agent's Kubernetes client, got %v", ServiceAccountVolume, podSpec.Volumes)
	}

	mariadb := containerNamed(podSpec.Containers, MariadbContainerName)
	standaloneMariadb := containerNamed(standalone.Containers, MariadbContainerName)
	for name, probes := range map[string][2]*corev1.Probe{
		"startup":   {mariadb.StartupProbe, standaloneMariadb.StartupProbe},
		"liveness":  {mariadb.LivenessProbe, standaloneMariadb.LivenessProbe},
		"readiness": {mariadb.ReadinessProbe, standaloneMariadb.ReadinessProbe},
	} {
		if !reflect.DeepEqual(probes[0], probes[1]) {
			t.Errorf("the %s probe of the mariadb container must stay the standalone one:\n got %+v\nwant %+v", name, probes[0], probes[1])
		}
	}
}

func TestStandaloneWithoutPointInTimeRecoveryHasNoAgent(t *testing.T) {
	podSpec := buildStandalonePodSpec(t, standaloneMariaDB(nil), nil)
	if containerNamed(podSpec.Containers, AgentContainerName) != nil {
		t.Errorf("a standalone without point-in-time recovery must not run the agent, got %v", podSpec.Containers)
	}
	if slices.ContainsFunc(podSpec.Volumes, func(v corev1.Volume) bool { return v.Name == ServiceAccountVolume }) {
		t.Errorf("a standalone without point-in-time recovery must not mount %q", ServiceAccountVolume)
	}
}
