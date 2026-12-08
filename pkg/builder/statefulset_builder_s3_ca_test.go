package builder

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var updateGoldenFiles = flag.Bool("update-golden", false, "rewrite the golden files under testdata")

func pitrMariaDB() *mariadbv1alpha1.MariaDB {
	return &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mariadb-pitr",
			Namespace: "test",
		},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas: 3,
			Replication: &mariadbv1alpha1.Replication{
				Enabled: true,
				ReplicationSpec: mariadbv1alpha1.ReplicationSpec{
					Agent: mariadbv1alpha1.Agent{
						Image: "mariadb-operator:test",
						Port:  5555,
					},
					InitContainer: mariadbv1alpha1.InitContainer{
						Image: "mariadb-operator:test",
					},
				},
			},
			UpdateStrategy: mariadbv1alpha1.UpdateStrategy{
				Type: mariadbv1alpha1.ReplicasFirstPrimaryLastUpdateType,
			},
			PointInTimeRecoveryRef: &mariadbv1alpha1.LocalObjectReference{
				Name: "pitr",
			},
		},
	}
}

func pitrWithS3TLS(tls *mariadbv1alpha1.TLSConfig) *mariadbv1alpha1.PointInTimeRecovery {
	return &mariadbv1alpha1.PointInTimeRecovery{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pitr",
			Namespace: "test",
		},
		Spec: mariadbv1alpha1.PointInTimeRecoverySpec{
			PhysicalBackupRef: mariadbv1alpha1.LocalObjectReference{
				Name: "physicalbackup",
			},
			PointInTimeRecoveryStorage: mariadbv1alpha1.PointInTimeRecoveryStorage{
				S3: &mariadbv1alpha1.S3{
					Bucket:   "binlogs",
					Endpoint: "s3.test.svc:8333",
					AccessKeyIdSecretKeyRef: &mariadbv1alpha1.SecretKeySelector{
						LocalObjectReference: mariadbv1alpha1.LocalObjectReference{Name: "s3-credentials"},
						Key:                  "access-key-id",
					},
					SecretAccessKeySecretKeyRef: &mariadbv1alpha1.SecretKeySelector{
						LocalObjectReference: mariadbv1alpha1.LocalObjectReference{Name: "s3-credentials"},
						Key:                  "secret-access-key",
					},
					TLS: tls,
				},
			},
		},
	}
}

func platformRootCA() *mariadbv1alpha1.SecretKeySelector {
	return &mariadbv1alpha1.SecretKeySelector{
		LocalObjectReference: mariadbv1alpha1.LocalObjectReference{Name: "platform-root-ca"},
		Key:                  "ca.crt",
	}
}

func renderPodTemplate(t *testing.T, pitr *mariadbv1alpha1.PointInTimeRecovery) []byte {
	t.Helper()
	builder := newDefaultTestBuilder(t)
	mariadb := pitrMariaDB()
	sts, err := builder.BuildMariadbStatefulSet(mariadb, client.ObjectKeyFromObject(mariadb), nil, pitr)
	if err != nil {
		t.Fatalf("unexpected error building StatefulSet: %v", err)
	}
	rendered, err := json.MarshalIndent(sts.Spec.Template, "", "  ")
	if err != nil {
		t.Fatalf("unexpected error marshalling pod template: %v", err)
	}
	return append(rendered, '\n')
}

func TestMariaDBPodTemplateWithS3TLSAndCAMatchesGolden(t *testing.T) {
	rendered := renderPodTemplate(t, pitrWithS3TLS(&mariadbv1alpha1.TLSConfig{
		Enabled:        true,
		CASecretKeyRef: platformRootCA(),
	}))
	goldenPath := filepath.Join("testdata", "statefulset-pod-template-pitr-s3-tls-ca.json")

	if *updateGoldenFiles {
		if err := os.WriteFile(goldenPath, rendered, 0o644); err != nil {
			t.Fatalf("unexpected error writing golden file: %v", err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("unexpected error reading golden file: %v", err)
	}
	if string(golden) != string(rendered) {
		t.Errorf("pod template differs from %s:\n%s", goldenPath, rendered)
	}
}

func TestMariaDBPodTemplateKeepsS3CAWhenTLSIsDisabled(t *testing.T) {
	withTLS := renderPodTemplate(t, pitrWithS3TLS(&mariadbv1alpha1.TLSConfig{
		Enabled:        true,
		CASecretKeyRef: platformRootCA(),
	}))
	withoutTLS := renderPodTemplate(t, pitrWithS3TLS(&mariadbv1alpha1.TLSConfig{
		Enabled:        false,
		CASecretKeyRef: platformRootCA(),
	}))
	if string(withTLS) != string(withoutTLS) {
		t.Errorf("disabling S3 TLS while keeping the CA changed the pod template:\nwith TLS:\n%s\nwithout TLS:\n%s", withTLS, withoutTLS)
	}
}

func TestMariaDBPodTemplateWithoutS3CAHasNoS3PKI(t *testing.T) {
	for name, tls := range map[string]*mariadbv1alpha1.TLSConfig{
		"no TLS config":      nil,
		"TLS disabled":       {Enabled: false},
		"TLS enabled, no CA": {Enabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			var template struct {
				Spec struct {
					Volumes []struct {
						Name string `json:"name"`
					} `json:"volumes"`
				} `json:"spec"`
			}
			if err := json.Unmarshal(renderPodTemplate(t, pitrWithS3TLS(tls)), &template); err != nil {
				t.Fatalf("unexpected error unmarshalling pod template: %v", err)
			}
			for _, volume := range template.Spec.Volumes {
				if volume.Name == S3PKI {
					t.Errorf("unexpected %s volume", S3PKI)
				}
			}
		})
	}
}
