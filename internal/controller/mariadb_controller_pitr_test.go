package controller

import (
	"fmt"
	"math/rand/v2"
	"slices"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/metadata"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

var _ = Describe("MariaDB PITR with Replication", Ordered, func() {
	var (
		// Used for MariaDB, PITR, PhysicalBackup
		key = types.NamespacedName{
			Name:      "mariadb-repl",
			Namespace: testNamespace,
		}
		mdb *mariadbv1alpha1.MariaDB
	)

	Context("With S3 Storage", func() {
		var (
			bucket               = "test-pitr"
			physicalBackupPrefix = "mariadb"
			pitrPrefix           = fmt.Sprintf("mariadb-%d", rand.Int())

			pitr           = buildTestPitr(key, key, withTestPitrS3Storage(bucket, pitrPrefix))
			physicalBackup = buildPhysicalBackupWithS3Storage(key, bucket, physicalBackupPrefix)(key)
		)

		BeforeAll(func() {
			mdb = buildTestMariaDBWithRepl(key)
			applyMariadbTestConfig(mdb)
			mdb.Spec.PointInTimeRecoveryRef = &mariadbv1alpha1.LocalObjectReference{
				Name: pitr.Name,
			}

			By("Creating MariaDB with replication")
			Expect(k8sClient.Create(testCtx, mdb)).To(Succeed())

			By("Creating Physical Backup")
			Expect(k8sClient.Create(testCtx, physicalBackup)).To(Succeed())

			By("Creating PointInTimeRecovery")
			Expect(k8sClient.Create(testCtx, pitr)).To(Succeed())

			DeferCleanup(func() {
				deleteMariadb(key, false)
				deletePhysicalBackup(key, false)
				deletePitr(key)
			})
		})

		It("should reconcile MariaDB", func() {
			By("Expecting MariaDB to be ready eventually")
			expectMariadbReady(testCtx, k8sClient, key)

			By("Expecting PhysicalBackup to be ready")
			expectPhysicalBackupReady(physicalBackup)
		})
	})

	Context("With ABS Storage", func() {
		var (
			bucket               = "test-pitr"
			physicalBackupPrefix = "mariadb"
			pitrPrefix           = fmt.Sprintf("mariadb-%d", rand.Int())

			pitr           = buildTestPitr(key, key, withTestPitrABSStorage(bucket, pitrPrefix))
			physicalBackup = buildPhysicalBackupWithABSStorage(key, bucket, physicalBackupPrefix)(key)
		)

		BeforeAll(func() {
			mdb = buildTestMariaDBWithRepl(key)
			applyMariadbTestConfig(mdb)
			mdb.Spec.PointInTimeRecoveryRef = &mariadbv1alpha1.LocalObjectReference{
				Name: pitr.Name,
			}

			By("Creating MariaDB with replication")
			Expect(k8sClient.Create(testCtx, mdb)).To(Succeed())

			By("Creating Physical Backup")
			Expect(k8sClient.Create(testCtx, physicalBackup)).To(Succeed())

			By("Creating PointInTimeRecovery")
			Expect(k8sClient.Create(testCtx, pitr)).To(Succeed())

			DeferCleanup(func() {
				deleteMariadb(key, false)
				deletePhysicalBackup(key, false)
				deletePitr(key)
			})
		})

		It("should reconcile MariaDB", func() {
			By("Expecting MariaDB to be ready eventually")
			expectMariadbReady(testCtx, k8sClient, key)

			By("Expecting PhysicalBackup to be ready")
			expectPhysicalBackupReady(physicalBackup)
		})
	})
})

var _ = Describe("MariaDB PITR standalone", Label("basic"), Ordered, func() {
	var (
		key = types.NamespacedName{
			Name:      "mariadb-standalone-pitr",
			Namespace: testNamespace,
		}
		bucket         = "test-pitr"
		pitrPrefix     = fmt.Sprintf("mariadb-standalone-%d", rand.Int())
		pitr           = buildTestPitr(key, key, withTestPitrS3Storage(bucket, pitrPrefix))
		physicalBackup = buildPhysicalBackupWithS3Storage(key, bucket, "mariadb-standalone")(key)
	)

	BeforeAll(func() {
		mdb := &mariadbv1alpha1.MariaDB{
			ObjectMeta: metav1.ObjectMeta{
				Name:      key.Name,
				Namespace: key.Namespace,
			},
			Spec: mariadbv1alpha1.MariaDBSpec{
				RootPasswordSecretKeyRef: mariadbv1alpha1.GeneratedSecretKeyRef{
					SecretKeySelector: mariadbv1alpha1.SecretKeySelector{
						LocalObjectReference: mariadbv1alpha1.LocalObjectReference{
							Name: testPwdKey.Name,
						},
						Key: testPwdSecretKey,
					},
				},
				Replicas: 1,
				Storage: mariadbv1alpha1.Storage{
					Size: ptr.To(resource.MustParse("300Mi")),
				},
				PointInTimeRecoveryRef: &mariadbv1alpha1.LocalObjectReference{
					Name: pitr.Name,
				},
			},
		}
		applyMariadbTestConfig(mdb)

		By("Creating a standalone MariaDB")
		Expect(k8sClient.Create(testCtx, mdb)).To(Succeed())

		By("Creating Physical Backup")
		Expect(k8sClient.Create(testCtx, physicalBackup)).To(Succeed())

		By("Creating PointInTimeRecovery")
		Expect(k8sClient.Create(testCtx, pitr)).To(Succeed())

		DeferCleanup(func() {
			deleteMariadb(key, false)
			deletePhysicalBackup(key, false)
			deletePitr(key)
		})
	})

	It("should archive binary logs without enabling replication", func() {
		expectMariadbReady(testCtx, k8sClient, key)

		var mdb mariadbv1alpha1.MariaDB
		Expect(k8sClient.Get(testCtx, key, &mdb)).To(Succeed())
		Expect(mdb.IsReplicationEnabled()).To(BeFalse())

		By("Expecting the agent to archive binary logs")
		var sts appsv1.StatefulSet
		Expect(k8sClient.Get(testCtx, key, &sts)).To(Succeed())
		agent := sts.Spec.Template.Spec.Containers[slices.IndexFunc(sts.Spec.Template.Spec.Containers,
			func(c corev1.Container) bool { return c.Name == builder.AgentContainerName })]
		Expect(agent.Args).To(ContainElement("--binary-log-archival"))

		expectPhysicalBackupReady(physicalBackup)

		By("Expecting the PhysicalBackup to record the binary log GTID")
		Eventually(func(g Gomega) {
			var backup mariadbv1alpha1.PhysicalBackup
			g.Expect(k8sClient.Get(testCtx, key, &backup)).To(Succeed())
			g.Expect(backup.Annotations).To(HaveKey(metadata.LastGtidAnnotation))
		}, testTimeout, testInterval).Should(Succeed())
	})
})

// =========================

type testPitrOption func(*mariadbv1alpha1.PointInTimeRecovery)

func withTestPitrS3Storage(bucket, prefix string) testPitrOption {
	return func(p *mariadbv1alpha1.PointInTimeRecovery) {
		p.Spec.PointInTimeRecoveryStorage = mariadbv1alpha1.PointInTimeRecoveryStorage{
			S3: getS3Storage(bucket, prefix),
		}
	}
}

func withTestPitrABSStorage(containerName, prefix string) testPitrOption {
	return func(p *mariadbv1alpha1.PointInTimeRecovery) {
		p.Spec.PointInTimeRecoveryStorage = mariadbv1alpha1.PointInTimeRecoveryStorage{
			AzureBlob: getABSStorage(containerName, prefix),
		}
	}
}

func buildTestPitr(pitrKey, physicalBackupKey types.NamespacedName, opts ...testPitrOption) *mariadbv1alpha1.PointInTimeRecovery {
	p := &mariadbv1alpha1.PointInTimeRecovery{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pitrKey.Name,
			Namespace: pitrKey.Namespace,
		},
		Spec: mariadbv1alpha1.PointInTimeRecoverySpec{
			PhysicalBackupRef: mariadbv1alpha1.LocalObjectReference{
				Name: physicalBackupKey.Name,
			},
		},
	}

	for _, opt := range opts {
		opt(p)
	}

	return p
}
