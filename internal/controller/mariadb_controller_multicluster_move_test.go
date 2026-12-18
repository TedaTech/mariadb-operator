package controller

import (
	"fmt"
	"strconv"
	"time"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	replicationctrl "github.com/mariadb-operator/mariadb-operator/v26/pkg/controller/replication"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/metadata"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/sql"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type generationMove struct {
	name                    string
	currentReplicas         int32
	nextReplicas            int32
	nextStorageClassName    string
	currentGeneration       *mariadbv1alpha1.MariaDB
	currentExternalMariaDB  *mariadbv1alpha1.ExternalMariaDB
	nextGeneration          *mariadbv1alpha1.MariaDB
	nextExternalMariaDB     *mariadbv1alpha1.ExternalMariaDB
	bootstrapPhysicalBackup *mariadbv1alpha1.PhysicalBackup
	writtenRows             int
}

var (
	currentGenerationKey = primaryKey
	nextGenerationKey    = replicaKey
)

var _ = Describe("MariaDB multi-cluster move", Label("multi-cluster-move"), func() {
	for _, move := range []*generationMove{
		{name: "1 to 3", currentReplicas: 1, nextReplicas: 3},
		{name: "3 to 1", currentReplicas: 3, nextReplicas: 1},
		{name: "3 to 3 on another storage class", currentReplicas: 3, nextReplicas: 3, nextStorageClassName: "csi-hostpath-sc"},
		{name: "1 to 1 on another storage class", currentReplicas: 1, nextReplicas: 1, nextStorageClassName: "csi-hostpath-sc"},
	} {
		Describe(move.name, Ordered, func() {
			BeforeAll(move.build)
			AfterAll(move.cleanUp)

			It("should run the current generation", move.runCurrentGeneration)
			It("should back up the current generation with its GTID", move.backUpCurrentGeneration)
			It("should replicate into the next generation while the current one takes writes", move.replicateIntoNextGeneration)
			It("should catch up once the current generation is frozen", move.catchUpFrozenGeneration)
			It("should promote the next generation", move.promoteNextGeneration)
			It("should leave multi-cluster", move.leaveMultiCluster)
			It("should hold every row on every Pod of the next generation", move.expectNoDataLoss)
		})
	}
})

func generationMoveMultiCluster(primary string) mariadbv1alpha1.MultiCluster {
	return mariadbv1alpha1.MultiCluster{
		Enabled: true,
		MultiClusterSpec: mariadbv1alpha1.MultiClusterSpec{
			Primary: primary,
			Members: []mariadbv1alpha1.MultiClusterMember{
				{
					Name: currentGenerationKey.Name,
					ExternalMariaDBRef: mariadbv1alpha1.ObjectReference{
						Name:      currentGenerationKey.Name,
						Namespace: testNamespace,
					},
				},
				{
					Name: nextGenerationKey.Name,
					ExternalMariaDBRef: mariadbv1alpha1.ObjectReference{
						Name:      nextGenerationKey.Name,
						Namespace: testNamespace,
					},
				},
			},
		},
	}
}

func generationIdentityDecorator(replicas int32,
	gtidDomainID, serverStartIndex *int) func(*mariadbv1alpha1.MariaDB) *mariadbv1alpha1.MariaDB {
	return func(mdb *mariadbv1alpha1.MariaDB) *mariadbv1alpha1.MariaDB {
		if replicas > 1 {
			return multiClusterReplicationDecorator(gtidDomainID, serverStartIndex)(mdb)
		}
		mdb.Spec.Replication = &mariadbv1alpha1.Replication{
			ReplicationSpec: mariadbv1alpha1.ReplicationSpec{
				GtidDomainID:       gtidDomainID,
				ServerIDStartIndex: serverStartIndex,
			},
		}
		return mdb
	}
}

func generationStorageClassDecorator(storageClassName string) func(*mariadbv1alpha1.MariaDB) *mariadbv1alpha1.MariaDB {
	return func(mdb *mariadbv1alpha1.MariaDB) *mariadbv1alpha1.MariaDB {
		mdb.Spec.Storage.StorageClassName = storageClassName
		return mdb
	}
}

func generationExternalMariaDB(mdb *mariadbv1alpha1.MariaDB) *mariadbv1alpha1.ExternalMariaDB {
	host := statefulset.ServiceFQDN(metav1.ObjectMeta{Name: mdb.PrimaryServiceKey().Name, Namespace: mdb.Namespace})
	if !mdb.IsHAEnabled() {
		host = statefulset.PodFQDNWithService(mdb.ObjectMeta, 0, mdb.InternalServiceKey().Name)
	}
	return buildMultiClusterExternalMariadb(types.NamespacedName{Name: mdb.Name, Namespace: mdb.Namespace}, host)
}

func (m *generationMove) build() {
	m.writtenRows = 0
	backupKey := types.NamespacedName{
		Name:      fmt.Sprintf("generation-move-%d-%d-%s", m.currentReplicas, m.nextReplicas, m.nextStorageClassName),
		Namespace: testNamespace,
	}
	if m.nextStorageClassName == "" {
		backupKey.Name = fmt.Sprintf("generation-move-%d-%d", m.currentReplicas, m.nextReplicas)
	}
	m.bootstrapPhysicalBackup = buildPhysicalBackupWithS3Storage(currentGenerationKey, multiClusterBucket, backupKey.Name)(backupKey)

	currentDecorators := []func(*mariadbv1alpha1.MariaDB) *mariadbv1alpha1.MariaDB{}
	if m.currentReplicas > 1 {
		currentDecorators = append(currentDecorators,
			generationIdentityDecorator(m.currentReplicas, primaryGtidDomainId, primaryServerStartIndex))
	}
	m.currentGeneration = applyDecoratorChain(
		multiClusterMariaDBBuilder(primaryMariaDBAddr, m.currentReplicas, generationMoveMultiCluster(currentGenerationKey.Name)),
		currentDecorators...,
	)(currentGenerationKey)

	m.nextGeneration = applyDecoratorChain(
		multiClusterMariaDBBuilder(replicaMariaDBAddr, m.nextReplicas, generationMoveMultiCluster(currentGenerationKey.Name)),
		generationIdentityDecorator(m.nextReplicas, replicaGtidDomainId, replicaServerStartIndex),
		generationStorageClassDecorator(m.nextStorageClassName),
		mariadbBootstrapFromDecorator(&mariadbv1alpha1.BootstrapFrom{
			BackupRef: &mariadbv1alpha1.TypedLocalObjectReference{
				Name: backupKey.Name,
				Kind: mariadbv1alpha1.PhysicalBackupKind,
			},
			BackupContentType: mariadbv1alpha1.BackupContentTypePhysical,
		}),
	)(nextGenerationKey)

	m.currentExternalMariaDB = generationExternalMariaDB(m.currentGeneration)
	m.nextExternalMariaDB = generationExternalMariaDB(m.nextGeneration)
}

func (m *generationMove) cleanUp() {
	deleteMariadb(nextGenerationKey, true)
	deleteExternalMariadb(nextGenerationKey)
	deletePhysicalBackup(client.ObjectKeyFromObject(m.bootstrapPhysicalBackup), true)
	deleteMariadb(currentGenerationKey, true)
	deleteExternalMariadb(currentGenerationKey)
}

func (m *generationMove) runCurrentGeneration() {
	By("Creating the current generation")
	Expect(k8sClient.Create(testCtx, m.currentGeneration)).To(Succeed())
	expectMariadbFn(testCtx, k8sClient, currentGenerationKey, func(mdb *mariadbv1alpha1.MariaDB) bool {
		return mdb.IsReady()
	})

	By("Creating the ExternalMariaDB of the current generation")
	Expect(k8sClient.Create(testCtx, m.currentExternalMariaDB)).To(Succeed())
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, currentGenerationKey, m.currentExternalMariaDB)).To(Succeed())
		g.Expect(m.currentExternalMariaDB.IsReady()).To(BeTrue())
	}, testTimeout, testInterval).Should(Succeed())

	By("Writing rows in the current generation")
	m.executeInCurrentPrimary(`CREATE DATABASE IF NOT EXISTS generation_move;`)
	m.executeInCurrentPrimary(`CREATE TABLE IF NOT EXISTS generation_move.writes (id INT PRIMARY KEY AUTO_INCREMENT, payload VARCHAR(100));`)
	m.writeRows(10)
}

func (m *generationMove) backUpCurrentGeneration() {
	By("Creating the PhysicalBackup of the current generation")
	Expect(k8sClient.Create(testCtx, m.bootstrapPhysicalBackup)).To(Succeed())

	By("Expecting the PhysicalBackup to record its GTID")
	backupKey := client.ObjectKeyFromObject(m.bootstrapPhysicalBackup)
	var completedAt time.Time
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, backupKey, m.bootstrapPhysicalBackup)).To(Succeed())
		g.Expect(m.bootstrapPhysicalBackup.IsComplete()).To(BeTrue())
		complete := meta.FindStatusCondition(m.bootstrapPhysicalBackup.Status.Conditions, mariadbv1alpha1.ConditionTypeComplete)
		g.Expect(complete).NotTo(BeNil())
		g.Expect(m.bootstrapPhysicalBackup.Annotations).To(HaveKey(metadata.LastGtidAnnotation))
		completedAt = complete.LastTransitionTime.Time
	}, testHighTimeout, testInterval).Should(Succeed())

	By("Waiting for the next generation to be created after the PhysicalBackup completed")
	Eventually(func() bool {
		return time.Now().After(completedAt.Add(time.Second))
	}, testTimeout, testInterval).Should(BeTrue())
}

func (m *generationMove) replicateIntoNextGeneration() {
	By("Creating the next generation")
	Expect(k8sClient.Create(testCtx, m.nextGeneration)).To(Succeed())

	By("Writing in the current generation while the next one is restored")
	m.writeRows(10)

	expectMariadbFn(testCtx, k8sClient, nextGenerationKey, func(mdb *mariadbv1alpha1.MariaDB) bool {
		return mdb.IsReady()
	})
	Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())

	By("Creating the ExternalMariaDB of the next generation")
	Expect(k8sClient.Create(testCtx, m.nextExternalMariaDB)).To(Succeed())
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextExternalMariaDB)).To(Succeed())
		g.Expect(m.nextExternalMariaDB.IsReady()).To(BeTrue())
	}, testTimeout, testInterval).Should(Succeed())

	By("Expecting the next generation to replicate from the current one")
	nextPrimaryClient := m.nextPrimaryClient()
	defer nextPrimaryClient.Close()
	testReplicationRunning(*nextPrimaryClient, ptr.To(replicationctrl.MultiClusterReplicaConnectionName))

	By("Writing in the current generation while the next one catches up")
	m.writeRows(10)
}

func (m *generationMove) catchUpFrozenGeneration() {
	By("Freezing the current generation")
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, currentGenerationKey, m.currentGeneration)).To(Succeed())
		m.currentGeneration.Spec.Maintenance = &mariadbv1alpha1.MariaDBMaintenance{Enabled: true, ReadOnly: true}
		g.Expect(k8sClient.Update(testCtx, m.currentGeneration)).To(Succeed())
	}, testTimeout, testInterval).Should(Succeed())

	By("Expecting the next generation to catch up")
	currentChecksum := m.checksum(m.currentGeneration, *m.currentGeneration.Status.CurrentPrimaryPodIndex)
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())
		g.Expect(m.tryChecksum(m.nextGeneration, *m.nextGeneration.Status.CurrentPrimaryPodIndex)).To(Equal(currentChecksum))
	}, testHighTimeout, testInterval).Should(Succeed())
}

func (m *generationMove) promoteNextGeneration() {
	By("Promoting the next generation")
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())
		m.nextGeneration.Spec.MultiCluster.Primary = nextGenerationKey.Name
		g.Expect(k8sClient.Update(testCtx, m.nextGeneration)).To(Succeed())
	}, testTimeout, testInterval).Should(Succeed())

	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())
		g.Expect(m.nextGeneration.Status.CurrentMultiClusterPrimary).To(HaveValue(Equal(nextGenerationKey.Name)))
	}, testHighTimeout, testInterval).Should(Succeed())

	By("Expecting no replication from the current generation")
	nextPrimaryClient := m.nextPrimaryClient()
	defer nextPrimaryClient.Close()
	Eventually(func(g Gomega) {
		_, err := nextPrimaryClient.ReplicaStatus(testCtx, testLogger,
			sql.WithConnectionName(replicationctrl.MultiClusterReplicaConnectionName))
		g.Expect(err).To(HaveOccurred())
	}, testTimeout, testInterval).Should(Succeed())
}

func (m *generationMove) leaveMultiCluster() {
	By("Removing multi-cluster from the next generation")
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())
		m.nextGeneration.Spec.MultiCluster = nil
		g.Expect(k8sClient.Update(testCtx, m.nextGeneration)).To(Succeed())
	}, testTimeout, testInterval).Should(Succeed())

	By("Expecting the next generation to report no multi-cluster state")
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())
		g.Expect(m.nextGeneration.Status.CurrentMultiClusterPrimary).To(BeNil())
		g.Expect(m.nextGeneration.IsReady()).To(BeTrue())
		if !m.nextGeneration.IsReplicationEnabled() {
			g.Expect(m.nextGeneration.Status.Replication).To(BeNil())
		}
	}, testHighTimeout, testInterval).Should(Succeed())
}

func (m *generationMove) expectNoDataLoss() {
	Expect(k8sClient.Get(testCtx, currentGenerationKey, m.currentGeneration)).To(Succeed())
	currentChecksum := m.checksum(m.currentGeneration, *m.currentGeneration.Status.CurrentPrimaryPodIndex)

	By("Comparing the checksum of every Pod of the next generation with the current generation")
	for podIndex := 0; podIndex < int(m.nextReplicas); podIndex++ {
		Eventually(func(g Gomega) {
			g.Expect(m.tryChecksum(m.nextGeneration, podIndex)).To(Equal(currentChecksum))
			g.Expect(m.tryRowCount(m.nextGeneration, podIndex)).To(Equal(m.writtenRows))
		}, testHighTimeout, testInterval).Should(Succeed(), "Pod index %d", podIndex)
	}

	By("Writing in the next generation after the move")
	Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())
	nextPrimaryPodIndex := *m.nextGeneration.Status.CurrentPrimaryPodIndex
	executeSqlInPodByIndex(m.nextGeneration, nextPrimaryPodIndex,
		`INSERT INTO generation_move.writes (payload) VALUES ('after the move');`)
	nextChecksum := m.checksum(m.nextGeneration, nextPrimaryPodIndex)
	for podIndex := 0; podIndex < int(m.nextReplicas); podIndex++ {
		Eventually(func(g Gomega) {
			g.Expect(m.tryChecksum(m.nextGeneration, podIndex)).To(Equal(nextChecksum))
			g.Expect(m.tryRowCount(m.nextGeneration, podIndex)).To(Equal(m.writtenRows + 1))
		}, testHighTimeout, testInterval).Should(Succeed(), "Pod index %d", podIndex)
	}
}

func (m *generationMove) executeInCurrentPrimary(query string) {
	Expect(k8sClient.Get(testCtx, currentGenerationKey, m.currentGeneration)).To(Succeed())
	Expect(m.currentGeneration.Status.CurrentPrimaryPodIndex).NotTo(BeNil())
	executeSqlInPodByIndex(m.currentGeneration, *m.currentGeneration.Status.CurrentPrimaryPodIndex, query)
}

func (m *generationMove) writeRows(count int) {
	for i := 0; i < count; i++ {
		m.writtenRows++
		m.executeInCurrentPrimary(fmt.Sprintf(`INSERT INTO generation_move.writes (payload) VALUES ('row %d');`, m.writtenRows))
	}
}

func (m *generationMove) nextPrimaryClient() *sql.Client {
	Expect(k8sClient.Get(testCtx, nextGenerationKey, m.nextGeneration)).To(Succeed())
	Expect(m.nextGeneration.Status.CurrentPrimaryPodIndex).NotTo(BeNil())
	client, err := sql.NewInternalClientWithPodIndex(testCtx, m.nextGeneration, testRefResolver,
		*m.nextGeneration.Status.CurrentPrimaryPodIndex)
	Expect(err).NotTo(HaveOccurred())
	return client
}

func (m *generationMove) checksum(mdb *mariadbv1alpha1.MariaDB, podIndex int) string {
	checksum, err := m.tryChecksum(mdb, podIndex)
	Expect(err).NotTo(HaveOccurred())
	return checksum
}

func (m *generationMove) tryChecksum(mdb *mariadbv1alpha1.MariaDB, podIndex int) (string, error) {
	row, err := m.queryPod(mdb, podIndex, `CHECKSUM TABLE generation_move.writes;`)
	if err != nil {
		return "", err
	}
	return row["Checksum"], nil
}

func (m *generationMove) tryRowCount(mdb *mariadbv1alpha1.MariaDB, podIndex int) (int, error) {
	row, err := m.queryPod(mdb, podIndex, `SELECT COUNT(*) AS row_count FROM generation_move.writes;`)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(row["row_count"])
}

func (m *generationMove) queryPod(mdb *mariadbv1alpha1.MariaDB, podIndex int, query string) (map[string]string, error) {
	client, err := sql.NewInternalClientWithPodIndex(testCtx, mdb, testRefResolver, podIndex)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	return client.QueryColumnMap(testCtx, query)
}
