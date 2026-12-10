package init

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/controller/replication"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/environment"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/filemanager"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/log"
	replicationresources "github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	replicationConfigFile = "0-replication.cnf"
	systemSchemaDir       = "mysql"
)

var errEmptyReplicaDatadir = errors.New(replicationresources.EmptyDatadirTerminationMessage)

var replicationCommand = &cobra.Command{
	Use:   "replication",
	Short: "Replication.",
	Long:  "Init replication instances.",
	Run: func(cmd *cobra.Command, args []string) {
		if err := log.SetupLoggerWithCommand(cmd); err != nil {
			fmt.Printf("error setting up logger: %v\n", err)
			os.Exit(1)
		}
		logger.Info("Starting replication init")

		ctx, cancel := newContext()
		defer cancel()

		env, err := environment.GetPodEnv(ctx)
		if err != nil {
			logger.Error(err, "Error getting environment variables")
			os.Exit(1)
		}
		fileManager, err := filemanager.NewFileManager(configDir, stateDir)
		if err != nil {
			logger.Error(err, "Error creating file manager")
			os.Exit(1)
		}
		k8sClient, err := getK8sClient()
		if err != nil {
			logger.Error(err, "Error getting Kubernetes client")
			os.Exit(1)
		}
		podIndex, err := statefulset.PodIndex(env.PodName)
		if err != nil {
			logger.Error(err, "error getting index from Pod", "pod", env.PodName)
			os.Exit(1)
		}

		key := types.NamespacedName{
			Name:      env.MariadbName,
			Namespace: env.PodNamespace,
		}
		var mdb mariadbv1alpha1.MariaDB
		if err := k8sClient.Get(ctx, key, &mdb); err != nil {
			logger.Error(err, "Error getting MariaDB")
			if err := createReplicationConfig(env, fileManager, false); err != nil {
				logger.Error(err, "error creating replication configuration")
				os.Exit(1)
			}
			os.Exit(0)
		}

		if err := createReplicationConfig(env, fileManager, isReplica(&mdb, *podIndex)); err != nil {
			logger.Error(err, "error creating replication configuration")
			os.Exit(1)
		}

		if err := waitForReplicaRecovery(ctx, env, &mdb, k8sClient); err != nil {
			logger.Error(err, "error waiting for replica recovery")
			os.Exit(1)
		}
		if err := ensureReplicaDatadirRestored(&mdb, *podIndex, fileManager); err != nil {
			logger.Error(err, "error checking replica datadir")
			if errors.Is(err, errEmptyReplicaDatadir) {
				if err := os.WriteFile(corev1.TerminationMessagePathDefault, []byte(err.Error()), 0644); err != nil {
					logger.Error(err, "error writing termination message")
				}
			}
			os.Exit(1)
		}
		if err := cleanupReplicaState(fileManager, &mdb, *podIndex); err != nil {
			logger.Error(err, "error cleaning up replica state")
			os.Exit(1)
		}
		logger.Info("Replication init done")
	},
}

func isReplica(mdb *mariadbv1alpha1.MariaDB, podIndex int) bool {
	return mdb.Status.CurrentPrimaryPodIndex != nil && *mdb.Status.CurrentPrimaryPodIndex != podIndex
}

func createReplicationConfig(env *environment.PodEnvironment, fileManager *filemanager.FileManager, isReplica bool) error {
	replConfig, err := replication.NewReplicationConfig(env, isReplica)
	if err != nil {
		return err
	}
	logger.Info("Configuring replication")
	return fileManager.WriteConfigFile(replicationConfigFile, replConfig)
}

func waitForReplicaRecovery(ctx context.Context, env *environment.PodEnvironment, mdb *mariadbv1alpha1.MariaDB,
	client ctrlclient.Client) error {
	if !mdb.IsReplicaBeingRecovered(env.PodName) {
		return nil
	}
	logger.Info("Waiting for replica recovery")
	key := ctrlclient.ObjectKeyFromObject(mdb)

	return wait.PollUntilContextCancel(ctx, 1*time.Second, true, func(context.Context) (bool, error) {
		var mariadb mariadbv1alpha1.MariaDB
		if err := client.Get(ctx, key, &mariadb); err != nil {
			return false, fmt.Errorf("error getting MariaDB: %v", err)
		}
		if mariadb.IsReplicaBeingRecovered(env.PodName) {
			logger.V(1).Info("Replica is being recovered")
			return false, nil
		}
		return true, nil
	})
}

func ensureReplicaDatadirRestored(mdb *mariadbv1alpha1.MariaDB, podIndex int, fileManager *filemanager.FileManager) error {
	if !isReplica(mdb, podIndex) || !replication.RestoresEmptyReplicasFromBackup(mdb) {
		return nil
	}
	hasDatadir, err := fileManager.StateFileExists(systemSchemaDir)
	if err != nil {
		return fmt.Errorf("error checking datadir: %v", err)
	}
	if !hasDatadir {
		return errEmptyReplicaDatadir
	}
	return nil
}

// Cleanup previous replica state files during initialization
func cleanupReplicaState(fm *filemanager.FileManager, mdb *mariadbv1alpha1.MariaDB, podIndex int) error {
	if mdb.HasConfiguredReplication() || mdb.IsSwitchingPrimary() {
		return nil
	}
	logger.Info("Cleaning up replica state")

	for _, file := range []string{replicationresources.MasterInfoFileName, replicationresources.RelayLogFileName} {
		if err := cleanupStateFile(fm, file); err != nil {
			return err
		}
	}
	return nil
}
