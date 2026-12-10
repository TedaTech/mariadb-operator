package replication

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/sql"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

type switchoverBlockedError struct {
	reason string
}

func (e *switchoverBlockedError) Error() string {
	return fmt.Sprintf("switchover blocked: %s", e.reason)
}

type switchoverReplica interface {
	ReplicaMasterHost(ctx context.Context) (string, error)
	GtidCurrentPos(ctx context.Context) (string, error)
	WaitForReplicaGtid(ctx context.Context, gtid string, timeout time.Duration) error
}

type primaryFence interface {
	UnlockTables(ctx context.Context) error
	DisableReadOnly(ctx context.Context) error
}

func replicaSyncTimeout(mariadb *mariadbv1alpha1.MariaDB) time.Duration {
	replication := ptr.Deref(mariadb.Spec.Replication, mariadbv1alpha1.Replication{})
	return ptr.Deref(replication.Replica.SyncTimeout, metav1.Duration{Duration: 10 * time.Second}).Duration
}

func primaryHostForIndex(mariadb *mariadbv1alpha1.MariaDB, primaryPodIndex int) string {
	return statefulset.PodFQDNWithService(mariadb.ObjectMeta, primaryPodIndex, mariadb.InternalServiceKey().Name)
}

// SwitchoverSyncBlocker reports why the replicas following the primary at primaryPodIndex can not catch up with its
// gtid_binlog_pos within syncTimeout, or "" when they can. It never locks the primary: a switchover that would only time
// out in its "Wait sync" phase must be refused before it fences the primary.
func SwitchoverSyncBlocker(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB, clientSet *sql.ClientSet,
	primaryPodIndex int) (string, error) {
	primaryClient, err := clientSet.ClientForIndex(ctx, primaryPodIndex)
	if err != nil {
		return "", fmt.Errorf("error getting primary client: %v", err)
	}
	primaryGtidBinlogPos, err := primaryClient.GtidBinlogPos(ctx)
	if err != nil {
		return "", fmt.Errorf("error getting primary gtid_binlog_pos: %v", err)
	}
	if primaryGtidBinlogPos == "" {
		return "", nil
	}

	var blockers []string
	replicas := make(map[string]switchoverReplica)
	for i := 0; i < int(mariadb.Spec.Replicas); i++ {
		if i == primaryPodIndex {
			continue
		}
		pod := statefulset.PodName(mariadb.ObjectMeta, i)
		client, err := clientSet.ClientForIndex(ctx, i)
		if err != nil {
			blockers = append(blockers, fmt.Sprintf("%s: unreachable: %v", pod, err))
			continue
		}
		replicas[pod] = client
	}
	blockers = append(blockers, replicaSyncBlockers(ctx, primaryGtidBinlogPos, primaryHostForIndex(mariadb, primaryPodIndex),
		replicas, replicaSyncTimeout(mariadb))...)
	sort.Strings(blockers)
	return strings.Join(blockers, "; "), nil
}

func replicaSyncBlockers(ctx context.Context, primaryGtidBinlogPos, primaryHost string, replicas map[string]switchoverReplica,
	syncTimeout time.Duration) []string {
	var (
		mux      sync.Mutex
		wg       sync.WaitGroup
		blockers []string
	)
	for pod, replica := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if blocker := replicaSyncBlocker(ctx, primaryGtidBinlogPos, primaryHost, replica, syncTimeout); blocker != "" {
				mux.Lock()
				blockers = append(blockers, fmt.Sprintf("%s: %s", pod, blocker))
				mux.Unlock()
			}
		}()
	}
	wg.Wait()
	sort.Strings(blockers)
	return blockers
}

func replicaSyncBlocker(ctx context.Context, primaryGtidBinlogPos, primaryHost string, replica switchoverReplica,
	syncTimeout time.Duration) string {
	// Same bias as replicaFollowsPrimary: only a replica observed following something else is not waited on.
	if host, err := replica.ReplicaMasterHost(ctx); err == nil && host != primaryHost {
		return ""
	}
	replicaPos, err := replica.GtidCurrentPos(ctx)
	if err != nil {
		return fmt.Sprintf("error getting gtid_current_pos: %v", err)
	}
	gap, err := replication.ParseGtidGap(primaryGtidBinlogPos, replicaPos)
	if err != nil {
		return fmt.Sprintf("error comparing with the primary: %v", err)
	}
	if len(gap.Behind) == 0 {
		return ""
	}
	if err := replica.WaitForReplicaGtid(ctx, primaryGtidBinlogPos, syncTimeout); err != nil {
		return fmt.Sprintf("%s and did not catch up within syncTimeout %s: %v", gap.String(), syncTimeout, err)
	}
	return ""
}

func releasePrimary(ctx context.Context, primary primaryFence, logger logr.Logger) error {
	logger.Info("Unlocking primary")
	unlockErr := primary.UnlockTables(ctx)
	if unlockErr != nil {
		unlockErr = fmt.Errorf("error unlocking primary: %v", unlockErr)
	}
	logger.Info("Disabling readonly in primary")
	readOnlyErr := primary.DisableReadOnly(ctx)
	if readOnlyErr != nil {
		readOnlyErr = fmt.Errorf("error disabling readonly in primary: %v", readOnlyErr)
	}
	return errors.Join(unlockErr, readOnlyErr)
}

// releasePrimaryAfterFailedSync unlocks the primary and makes it writable again when the replicas could not be synced.
// The switchover restarts from its first phase on the next reconcile, and a primary left fenced until then is a write
// outage for as long as the sync keeps failing.
func releasePrimaryAfterFailedSync(ctx context.Context, primary primaryFence, syncErr error, logger logr.Logger) error {
	if syncErr == nil {
		return nil
	}
	if err := releasePrimary(ctx, primary, logger); err != nil {
		return errors.Join(syncErr, err)
	}
	return syncErr
}
