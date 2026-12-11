package replication

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

type fakeSwitchoverReplica struct {
	masterHost     string
	gtidCurrentPos string
	waitErr        error
	waited         bool
}

func (f *fakeSwitchoverReplica) ReplicaMasterHost(context.Context) (string, error) {
	return f.masterHost, nil
}

func (f *fakeSwitchoverReplica) GtidCurrentPos(context.Context) (string, error) {
	return f.gtidCurrentPos, nil
}

func (f *fakeSwitchoverReplica) WaitForReplicaGtid(context.Context, string, time.Duration) error {
	f.waited = true
	return f.waitErr
}

func TestReplicaSyncBlockers(t *testing.T) {
	const (
		primaryHost = "mariadb-0.mariadb-internal.default.svc.cluster.local"
		primaryPos  = "0-10-15215341"
	)
	frozen := func() *fakeSwitchoverReplica {
		return &fakeSwitchoverReplica{
			masterHost:     primaryHost,
			gtidCurrentPos: "0-10-15117498",
			waitErr:        errors.New("timeout waiting for GTID"),
		}
	}

	t.Run("frozen replica far behind is refused", func(t *testing.T) {
		replica := frozen()
		blockers := replicaSyncBlockers(context.Background(), primaryPos, primaryHost,
			map[string]switchoverReplica{"mariadb-1": replica}, 10*time.Second)
		if len(blockers) != 1 || !strings.Contains(blockers[0], "mariadb-1") ||
			!strings.Contains(blockers[0], "97843 transactions behind") {
			t.Fatalf("expected the frozen replica to block the switchover with its gap, got %v", blockers)
		}
	})

	t.Run("replica in sync is not waited on", func(t *testing.T) {
		replica := &fakeSwitchoverReplica{masterHost: primaryHost, gtidCurrentPos: primaryPos}
		blockers := replicaSyncBlockers(context.Background(), primaryPos, primaryHost,
			map[string]switchoverReplica{"mariadb-1": replica}, 10*time.Second)
		if len(blockers) != 0 || replica.waited {
			t.Fatalf("expected no blocker and no wait, got %v (waited %v)", blockers, replica.waited)
		}
	})

	t.Run("replica behind that catches up within syncTimeout", func(t *testing.T) {
		replica := &fakeSwitchoverReplica{masterHost: primaryHost, gtidCurrentPos: "0-10-15215300"}
		blockers := replicaSyncBlockers(context.Background(), primaryPos, primaryHost,
			map[string]switchoverReplica{"mariadb-1": replica}, 10*time.Second)
		if len(blockers) != 0 || !replica.waited {
			t.Fatalf("expected the replica to be waited on and pass, got %v (waited %v)", blockers, replica.waited)
		}
	})

	t.Run("replica following another primary is skipped, as the sync wait skips it", func(t *testing.T) {
		replica := frozen()
		replica.masterHost = "mariadb-2.mariadb-internal.default.svc.cluster.local"
		blockers := replicaSyncBlockers(context.Background(), primaryPos, primaryHost,
			map[string]switchoverReplica{"mariadb-1": replica}, 10*time.Second)
		if len(blockers) != 0 || replica.waited {
			t.Fatalf("expected a repointed replica to be skipped, got %v (waited %v)", blockers, replica.waited)
		}
	})

	t.Run("one frozen replica among healthy ones", func(t *testing.T) {
		healthy := &fakeSwitchoverReplica{masterHost: primaryHost, gtidCurrentPos: primaryPos}
		blockers := replicaSyncBlockers(context.Background(), primaryPos, primaryHost,
			map[string]switchoverReplica{"mariadb-1": healthy, "mariadb-2": frozen()}, 10*time.Second)
		if len(blockers) != 1 || !strings.HasPrefix(blockers[0], "mariadb-2") {
			t.Fatalf("expected only mariadb-2 to block, got %v", blockers)
		}
	})
}

func TestSwitchoverChecksReplicaSyncBeforeLockingThePrimary(t *testing.T) {
	r := &ReplicationReconciler{}
	var names []string
	for _, p := range r.switchoverPhases() {
		names = append(names, p.name)
	}
	check := slices.Index(names, switchoverPhaseCheckReplicaSync)
	lock := slices.Index(names, switchoverPhaseLockPrimary)
	if check < 0 || lock < 0 || check > lock {
		t.Fatalf("expected %q before %q, got %v", switchoverPhaseCheckReplicaSync, switchoverPhaseLockPrimary, names)
	}
}

func TestBlockedSwitchoverNeverLocksThePrimary(t *testing.T) {
	locked := false
	phases := []switchoverPhase{
		{
			name: switchoverPhaseCheckReplicaSync,
			reconcile: func(context.Context, *ReconcileRequest, logr.Logger) error {
				return &switchoverBlockedError{reason: "mariadb-1: 97843 transactions behind"}
			},
		},
		{
			name: switchoverPhaseLockPrimary,
			reconcile: func(context.Context, *ReconcileRequest, logr.Logger) error {
				locked = true
				return nil
			},
		},
	}
	err := runSwitchoverPhases(context.Background(), &ReconcileRequest{}, phases, logr.Discard())

	var blocked *switchoverBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("expected a blocked switchover error, got %v", err)
	}
	if locked {
		t.Fatal("the primary must not be locked when the switchover is blocked")
	}
}

type fakePrimaryFence struct {
	calls     []string
	unlockErr error
}

func (f *fakePrimaryFence) UnlockTables(context.Context) error {
	f.calls = append(f.calls, "UnlockTables")
	return f.unlockErr
}

func (f *fakePrimaryFence) DisableReadOnly(context.Context) error {
	f.calls = append(f.calls, "DisableReadOnly")
	return nil
}

func TestFailedSyncReleasesThePrimary(t *testing.T) {
	syncErr := errors.New("error waiting for replica sync: timeout")

	primary := &fakePrimaryFence{}
	err := releasePrimaryAfterFailedSync(context.Background(), primary, syncErr, logr.Discard())
	if !errors.Is(err, syncErr) {
		t.Errorf("expected the sync error to be returned, got %v", err)
	}
	if want := []string{"UnlockTables", "DisableReadOnly"}; !slices.Equal(primary.calls, want) {
		t.Errorf("expected the primary to be unlocked and made writable, got calls %v", primary.calls)
	}

	primary = &fakePrimaryFence{unlockErr: errors.New("connection lost")}
	err = releasePrimaryAfterFailedSync(context.Background(), primary, syncErr, logr.Discard())
	if !errors.Is(err, syncErr) {
		t.Errorf("expected the sync error to be returned, got %v", err)
	}
	if !slices.Contains(primary.calls, "DisableReadOnly") {
		t.Errorf("expected read_only to be disabled even when unlocking fails, got calls %v", primary.calls)
	}

	primary = &fakePrimaryFence{}
	if err := releasePrimaryAfterFailedSync(context.Background(), primary, nil, logr.Discard()); err != nil ||
		len(primary.calls) != 0 {
		t.Errorf("a successful sync must leave the primary fenced, got err %v and calls %v", err, primary.calls)
	}
}
