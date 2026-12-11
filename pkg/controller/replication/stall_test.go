package replication

import (
	"strings"
	"testing"
	"time"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestObserveReplicaStall(t *testing.T) {
	const primaryGtidBinlogPos = "0-10-15215341"
	now := metav1.NewTime(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))
	earlier := metav1.NewTime(now.Add(-3 * time.Minute))

	frozen := func() mariadbv1alpha1.ReplicaStatusVars {
		return mariadbv1alpha1.ReplicaStatusVars{
			LastIOErrno:         ptr.To(0),
			LastSQLErrno:        ptr.To(0),
			SlaveIORunning:      ptr.To(true),
			SlaveSQLRunning:     ptr.To(true),
			SecondsBehindMaster: ptr.To(0),
			GtidIOPos:           ptr.To("0-10-15117498"),
			GtidCurrentPos:      ptr.To("0-10-15117498"),
		}
	}
	with := func(mutate func(*mariadbv1alpha1.ReplicaStatusVars)) mariadbv1alpha1.ReplicaStatusVars {
		status := frozen()
		mutate(&status)
		return status
	}
	previous := func(vars mariadbv1alpha1.ReplicaStatusVars, stalledSince *metav1.Time) *mariadbv1alpha1.ReplicaStatus {
		return &mariadbv1alpha1.ReplicaStatus{ReplicaStatusVars: vars, StalledSince: stalledSince}
	}

	tests := []struct {
		name        string
		previous    *mariadbv1alpha1.ReplicaStatus
		observed    mariadbv1alpha1.ReplicaStatusVars
		primaryPos  string
		wantSince   *metav1.Time
		wantMessage string
	}{
		{
			name:        "frozen behind the primary since the previous observation",
			previous:    previous(frozen(), nil),
			observed:    frozen(),
			primaryPos:  primaryGtidBinlogPos,
			wantSince:   &now,
			wantMessage: "97843 transactions behind in domain 0 (0-10-15117498 of 0-10-15215341)",
		},
		{
			name:        "still frozen keeps the first observation",
			previous:    previous(frozen(), &earlier),
			observed:    frozen(),
			primaryPos:  primaryGtidBinlogPos,
			wantSince:   &earlier,
			wantMessage: "97843 transactions behind",
		},
		{
			name:       "first observation is never stalled",
			previous:   nil,
			observed:   frozen(),
			primaryPos: primaryGtidBinlogPos,
		},
		{
			name:     "received position moving",
			previous: previous(frozen(), &earlier),
			observed: with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.GtidIOPos = ptr.To("0-10-15117600")
				s.GtidCurrentPos = ptr.To("0-10-15117600")
			}),
			primaryPos: primaryGtidBinlogPos,
		},
		{
			name: "busy applying: executed position moving behind the received one",
			previous: previous(with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.GtidIOPos = ptr.To("0-10-15215341")
				s.GtidCurrentPos = ptr.To("0-10-15117498")
				s.SecondsBehindMaster = ptr.To(3600)
			}), nil),
			observed: with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.GtidIOPos = ptr.To("0-10-15215341")
				s.GtidCurrentPos = ptr.To("0-10-15118000")
				s.SecondsBehindMaster = ptr.To(3500)
			}),
			primaryPos: primaryGtidBinlogPos,
		},
		{
			name: "busy applying one long transaction: relay log not applied",
			previous: previous(with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.GtidIOPos = ptr.To("0-10-15117499")
			}), nil),
			observed: with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.GtidIOPos = ptr.To("0-10-15117499")
			}),
			primaryPos: "0-10-15117499",
		},
		{
			name: "lagging by Seconds_Behind_Master",
			previous: previous(with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.SecondsBehindMaster = ptr.To(30)
			}), nil),
			observed: with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.SecondsBehindMaster = ptr.To(30)
			}),
			primaryPos: primaryGtidBinlogPos,
		},
		{
			name:       "caught up with an idle primary",
			previous:   previous(frozen(), &earlier),
			observed:   frozen(),
			primaryPos: "0-10-15117498",
		},
		{
			name:     "IO thread not running is an error, not a stall",
			previous: previous(frozen(), &earlier),
			observed: with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.SlaveIORunning = ptr.To(false)
				s.SecondsBehindMaster = nil
			}),
			primaryPos: primaryGtidBinlogPos,
		},
		{
			name:     "replication error is left to the error threshold",
			previous: previous(frozen(), &earlier),
			observed: with(func(s *mariadbv1alpha1.ReplicaStatusVars) {
				s.LastIOErrno = ptr.To(2003)
			}),
			primaryPos: primaryGtidBinlogPos,
		},
		{
			name:       "unknown primary position",
			previous:   previous(frozen(), &earlier),
			observed:   frozen(),
			primaryPos: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			since, message, err := ObserveReplicaStall(tt.previous, tt.observed, tt.primaryPos, now)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !ptr.Equal(since, tt.wantSince) {
				t.Errorf("unexpected stalled since: got %v, want %v", since, tt.wantSince)
			}
			if tt.wantSince == nil && message != "" {
				t.Errorf("unexpected message for a replica that is not stalled: %q", message)
			}
			if !strings.Contains(message, tt.wantMessage) {
				t.Errorf("unexpected message: got %q, want it to contain %q", message, tt.wantMessage)
			}
		})
	}
}

func TestIsReplicaStallRecoverable(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	threshold := 5 * time.Minute
	stalledFor := func(d time.Duration) mariadbv1alpha1.ReplicaStatus {
		return mariadbv1alpha1.ReplicaStatus{StalledSince: ptr.To(metav1.NewTime(now.Add(-d)))}
	}

	if IsReplicaStallRecoverable(mariadbv1alpha1.ReplicaStatus{}, threshold, now) {
		t.Error("a replica that is not stalled must not be recoverable")
	}
	if IsReplicaStallRecoverable(stalledFor(4*time.Minute), threshold, now) {
		t.Error("a stall shorter than the threshold must not be recoverable")
	}
	if !IsReplicaStallRecoverable(stalledFor(6*time.Minute), threshold, now) {
		t.Error("a stall longer than the threshold must be recoverable")
	}
}
