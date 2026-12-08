package conditions

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestSetReplayBinlogsSkippedWithCause(t *testing.T) {
	mdb := &mariadbv1alpha1.MariaDB{}

	SetReplayBinlogsSkippedWithCause(&mdb.Status, "binlogs for server server-10 not found: no binlogs available")

	if !mdb.HasSkippedBinlogReplay() {
		t.Error("HasSkippedBinlogReplay() = false, want true: non-strict replay still completes")
	}
	incomplete := meta.FindStatusCondition(mdb.Status.Conditions, mariadbv1alpha1.ConditionTypeBinlogReplayIncomplete)
	if incomplete == nil {
		t.Fatalf("%s condition missing", mariadbv1alpha1.ConditionTypeBinlogReplayIncomplete)
	}
	if incomplete.Status != metav1.ConditionTrue || incomplete.Reason != mariadbv1alpha1.ConditionReasonReplayBinlogsSkipped {
		t.Errorf("%s = %s/%s, want True/%s", incomplete.Type, incomplete.Status, incomplete.Reason,
			mariadbv1alpha1.ConditionReasonReplayBinlogsSkipped)
	}
	if incomplete.Message != "Binlog replay skipped, transactions after the backup may be missing: "+
		"binlogs for server server-10 not found: no binlogs available" {
		t.Errorf("message = %q", incomplete.Message)
	}
}
