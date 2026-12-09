package sql

import (
	"context"
	"errors"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/interfaces"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func replicationMariaDB(currentPrimary *int, conditions ...metav1.Condition) *mariadbv1alpha1.MariaDB {
	return &mariadbv1alpha1.MariaDB{
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas:    3,
			Replication: &mariadbv1alpha1.Replication{Enabled: true},
		},
		Status: mariadbv1alpha1.MariaDBStatus{
			CurrentPrimaryPodIndex: currentPrimary,
			Conditions:             conditions,
		},
	}
}

func TestWritablePrimaryPodIndex(t *testing.T) {
	tests := []struct {
		name         string
		mariadb      interfaces.MariaDBObject
		wantPodIndex *int
		wantErr      error
	}{
		{
			name:    "standalone writes through the Service",
			mariadb: &mariadbv1alpha1.MariaDB{Spec: mariadbv1alpha1.MariaDBSpec{Replicas: 1}},
		},
		{
			name: "galera writes through the Service",
			mariadb: &mariadbv1alpha1.MariaDB{Spec: mariadbv1alpha1.MariaDBSpec{
				Replicas: 3,
				Galera:   &mariadbv1alpha1.Galera{Enabled: true},
			}},
		},
		{
			name:    "external MariaDB writes through its host",
			mariadb: &mariadbv1alpha1.ExternalMariaDB{},
		},
		{
			name:         "replication writes to the current primary Pod",
			mariadb:      replicationMariaDB(ptr.To(1)),
			wantPodIndex: ptr.To(1),
		},
		{
			name: "replication refuses writes while a switchover is in progress",
			mariadb: replicationMariaDB(ptr.To(1), metav1.Condition{
				Type:   mariadbv1alpha1.ConditionTypePrimarySwitched,
				Status: metav1.ConditionFalse,
			}),
			wantErr: ErrNotWritablePrimary,
		},
		{
			name:    "replication refuses writes without a current primary",
			mariadb: replicationMariaDB(nil),
			wantErr: ErrNotWritablePrimary,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			podIndex, err := writablePrimaryPodIndex(tt.mariadb)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if ptr.Deref(podIndex, -1) != ptr.Deref(tt.wantPodIndex, -1) {
				t.Fatalf("pod index = %v, want %v", ptr.Deref(podIndex, -1), ptr.Deref(tt.wantPodIndex, -1))
			}
		})
	}
}

type fakeReadOnlyReporter struct {
	readOnly bool
	err      error
}

func (f fakeReadOnlyReporter) GetReadOnly(context.Context) (bool, error) {
	return f.readOnly, f.err
}

func TestRequireWritable(t *testing.T) {
	errQuery := errors.New("connection refused")
	tests := []struct {
		name     string
		reporter fakeReadOnlyReporter
		wantErr  error
	}{
		{
			name:     "writable node accepts writes",
			reporter: fakeReadOnlyReporter{readOnly: false},
		},
		{
			name:     "read_only node refuses writes",
			reporter: fakeReadOnlyReporter{readOnly: true},
			wantErr:  ErrNotWritablePrimary,
		},
		{
			name:     "unknown read_only state refuses writes",
			reporter: fakeReadOnlyReporter{err: errQuery},
			wantErr:  errQuery,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := requireWritable(context.Background(), tt.reporter); !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
