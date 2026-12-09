package init

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"k8s.io/utils/ptr"
)

func TestIsReplica(t *testing.T) {
	tests := []struct {
		name         string
		primaryIndex *int
		podIndex     int
		want         bool
	}{
		{name: "current primary", primaryIndex: ptr.To(0), podIndex: 0, want: false},
		{name: "replica", primaryIndex: ptr.To(0), podIndex: 2, want: true},
		{name: "primary not known yet", primaryIndex: nil, podIndex: 1, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mdb := &mariadbv1alpha1.MariaDB{
				Status: mariadbv1alpha1.MariaDBStatus{CurrentPrimaryPodIndex: tt.primaryIndex},
			}
			if got := isReplica(mdb, tt.podIndex); got != tt.want {
				t.Errorf("expected %v, got %v", tt.want, got)
			}
		})
	}
}
