package controller

import (
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestDefaultConfigEnablesBinaryLogsOnlyForStandalonePointInTimeRecoveryAndMultiCluster(t *testing.T) {
	pitrRef := &mariadbv1alpha1.LocalObjectReference{Name: "pitr"}
	multiCluster := &mariadbv1alpha1.MultiCluster{
		Enabled:          true,
		MultiClusterSpec: mariadbv1alpha1.MultiClusterSpec{Primary: "mariadb-gen-1"},
	}
	withoutBinlogs := `[mariadb]
skip-name-resolve
temp-pool
ignore_db_dirs = 'lost+found'
`
	tests := []struct {
		name string
		spec mariadbv1alpha1.MariaDBSpec
		want string
	}{
		{
			name: "standalone",
			spec: mariadbv1alpha1.MariaDBSpec{Replicas: 1},
			want: withoutBinlogs,
		},
		{
			name: "standalone with point-in-time recovery",
			spec: mariadbv1alpha1.MariaDBSpec{Replicas: 1, PointInTimeRecoveryRef: pitrRef},
			want: `[mariadb]
skip-name-resolve
temp-pool
ignore_db_dirs = 'lost+found'
log_bin
log_basename=mariadb
`,
		},
		{
			name: "standalone multi-cluster member",
			spec: mariadbv1alpha1.MariaDBSpec{
				Replicas: 1,
				Replication: &mariadbv1alpha1.Replication{
					ReplicationSpec: mariadbv1alpha1.ReplicationSpec{
						GtidDomainID:       ptr.To(1),
						ServerIDStartIndex: ptr.To(20),
					},
				},
				MultiCluster: multiCluster,
			},
			want: `[mariadb]
skip-name-resolve
temp-pool
ignore_db_dirs = 'lost+found'
log_slave_updates=ON
log_bin
log_basename=mariadb
server_id=20
gtid_domain_id=1
`,
		},
		{
			name: "standalone multi-cluster member keeps the server defaults it was not given",
			spec: mariadbv1alpha1.MariaDBSpec{Replicas: 1, MultiCluster: multiCluster},
			want: `[mariadb]
skip-name-resolve
temp-pool
ignore_db_dirs = 'lost+found'
log_slave_updates=ON
log_bin
log_basename=mariadb
`,
		},
		{
			name: "replication with point-in-time recovery, binary logs come from the init container",
			spec: mariadbv1alpha1.MariaDBSpec{
				Replicas:               3,
				Replication:            &mariadbv1alpha1.Replication{Enabled: true},
				PointInTimeRecoveryRef: pitrRef,
			},
			want: withoutBinlogs,
		},
		{
			name: "Galera with a point-in-time recovery reference",
			spec: mariadbv1alpha1.MariaDBSpec{
				Replicas:               3,
				Galera:                 &mariadbv1alpha1.Galera{Enabled: true},
				PointInTimeRecoveryRef: pitrRef,
			},
			want: withoutBinlogs,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, err := defaultConfig(&mariadbv1alpha1.MariaDB{
				ObjectMeta: metav1.ObjectMeta{Name: "mariadb"},
				Spec:       tt.spec,
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if config != tt.want {
				t.Errorf("got config:\n%s\nwant:\n%s", config, tt.want)
			}
		})
	}
}
