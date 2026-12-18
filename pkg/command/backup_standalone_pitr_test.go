package command

import (
	"strings"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMariadbBackupAnchorsTheBinlogTimelineOfAStandaloneWithPointInTimeRecovery(t *testing.T) {
	pitrRef := &mariadbv1alpha1.LocalObjectReference{Name: "pitr"}
	tests := []struct {
		name       string
		spec       mariadbv1alpha1.MariaDBSpec
		wantAnchor bool
	}{
		{
			name:       "standalone with point-in-time recovery",
			spec:       mariadbv1alpha1.MariaDBSpec{Replicas: 1, PointInTimeRecoveryRef: pitrRef},
			wantAnchor: true,
		},
		{
			name: "standalone multi-cluster member",
			spec: mariadbv1alpha1.MariaDBSpec{
				Replicas: 1,
				MultiCluster: &mariadbv1alpha1.MultiCluster{
					Enabled:          true,
					MultiClusterSpec: mariadbv1alpha1.MultiClusterSpec{Primary: "mariadb"},
				},
			},
			wantAnchor: true,
		},
		{
			name: "standalone",
			spec: mariadbv1alpha1.MariaDBSpec{Replicas: 1},
		},
		{
			name: "replication with point-in-time recovery",
			spec: mariadbv1alpha1.MariaDBSpec{
				Replicas:               3,
				Replication:            &mariadbv1alpha1.Replication{Enabled: true},
				PointInTimeRecoveryRef: pitrRef,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backupCmd, err := NewBackupCommand(
				WithPath("/backup", "/backup/0-backup-target.txt", "/backup/full"),
				WithBackupContentType(mariadbv1alpha1.BackupContentTypePhysical),
				WithUserEnv("MARIADB_OPERATOR_USER"),
				WithPasswordEnv("MARIADB_OPERATOR_PASSWORD"),
			)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			mariadb := &mariadbv1alpha1.MariaDB{
				ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "default"},
				Spec:       tt.spec,
			}
			command, err := backupCmd.MariadbBackup(mariadb, "backup.xb", 0)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			script := strings.Join(command.Args, "\n")
			anchor := strings.Index(script, "FLUSH PRIVILEGES")
			if !tt.wantAnchor {
				if anchor != -1 {
					t.Errorf("unexpected binary log timeline anchor:\n%s", script)
				}
				return
			}
			if anchor == -1 || !strings.Contains(script, "SELECT @@gtid_binlog_pos") {
				t.Fatalf("expected the anchor to run only on an empty gtid_binlog_pos:\n%s", script)
			}
			if backup := strings.Index(script, "mariadb-backup "); backup < anchor {
				t.Errorf("the anchor must run before mariadb-backup:\n%s", script)
			}
		})
	}
}
