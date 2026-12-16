package replication

import (
	"reflect"
	"testing"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func runningReplica() mariadbv1alpha1.ReplicaStatusVars {
	return mariadbv1alpha1.ReplicaStatusVars{
		LastIOErrno:     ptr.To(0),
		LastSQLErrno:    ptr.To(0),
		SlaveIORunning:  ptr.To(true),
		SlaveSQLRunning: ptr.To(true),
	}
}

func sqlThreadStoppedReplica() mariadbv1alpha1.ReplicaStatusVars {
	status := runningReplica()
	status.SlaveSQLRunning = ptr.To(false)
	return status
}

func backupJob(backupName, claimName string, conditions ...batchv1.JobConditionType) batchv1.Job {
	job := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: backupName + "-job",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: mariadbv1alpha1.GroupVersion.String(),
				Kind:       mariadbv1alpha1.PhysicalBackupKind,
				Name:       backupName,
				Controller: ptr.To(true),
			}},
		},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Volumes: []corev1.Volume{
			{Name: "backup", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			{Name: "storage", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claimName},
			}},
		}}}},
	}
	for _, c := range conditions {
		job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{Type: c, Status: corev1.ConditionTrue})
	}
	return job
}

func replicationMariaDB(replicas map[string]mariadbv1alpha1.ReplicaStatusVars) *mariadbv1alpha1.MariaDB {
	mdb := &mariadbv1alpha1.MariaDB{
		ObjectMeta: metav1.ObjectMeta{Name: "mariadb", Namespace: "default"},
		Spec: mariadbv1alpha1.MariaDBSpec{
			Replicas:    3,
			Replication: &mariadbv1alpha1.Replication{Enabled: true},
		},
		Status: mariadbv1alpha1.MariaDBStatus{
			CurrentPrimaryPodIndex: ptr.To(0),
			Replication:            &mariadbv1alpha1.ReplicationStatus{Replicas: map[string]mariadbv1alpha1.ReplicaStatus{}},
		},
	}
	for replica, status := range replicas {
		mdb.Status.Replication.Replicas[replica] = mariadbv1alpha1.ReplicaStatus{ReplicaStatusVars: status}
	}
	return mdb
}

func TestIsSQLThreadStoppedWithoutError(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*mariadbv1alpha1.ReplicaStatusVars)
		want   bool
	}{
		{"both threads running", func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SlaveSQLRunning = ptr.To(true) }, false},
		{"SQL thread stopped with errno 0, as a killed --safe-slave-backup leaves it", func(*mariadbv1alpha1.ReplicaStatusVars) {}, true},
		{"SQL thread stopped with an error", func(s *mariadbv1alpha1.ReplicaStatusVars) { s.LastSQLErrno = ptr.To(1062) }, false},
		{"both threads stopped, as STOP SLAVE leaves them",
			func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SlaveIORunning = ptr.To(false) }, false},
		{"IO thread error", func(s *mariadbv1alpha1.ReplicaStatusVars) { s.LastIOErrno = ptr.To(1236) }, false},
		{"SQL thread state unknown", func(s *mariadbv1alpha1.ReplicaStatusVars) { s.SlaveSQLRunning = nil }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status := sqlThreadStoppedReplica()
			tt.mutate(&status)
			if got := IsSQLThreadStoppedWithoutError(status); got != tt.want {
				t.Errorf("IsSQLThreadStoppedWithoutError() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestReplicasWithRunningJobs(t *testing.T) {
	mdb := replicationMariaDB(nil)
	tests := []struct {
		name string
		jobs []batchv1.Job
		want []string
	}{
		{"no Jobs", nil, nil},
		{"running backup Job on replica 1", []batchv1.Job{backupJob("mariadb-pb-recovery", "storage-mariadb-1")}, []string{"mariadb-1"}},
		{"completed backup Job", []batchv1.Job{backupJob("mariadb-pb-recovery", "storage-mariadb-1", batchv1.JobComplete)}, nil},
		{"failed backup Job", []batchv1.Job{backupJob("mariadb-pb-recovery", "storage-mariadb-1", batchv1.JobFailed)}, nil},
		{"running Job on another MariaDB", []batchv1.Job{backupJob("other-pb", "storage-other-1")}, nil},
		{
			"running Jobs on two replicas",
			[]batchv1.Job{backupJob("a", "storage-mariadb-2"), backupJob("b", "storage-mariadb-1"), backupJob("c", "storage-mariadb-1")},
			[]string{"mariadb-1", "mariadb-2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ReplicasWithRunningJobs(mdb, tt.jobs); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ReplicasWithRunningJobs() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestUnintendedSQLThreadStops(t *testing.T) {
	tests := []struct {
		name     string
		replicas map[string]mariadbv1alpha1.ReplicaStatusVars
		inUse    []string
		mutate   func(*mariadbv1alpha1.MariaDB)
		want     []string
	}{
		{
			name:     "all SQL threads running",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": runningReplica(), "mariadb-2": runningReplica()},
		},
		{
			name: "backup source while its --safe-slave-backup Job runs",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{
				"mariadb-1": sqlThreadStoppedReplica(), "mariadb-2": runningReplica(),
			},
			inUse: []string{"mariadb-1"},
		},
		{
			name: "backup source after its Job was killed before BACKUP STAGE END",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{
				"mariadb-1": sqlThreadStoppedReplica(), "mariadb-2": runningReplica(),
			},
			want: []string{"mariadb-1"},
		},
		{
			name: "SQL thread stopped with an error is left to replica recovery",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": func() mariadbv1alpha1.ReplicaStatusVars {
				s := sqlThreadStoppedReplica()
				s.LastSQLErrno = ptr.To(1062)
				return s
			}()},
		},
		{
			name:     "primary is never touched",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-0": sqlThreadStoppedReplica()},
		},
		{
			name:     "replica being recovered",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-2": sqlThreadStoppedReplica()},
			mutate: func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Status.Conditions = []metav1.Condition{{
					Type: mariadbv1alpha1.ConditionTypeReplicaRecovered, Status: metav1.ConditionFalse,
				}}
				mdb.Status.Replication.ReplicaToRecover = ptr.To("mariadb-2")
			},
		},
		{
			name:     "suspended",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": sqlThreadStoppedReplica()},
			mutate:   func(mdb *mariadbv1alpha1.MariaDB) { mdb.Spec.Suspend = true },
		},
		{
			name:     "switchover in progress",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": sqlThreadStoppedReplica()},
			mutate: func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Status.Conditions = []metav1.Condition{{
					Type: mariadbv1alpha1.ConditionTypePrimarySwitched, Status: metav1.ConditionFalse,
				}}
			},
		},
		{
			name:     "maintenance",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": sqlThreadStoppedReplica()},
			mutate: func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Spec.Maintenance = &mariadbv1alpha1.MariaDBMaintenance{Enabled: true}
			},
		},
		{
			name:     "multi-cluster",
			replicas: map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": sqlThreadStoppedReplica()},
			mutate: func(mdb *mariadbv1alpha1.MariaDB) {
				mdb.Spec.MultiCluster = &mariadbv1alpha1.MultiCluster{Enabled: true}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mdb := replicationMariaDB(tt.replicas)
			if tt.mutate != nil {
				tt.mutate(mdb)
			}
			if got := UnintendedSQLThreadStops(mdb, tt.inUse); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("UnintendedSQLThreadStops() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestHasStoppedSQLThread(t *testing.T) {
	if HasStoppedSQLThread(replicationMariaDB(map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": runningReplica()})) {
		t.Error("expected no stopped SQL thread")
	}
	if !HasStoppedSQLThread(replicationMariaDB(map[string]mariadbv1alpha1.ReplicaStatusVars{"mariadb-1": sqlThreadStoppedReplica()})) {
		t.Error("expected a stopped SQL thread")
	}
}

func TestIsPhysicalBackupJobRunning(t *testing.T) {
	const recovery = "mariadb-pb-recovery"
	tests := []struct {
		name string
		jobs []batchv1.Job
		want bool
	}{
		{"no Jobs", nil, false},
		{"recovery backup Job running", []batchv1.Job{backupJob(recovery, "storage-mariadb-1")}, true},
		{"recovery backup Job complete", []batchv1.Job{backupJob(recovery, "storage-mariadb-1", batchv1.JobComplete)}, false},
		{"recovery backup Job failed", []batchv1.Job{backupJob(recovery, "storage-mariadb-1", batchv1.JobFailed)}, false},
		{"another PhysicalBackup's Job running", []batchv1.Job{backupJob("scheduled", "storage-mariadb-1")}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsPhysicalBackupJobRunning(recovery, tt.jobs); got != tt.want {
				t.Errorf("IsPhysicalBackupJobRunning() = %v, want %v", got, tt.want)
			}
		})
	}
}
