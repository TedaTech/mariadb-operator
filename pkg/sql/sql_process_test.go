package sql

import "testing"

func TestIsClientConnection(t *testing.T) {
	tests := []struct {
		name    string
		process *Process
		want    bool
	}{
		{
			name:    "application write waiting on the read lock",
			process: &Process{User: "app", Command: "Query"},
			want:    true,
		},
		{
			name:    "operator write waiting on the read lock",
			process: &Process{User: "root", Command: "Query"},
			want:    true,
		},
		{
			name:    "idle connection with an open transaction",
			process: &Process{User: "app", Command: "Sleep"},
			want:    true,
		},
		{
			name:    "connection already being killed",
			process: &Process{User: "app", Command: "Killed"},
			want:    true,
		},
		{
			name:    "replica streaming the binary log",
			process: &Process{User: "repl", Command: "Binlog Dump"},
			want:    false,
		},
		{
			name:    "replication IO thread",
			process: &Process{User: "system user", Command: "Slave_IO"},
			want:    false,
		},
		{
			name:    "replication SQL thread",
			process: &Process{User: "system user", Command: "Slave_SQL"},
			want:    false,
		},
		{
			name:    "parallel replication worker",
			process: &Process{User: "system user", Command: "Slave_worker"},
			want:    false,
		},
		{
			name:    "background server thread",
			process: &Process{User: "system user", Command: "Daemon"},
			want:    false,
		},
		{
			name:    "event scheduler",
			process: &Process{User: "event_scheduler", Command: "Daemon"},
			want:    false,
		},
		{
			name:    "nil",
			process: nil,
			want:    false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.process.IsClientConnection(); got != tt.want {
				t.Errorf("unexpected IsClientConnection: got %v, want %v", got, tt.want)
			}
		})
	}
}
