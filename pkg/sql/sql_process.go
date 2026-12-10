package sql

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"time"
)

// Process is a partial representation of a single process returned by SHOW PROCESSLIST
type Process struct {
	ID      int
	User    string
	Command string
	// Time is the time the process has been running in seconds
	Time int
}

var SafeCommands = []string{
	"Query",          // Executing a statement.
	"Sleep",          // Waiting for the client to send a new statement
	"Delayed insert", // Executing a prepared statement.
	"Fetch",          // Fetching the results of an executed prepared statement
	"Field List",     // Retrieving table column information.
	"Long Data",      // Retrieving long data from the result of executing a prepared statement
	"Ping",           // Handling a server Ping request
	"Prepare",        // Preparing a prepared statement
	"Reset stmt",     // Resetting a prepared statement
}

// IsSafeToTerminate kills processes that are safe to terminate
// Ref: https://mariadb.com/docs/server/ha-and-performance/optimization-and-tuning/buffers-caches-and-threads/thread-command-values
func (p *Process) IsSafeToTerminate() bool {
	if p == nil {
		return false
	}

	return slices.Contains(SafeCommands, p.Command)
}

var serverThreadUsers = []string{"system user", "event_scheduler"}

var serverThreadCommands = []string{"Binlog Dump", "Daemon", "Slave_IO", "Slave_SQL", "Slave_worker"}

func (p *Process) IsClientConnection() bool {
	if p == nil {
		return false
	}
	return !slices.Contains(serverThreadUsers, p.User) && !slices.Contains(serverThreadCommands, p.Command)
}

// GetProcessList will return all the processes of `SHOW PROCESSLIST`
// @WARN: How big can this get? We should monitor cases where there are many processes open, we may want to paginate.
func (c *Client) GetProcessList(ctx context.Context) ([]Process, error) {
	rows, err := c.QueryColumnMaps(ctx, "SHOW PROCESSLIST")
	if err != nil {
		return nil, err
	}
	processes := make([]Process, len(rows))

	for i, row := range rows {
		process := Process{}

		if column, ok := row["Id"]; ok {
			id, err := strconv.Atoi(column)
			if err != nil {
				return nil, err
			}
			process.ID = id
		}

		if column, ok := row["User"]; ok {
			process.User = column
		}

		if column, ok := row["Command"]; ok {
			process.Command = column
		}

		if column, ok := row["Time"]; ok {
			time, err := strconv.Atoi(column)
			if err != nil {
				return nil, err
			}
			process.Time = time
		}

		processes[i] = process
	}

	return processes, nil
}

// SoftKillProcess will kill a process without affecting critical operations.
// @NOTE: This still returns an error, so See: IgnoreYouAreNotOwnerOfThread()
func (c *Client) SoftKillProcess(ctx context.Context, process Process) error {
	return c.Exec(ctx, fmt.Sprintf("KILL SOFT CONNECTION %d", process.ID))
}

func (c *Client) KillClientConnections(ctx context.Context) error {
	conn := c.lockConn
	if conn == nil {
		pinned, err := c.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer pinned.Close()
		conn = pinned
	}

	processes, err := otherProcesses(ctx, conn)
	if err != nil {
		return fmt.Errorf("error listing processes: %v", err)
	}
	var killed []int
	for _, process := range processes {
		if !process.IsClientConnection() {
			continue
		}
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", process.ID)); err != nil &&
			!IsSQLErrorNumber(err, SQLNoSuchThread) {
			return fmt.Errorf("error killing connection %d: %v", process.ID, err)
		}
		killed = append(killed, process.ID)
	}
	return waitForProcessesGone(ctx, conn, killed)
}

func otherProcesses(ctx context.Context, conn *sql.Conn) ([]Process, error) {
	rows, err := conn.QueryContext(ctx,
		"SELECT ID, USER, COMMAND FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID();")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var processes []Process
	for rows.Next() {
		var process Process
		if err := rows.Scan(&process.ID, &process.User, &process.Command); err != nil {
			return nil, err
		}
		processes = append(processes, process)
	}
	return processes, rows.Err()
}

func waitForProcessesGone(ctx context.Context, conn *sql.Conn, ids []int) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		processes, err := otherProcesses(ctx, conn)
		if err != nil {
			return fmt.Errorf("error listing processes: %v", err)
		}
		remaining := slices.ContainsFunc(processes, func(p Process) bool {
			return slices.Contains(ids, p.ID)
		})
		if !remaining {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("killed connections still open: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
