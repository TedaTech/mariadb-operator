package binlog

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	mariadbrepl "github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

func TestBuildTimeline(t *testing.T) {
	tests := []struct {
		name       string
		indexFile  *BinlogIndex
		startGtid  *mariadbrepl.Gtid
		targetTime time.Time
		strictMode bool
		wantPath   []string
		wantErr    bool
	}{
		{
			name:       "single binlog",
			indexFile:  mustParseTestFile(t, "single-binlog.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: time.Now(),
			strictMode: false,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
			},
			wantErr: false,
		},
		{
			name:       "single binlog - strict",
			indexFile:  mustParseTestFile(t, "single-binlog.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: time.Now(),
			strictMode: true,
			wantPath:   nil,
			wantErr:    true,
		},
		{
			name:       "binlog numbering restarted: the new lineage is replayed, not the reused names",
			indexFile:  mustParseTestFile(t, "reused-filenames.yaml"),
			startGtid:  mustParseGtid(t, "0-10-510"),
			targetTime: mustParseDate(t, "2026-10-05T18:40:00Z"),
			strictMode: true,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000001.1791216000",
				"server-10/mariadb-repl-bin.000002.1791219600",
			},
			wantErr: false,
		},
		{
			name:       "multiple binlogs",
			indexFile:  mustParseTestFile(t, "multiple-binlogs.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-01-20T11:11:26Z"),
			strictMode: false,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
				"server-10/mariadb-repl-bin.000006",
				"server-10/mariadb-repl-bin.000007",
				"server-10/mariadb-repl-bin.000008",
				"server-10/mariadb-repl-bin.000009",
				"server-10/mariadb-repl-bin.000010",
				"server-10/mariadb-repl-bin.000011",
			},
			wantErr: false,
		},
		{
			name:       "multiple binlogs - strict",
			indexFile:  mustParseTestFile(t, "multiple-binlogs.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: time.Now(),
			strictMode: true,
			wantPath:   nil,
			wantErr:    true,
		},
		{
			name:       "single archived binlog - target within binlog",
			indexFile:  mustParseTestFile(t, "single-archived-binlog.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-01-09T11:30:00Z"),
			strictMode: true,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000001",
			},
			wantErr: false,
		},
		{
			name:       "single archived binlog - target at binlog end",
			indexFile:  mustParseTestFile(t, "single-archived-binlog.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-01-09T12:00:00Z"),
			strictMode: true,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000001",
			},
			wantErr: false,
		},
		{
			name:       "multiple binlogs - target within last binlog",
			indexFile:  mustParseTestFile(t, "multiple-binlogs.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-01-20T11:11:20Z"),
			strictMode: false,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
				"server-10/mariadb-repl-bin.000006",
				"server-10/mariadb-repl-bin.000007",
				"server-10/mariadb-repl-bin.000008",
				"server-10/mariadb-repl-bin.000009",
				"server-10/mariadb-repl-bin.000010",
				"server-10/mariadb-repl-bin.000011",
			},
			wantErr: false,
		},
		{
			name:       "filter by server-10 gtid and date",
			indexFile:  mustParseTestFile(t, "failover-1205-1208.yaml"),
			startGtid:  mustParseGtid(t, "0-10-40"),
			targetTime: mustParseDate(t, "2026-02-04T12:05:00Z"),
			strictMode: true,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
				"server-10/mariadb-repl-bin.000006",
			},
			wantErr: false,
		},
		{
			name:       "filter by server-11 gtid and date",
			indexFile:  mustParseTestFile(t, "failover-1205-1208.yaml"),
			startGtid:  mustParseGtid(t, "0-11-100"),
			targetTime: mustParseDate(t, "2026-02-04T12:06:56Z"),
			strictMode: true,
			wantPath: []string{
				"server-11/mariadb-repl-bin.000002",
				"server-11/mariadb-repl-bin.000003",
				"server-11/mariadb-repl-bin.000004",
				"server-11/mariadb-repl-bin.000005",
				"server-11/mariadb-repl-bin.000006",
			},
			wantErr: false,
		},
		{
			name:       "failover",
			indexFile:  mustParseTestFile(t, "failover.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: time.Now(),
			strictMode: false,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
			},
			wantErr: false,
		},
		{
			name:       "failover - strict",
			indexFile:  mustParseTestFile(t, "failover.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: time.Now(),
			strictMode: true,
			wantPath:   nil,
			wantErr:    true,
		},
		{
			name:       "failover no stop event",
			indexFile:  mustParseTestFile(t, "failover-no-stop-event.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: time.Now(),
			strictMode: false,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
				"server-10/mariadb-repl-bin.000006",
			},
			wantErr: false,
		},
		{
			name:       "failover no stop event - strict",
			indexFile:  mustParseTestFile(t, "failover-no-stop-event.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: time.Now(),
			strictMode: true,
			wantPath:   nil,
			wantErr:    true,
		},
		{
			name:       "failover at 12:05",
			indexFile:  mustParseTestFile(t, "failover-1205-1208.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-02-04T12:06:39Z"),
			strictMode: false,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
				"server-10/mariadb-repl-bin.000006",
				// FAILOVER to server-11
				"server-11/mariadb-repl-bin.000001",
				"server-11/mariadb-repl-bin.000002",
				"server-11/mariadb-repl-bin.000003",
				"server-11/mariadb-repl-bin.000004",
				"server-11/mariadb-repl-bin.000005",
			},
			wantErr: false,
		},
		{
			name:       "failover at 12:05 - strict",
			indexFile:  mustParseTestFile(t, "failover-1205-1208.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-02-04T12:06:39Z"),
			strictMode: true,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
				"server-10/mariadb-repl-bin.000006",
				// FAILOVER to server-11
				"server-11/mariadb-repl-bin.000001",
				"server-11/mariadb-repl-bin.000002",
				"server-11/mariadb-repl-bin.000003",
				"server-11/mariadb-repl-bin.000004",
				"server-11/mariadb-repl-bin.000005",
				// FAILOVER to server-10
			},
			wantErr: false,
		},
		{
			name:       "failover at 12:05 and 12:08",
			indexFile:  mustParseTestFile(t, "failover-1205-1208.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-02-04T12:08:32Z"), // server-10/mariadb-repl-bin.000008
			strictMode: false,
			wantPath: []string{
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-10/mariadb-repl-bin.000004",
				"server-10/mariadb-repl-bin.000005",
				"server-10/mariadb-repl-bin.000006",
				// FAILOVER to server-11
				"server-11/mariadb-repl-bin.000001",
				"server-11/mariadb-repl-bin.000002",
				"server-11/mariadb-repl-bin.000003",
				"server-11/mariadb-repl-bin.000004",
				"server-11/mariadb-repl-bin.000005",
				"server-11/mariadb-repl-bin.000006",
				"server-11/mariadb-repl-bin.000007",
				"server-11/mariadb-repl-bin.000008",
				"server-11/mariadb-repl-bin.000009",
				// FAILOVER to server-10
			},
			wantErr: false,
		},
		{
			name:       "failover at 12:05 and 12:08 - strict",
			indexFile:  mustParseTestFile(t, "failover-1205-1208.yaml"),
			startGtid:  mustParseGtid(t, "0-10-1"),
			targetTime: mustParseDate(t, "2026-02-04T12:08:32Z"), // server-10/mariadb-repl-bin.000008
			strictMode: true,
			wantPath:   nil,
			wantErr:    true,
		},

		{
			name:       "switchover after a rotate-ended binlog and a transaction-less stop binlog",
			indexFile:  mustParseTestFile(t, "switchover-rotate-ended.yaml"),
			startGtid:  mustParseGtid(t, "0-11-39200"),
			targetTime: mustParseDate(t, "2026-12-07T12:40:00Z"),
			strictMode: true,
			wantPath: []string{
				"server-11/mariadb-repl-bin.000015",
				"server-11/mariadb-repl-bin.000016",
				"server-10/mariadb-repl-bin.000001",
				"server-10/mariadb-repl-bin.000002",
				"server-10/mariadb-repl-bin.000003",
				"server-11/mariadb-repl-bin.000018",
			},
			wantErr: false,
		},
		{
			name:       "switchover after a rotate-ended binlog - target in the other server",
			indexFile:  mustParseTestFile(t, "switchover-rotate-ended.yaml"),
			startGtid:  mustParseGtid(t, "0-11-39200"),
			targetTime: mustParseDate(t, "2026-12-07T12:07:00Z"),
			strictMode: true,
			wantPath: []string{
				"server-11/mariadb-repl-bin.000015",
				"server-11/mariadb-repl-bin.000016",
				"server-10/mariadb-repl-bin.000001",
				"server-10/mariadb-repl-bin.000002",
			},
			wantErr: false,
		},
		{
			name:       "switchover with a GTID gap stops the timeline",
			indexFile:  mustParseTestFile(t, "switchover-gtid-gap.yaml"),
			startGtid:  mustParseGtid(t, "0-11-39200"),
			targetTime: mustParseDate(t, "2026-12-07T12:40:00Z"),
			strictMode: false,
			wantPath: []string{
				"server-11/mariadb-repl-bin.000015",
				"server-11/mariadb-repl-bin.000016",
			},
			wantErr: false,
		},
		{
			name:       "switchover with a GTID gap stops the timeline - strict",
			indexFile:  mustParseTestFile(t, "switchover-gtid-gap.yaml"),
			startGtid:  mustParseGtid(t, "0-11-39200"),
			targetTime: mustParseDate(t, "2026-12-07T12:40:00Z"),
			strictMode: true,
			wantPath:   nil,
			wantErr:    true,
		},
		{
			name:       "switchover continues in another server once the demoted server has no further binlogs",
			indexFile:  mustParseTestFile(t, "switchover-closed-on-demotion.yaml"),
			startGtid:  mustParseGtid(t, "0-11-14960000"),
			targetTime: mustParseDate(t, "2026-12-07T10:45:00Z"),
			strictMode: true,
			wantPath: []string{
				"server-11/mariadb-repl-bin.000040",
				"server-11/mariadb-repl-bin.000041",
				"server-12/mariadb-repl-bin.000001",
				"server-12/mariadb-repl-bin.000002",
			},
			wantErr: false,
		}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binlogMetas, err := tt.indexFile.BuildTimeline(tt.startGtid, tt.targetTime, tt.strictMode, logr.Discard())
			if tt.wantErr {
				assert.Error(t, err, "expected error")
			} else {
				assert.NoError(t, err, "unexpected error")
				if diff := cmp.Diff(getBinlogTimeline(binlogMetas), tt.wantPath); diff != "" {
					t.Errorf("unexpected binlog timeline (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestErrNoBinlogs(t *testing.T) {
	binlogIndex := &BinlogIndex{
		APIVersion: BinlogIndexV1,
		Binlogs:    make(map[string][]BinlogMetadata),
	}
	startGtid := &mariadbrepl.Gtid{
		DomainID:   1,
		ServerID:   1,
		SequenceID: 1,
	}
	targetTime := time.Now()

	result, err := binlogIndex.BuildTimeline(startGtid, targetTime, false, logr.Discard())

	assert.Error(t, err)
	assert.True(t, errors.Is(err, ErrNoBinlogs))
	assert.Nil(t, result)
}

func mustParseTestFile(t *testing.T, file string) *BinlogIndex {
	t.Helper()
	testFile := filepath.Join("test", file)
	bytes, err := os.ReadFile(testFile)
	if err != nil {
		t.Fatalf("failed to parse test file %s: %v", testFile, err)
	}
	var bi BinlogIndex
	if err := yaml.Unmarshal(bytes, &bi); err != nil {
		t.Fatalf("failed to unmarshal test file %s: %v", testFile, err)
	}
	return &bi
}

func mustParseGtid(t *testing.T, s string) *mariadbrepl.Gtid {
	t.Helper()
	g, err := mariadbrepl.ParseGtid(s)
	if err != nil {
		t.Fatalf("failed to parse gtid %s: %v", s, err)
	}
	return g
}

func mustParseDate(t *testing.T, s string) time.Time {
	t.Helper()
	d, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("failed to parse date %s: %v", s, err)
	}
	return d
}

func getBinlogTimeline(binlogMetas []BinlogMetadata) []string {
	path := make([]string, len(binlogMetas))
	for i, binlogMeta := range binlogMetas {
		path[i] = binlogMeta.ObjectStoragePath()
	}
	return path
}

func TestObjectStoragePath(t *testing.T) {
	firstTime := metav1.NewTime(time.Date(2026, 10, 6, 8, 0, 0, 0, time.UTC))
	tests := map[string]struct {
		meta BinlogMetadata
		want string
	}{
		"legacy entry without object name keeps the filename key": {
			meta: BinlogMetadata{ServerId: 10, BinlogFilename: "mariadb-bin.000049", FirstTime: firstTime},
			want: "server-10/mariadb-bin.000049",
		},
		"new entry is keyed by filename and first event time": {
			meta: BinlogMetadata{
				ServerId:       10,
				BinlogFilename: "mariadb-bin.000049",
				FirstTime:      firstTime,
				ObjectName:     newObjectName("mariadb-bin.000049", firstTime),
			},
			want: "server-10/mariadb-bin.000049.1791273600",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := tt.meta.ObjectStoragePath(); got != tt.want {
				t.Errorf("ObjectStoragePath() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestBinlogIndexKeepsReusedFilenames(t *testing.T) {
	archived := BinlogMetadata{
		ServerId:       10,
		BinlogFilename: "mariadb-bin.000001",
		FirstTime:      metav1.NewTime(time.Date(2026, 7, 14, 18, 0, 0, 0, time.UTC)),
	}
	reused := BinlogMetadata{
		ServerId:       10,
		BinlogFilename: "mariadb-bin.000001",
		FirstTime:      metav1.NewTime(time.Date(2026, 10, 6, 8, 0, 0, 0, time.UTC)),
	}

	index := NewBinlogIndex()
	index.Add(10, archived)

	if !index.Exists(&archived) {
		t.Error("Exists() = false for the archived binlog, want true")
	}
	if index.Exists(&reused) {
		t.Error("Exists() = true for a new binlog that only reuses the filename, want false")
	}
}

func TestBinlogIndexRecognisesLegacyEntries(t *testing.T) {
	firstTime := metav1.NewTime(time.Date(2026, 10, 6, 8, 0, 0, 0, time.UTC))
	legacy := BinlogMetadata{ServerId: 10, BinlogFilename: "mariadb-bin.000049", FirstTime: firstTime}
	sameBinlogReparsed := BinlogMetadata{
		ServerId:       10,
		BinlogFilename: "mariadb-bin.000049",
		FirstTime:      firstTime,
		ObjectName:     "mariadb-bin.000049.1791273600",
	}

	index := NewBinlogIndex()
	index.Add(10, legacy)

	if !index.Exists(&sameBinlogReparsed) {
		t.Error("Exists() = false for a binlog already indexed under its legacy key, want true")
	}
}

func TestBuildTimelineNothingToReplay(t *testing.T) {
	tests := []struct {
		name       string
		startGtid  string
		strictMode bool
		wantErr    error
		wantPath   []string
	}{
		{
			name:      "start GTID is the last archived GTID",
			startGtid: "0-10-7",
			wantErr:   ErrNothingToReplay,
		},
		{
			name:       "start GTID is the last archived GTID - strict",
			startGtid:  "0-10-7",
			strictMode: true,
			wantErr:    ErrNothingToReplay,
		},
		{
			name:      "start GTID inside the last binlog still replays it",
			startGtid: "0-10-6",
			wantPath:  []string{"server-10/mariadb-repl-bin.000002"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binlogIndex := mustParseTestFile(t, "single-binlog.yaml")
			binlogs, err := binlogIndex.BuildTimeline(mustParseGtid(t, tt.startGtid), time.Now(), tt.strictMode, logr.Discard())
			if tt.wantErr != nil {
				assert.ErrorIs(t, err, tt.wantErr)
				assert.False(t, errors.Is(err, ErrNoBinlogs))
				assert.Nil(t, binlogs)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.wantPath, getBinlogTimeline(binlogs))
		})
	}
}
