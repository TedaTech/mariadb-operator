package replication

import (
	"reflect"
	"testing"

	"github.com/go-logr/logr"
)

func TestParseGtid(t *testing.T) {
	logger := logr.Discard()

	tests := []struct {
		name         string
		input        string
		gtidDomainId uint32
		wantGtid     *Gtid
		wantErr      bool
	}{
		{
			name:         "empty",
			input:        "",
			gtidDomainId: 0,
			wantGtid:     nil,
			wantErr:      true,
		},
		{
			name:         "invalid",
			input:        "foo",
			gtidDomainId: 0,
			wantGtid:     nil,
			wantErr:      true,
		},
		{
			name:     "too few parts",
			input:    "1-2",
			wantGtid: nil,
			wantErr:  true,
		},
		{
			name:     "too many parts",
			input:    "1-2-3-4",
			wantGtid: nil,
			wantErr:  true,
		},
		{
			name:     "non-numeric domain",
			input:    "a-2-3",
			wantGtid: nil,
			wantErr:  true,
		},
		{
			name:     "non-numeric server",
			input:    "1-b-3",
			wantGtid: nil,
			wantErr:  true,
		},
		{
			name:     "non-numeric sequence",
			input:    "1-2-c",
			wantGtid: nil,
			wantErr:  true,
		},
		{
			name:         "all zero",
			input:        "0-0-0",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   0,
				SequenceID: 0,
			},
			wantErr: false,
		},
		{
			name:         "valid",
			input:        "0-2001-48431",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   2001,
				SequenceID: 48431,
			},
			wantErr: false,
		},
		{
			name:         "max values",
			input:        "0-4294967295-18446744073709551615",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   4294967295,
				SequenceID: 18446744073709551615,
			},
			wantErr: false,
		},
		{
			name:         "multiple GTID, some invalid",
			input:        "2-a-48438,0-2001-48431,1-2101-48436",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   2001,
				SequenceID: 48431,
			},
			wantErr: false,
		},
		{
			name:         "multiple GTID, some empty",
			input:        ",0-2002-48432",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   2002,
				SequenceID: 48432,
			},
			wantErr: false,
		},
		{
			name:         "multiple GTID from same domain",
			input:        "0-2001-48431,0-2002-48432",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   2001,
				SequenceID: 48431,
			},
			wantErr: false,
		},
		{
			name:         "1. multiple GTID from different domains",
			input:        "2-2201-48438,1-2101-48436,0-2001-48431",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   2001,
				SequenceID: 48431,
			},
			wantErr: false,
		},
		{
			name:         "2. multiple GTID from different domains",
			input:        "0-2001-48431,2-2201-48438,1-2101-48436",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   2001,
				SequenceID: 48431,
			},
			wantErr: false,
		},
		{
			name:         "3. multiple GTID from different domains",
			input:        "2-2201-48438,0-2001-48431,1-2101-48436",
			gtidDomainId: 0,
			wantGtid: &Gtid{
				DomainID:   0,
				ServerID:   2001,
				SequenceID: 48431,
			},
			wantErr: false,
		},
		{
			name:         "multiple GTID from different domains using non default domain",
			input:        "2-2201-48438,1-2101-48436,0-2001-48431",
			gtidDomainId: 1,
			wantGtid: &Gtid{
				DomainID:   1,
				ServerID:   2101,
				SequenceID: 48436,
			},
			wantErr: false,
		},
		{
			name:         "domain not found",
			input:        "2-2201-48438,1-2101-48436,0-2001-48431",
			gtidDomainId: 5,
			wantGtid:     nil,
			wantErr:      true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseGtidWithDomainId(tc.input, tc.gtidDomainId, logger)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for input %q, got nil and result %#v", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for input %q: %v", tc.input, err)
			}
			//nolint:staticcheck
			if got == nil {
				t.Fatalf("expected non-nil result for input %q", tc.input)
			}
			//nolint:staticcheck
			if got.DomainID != tc.wantGtid.DomainID || got.ServerID != tc.wantGtid.ServerID || got.SequenceID != tc.wantGtid.SequenceID {
				t.Fatalf("parse mismatch for input %q: got %+v, want %+v", tc.input, got, tc.wantGtid)
			}
		})
	}
}

func TestParseRawGtidInMetaFile(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantGtid string
		wantErr  bool
	}{
		{
			name:    "empty file",
			input:   "",
			wantErr: true,
		},
		{
			name:    "one field only",
			input:   "mariadb-repl-bin.000003",
			wantErr: true,
		},
		{
			name:    "two fields only",
			input:   "mariadb-repl-bin.000004 456",
			wantErr: true,
		},
		{
			name:     "valid format",
			input:    "mariadb-repl-bin.000001 335 0-10-9",
			wantGtid: "0-10-9",
			wantErr:  false,
		},
		{
			name:     "extra spaces and newline",
			input:    "  mariadb-repl-bin.000002   123    1-2-3  \n",
			wantGtid: "1-2-3",
			wantErr:  false,
		},
		{
			name:     "tabs between fields",
			input:    "bin\t12\t2-3-4",
			wantGtid: "2-3-4",
			wantErr:  false,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseRawGtidInMetaFile([]byte(tc.input))
			if tc.wantErr && err == nil {
				t.Fatal("error expected, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.wantGtid {
				t.Fatalf("gtid mismatch: want=%q got=%q", tc.wantGtid, got)
			}
		})
	}
}

func TestMergeByDomain(t *testing.T) {
	tests := []struct {
		name  string
		gtids [][]Gtid
		want  []Gtid
	}{
		{
			name:  "empty",
			gtids: nil,
			want:  []Gtid{},
		},
		{
			name: "disjoint domains",
			gtids: [][]Gtid{
				{{DomainID: 0, ServerID: 1, SequenceID: 6}},
				{{DomainID: 10, ServerID: 2, SequenceID: 8}},
			},
			want: []Gtid{
				{DomainID: 0, ServerID: 1, SequenceID: 6},
				{DomainID: 10, ServerID: 2, SequenceID: 8},
			},
		},
		{
			name: "same domain, last one wins",
			gtids: [][]Gtid{
				{{DomainID: 0, ServerID: 1, SequenceID: 6}},
				{{DomainID: 0, ServerID: 1, SequenceID: 3}, {DomainID: 10, ServerID: 2, SequenceID: 8}},
			},
			want: []Gtid{
				{DomainID: 0, ServerID: 1, SequenceID: 3},
				{DomainID: 10, ServerID: 2, SequenceID: 8},
			},
		},
		{
			name: "sorted by domain",
			gtids: [][]Gtid{
				{{DomainID: 10, ServerID: 2, SequenceID: 8}, {DomainID: 0, ServerID: 1, SequenceID: 6}},
			},
			want: []Gtid{
				{DomainID: 0, ServerID: 1, SequenceID: 6},
				{DomainID: 10, ServerID: 2, SequenceID: 8},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			merged := MergeByDomain(tt.gtids...)
			if !reflect.DeepEqual(merged, tt.want) {
				t.Errorf("unexpected merge: got %v, want %v", merged, tt.want)
			}
		})
	}
}

func TestGtidsOutsideHistory(t *testing.T) {
	gtid := func(domain, server uint32, sequence uint64) Gtid {
		return Gtid{DomainID: domain, ServerID: server, SequenceID: sequence}
	}
	tests := []struct {
		name    string
		gtids   []Gtid
		history []Gtid
		want    []Gtid
	}{
		{
			name:    "behind on the same server",
			gtids:   []Gtid{gtid(0, 10, 5)},
			history: []Gtid{gtid(0, 10, 8)},
			want:    nil,
		},
		{
			name:    "equal",
			gtids:   []Gtid{gtid(0, 10, 8)},
			history: []Gtid{gtid(0, 10, 8)},
			want:    nil,
		},
		{
			name:    "ahead on the same server",
			gtids:   []Gtid{gtid(0, 10, 15117498)},
			history: []Gtid{gtid(0, 10, 15117301)},
			want:    []Gtid{gtid(0, 10, 15117498)},
		},
		{
			name:    "errant transaction of another server behind the primary",
			gtids:   []Gtid{gtid(0, 11, 5819)},
			history: []Gtid{gtid(0, 10, 5900)},
			want:    []Gtid{gtid(0, 11, 5819)},
		},
		{
			name:    "errant transaction at the sequence the primary also used",
			gtids:   []Gtid{gtid(0, 11, 5900)},
			history: []Gtid{gtid(0, 10, 5900)},
			want:    []Gtid{gtid(0, 11, 5900)},
		},
		{
			name:    "errant transaction past the last primary term of its server",
			gtids:   []Gtid{gtid(0, 11, 5819)},
			history: []Gtid{gtid(0, 10, 5900), gtid(0, 11, 5818)},
			want:    []Gtid{gtid(0, 11, 5819)},
		},
		{
			name:    "transaction of a previous primary term",
			gtids:   []Gtid{gtid(0, 11, 5818)},
			history: []Gtid{gtid(0, 10, 5900), gtid(0, 11, 5818)},
			want:    nil,
		},
		{
			name:    "same server behind the primary but past its own record",
			gtids:   []Gtid{gtid(0, 10, 9)},
			history: []Gtid{gtid(0, 10, 8), gtid(0, 11, 20)},
			want:    []Gtid{gtid(0, 10, 9)},
		},
		{
			name:    "domain unknown to the history",
			gtids:   []Gtid{gtid(0, 10, 3), gtid(1, 11, 2)},
			history: []Gtid{gtid(0, 10, 3)},
			want:    []Gtid{gtid(1, 11, 2)},
		},
		{
			name:    "multiple domains with an errant one",
			gtids:   []Gtid{gtid(0, 10, 100), gtid(1, 12, 50)},
			history: []Gtid{gtid(0, 10, 120), gtid(1, 10, 60)},
			want:    []Gtid{gtid(1, 12, 50)},
		},
		{
			name:    "multiple domains in history",
			gtids:   []Gtid{gtid(0, 10, 100), gtid(1, 12, 50)},
			history: []Gtid{gtid(0, 10, 120), gtid(1, 12, 50), gtid(1, 10, 60)},
			want:    nil,
		},
		{
			name:    "empty history",
			gtids:   []Gtid{gtid(0, 10, 3)},
			history: nil,
			want:    []Gtid{gtid(0, 10, 3)},
		},
		{
			name:    "no GTIDs",
			gtids:   nil,
			history: []Gtid{gtid(0, 10, 3)},
			want:    nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := GtidsOutsideHistory(tt.gtids, tt.history)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("unexpected GTIDs outside history: got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGtidGapFrom(t *testing.T) {
	gtid := func(domain, server uint32, sequence uint64) Gtid {
		return Gtid{DomainID: domain, ServerID: server, SequenceID: sequence}
	}
	tests := []struct {
		name         string
		primary      []Gtid
		replica      []Gtid
		wantBehind   map[uint32]uint64
		wantErrant   []Gtid
		wantInSync   bool
		transactions uint64
	}{
		{
			name:       "equal",
			primary:    []Gtid{gtid(0, 10, 15117498)},
			replica:    []Gtid{gtid(0, 10, 15117498)},
			wantInSync: true,
		},
		{
			name:         "behind",
			primary:      []Gtid{gtid(0, 10, 15215341)},
			replica:      []Gtid{gtid(0, 10, 15117498)},
			wantBehind:   map[uint32]uint64{0: 97843},
			transactions: 97843,
		},
		{
			name:         "behind a primary that took over the domain",
			primary:      []Gtid{gtid(0, 11, 120)},
			replica:      []Gtid{gtid(0, 10, 100)},
			wantBehind:   map[uint32]uint64{0: 20},
			transactions: 20,
		},
		{
			name:         "multi-domain, one domain behind and one missing",
			primary:      []Gtid{gtid(0, 10, 50), gtid(1, 20, 7), gtid(2, 30, 3)},
			replica:      []Gtid{gtid(0, 10, 50), gtid(1, 20, 4)},
			wantBehind:   map[uint32]uint64{1: 3, 2: 3},
			transactions: 6,
		},
		{
			name:       "errant: ahead of the primary in a domain",
			primary:    []Gtid{gtid(0, 10, 50)},
			replica:    []Gtid{gtid(0, 11, 51)},
			wantErrant: []Gtid{gtid(0, 11, 51)},
		},
		{
			name:       "errant: a domain the primary never wrote",
			primary:    []Gtid{gtid(0, 10, 50)},
			replica:    []Gtid{gtid(0, 10, 50), gtid(5, 11, 2)},
			wantErrant: []Gtid{gtid(5, 11, 2)},
		},
		{
			name:         "behind in one domain and errant in another",
			primary:      []Gtid{gtid(0, 10, 50), gtid(1, 20, 9)},
			replica:      []Gtid{gtid(0, 10, 40), gtid(1, 21, 10)},
			wantBehind:   map[uint32]uint64{0: 10},
			wantErrant:   []Gtid{gtid(1, 21, 10)},
			transactions: 10,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gap := GtidGapFrom(tt.primary, tt.replica)
			if len(tt.wantBehind) == 0 {
				if len(gap.Behind) != 0 {
					t.Errorf("unexpected behind: got %v, want none", gap.Behind)
				}
			} else if !reflect.DeepEqual(gap.Behind, tt.wantBehind) {
				t.Errorf("unexpected behind: got %v, want %v", gap.Behind, tt.wantBehind)
			}
			if !reflect.DeepEqual(gap.Errant, tt.wantErrant) {
				t.Errorf("unexpected errant: got %v, want %v", gap.Errant, tt.wantErrant)
			}
			if got := gap.InSync(); got != tt.wantInSync {
				t.Errorf("unexpected InSync: got %v, want %v", got, tt.wantInSync)
			}
			if got := gap.BehindTransactions(); got != tt.transactions {
				t.Errorf("unexpected behind transactions: got %d, want %d", got, tt.transactions)
			}
		})
	}
}

func TestParseGtidGap(t *testing.T) {
	gap, err := ParseGtidGap("0-10-15215341,1-20-7", "0-10-15117498,1-20-7")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := map[uint32]uint64{0: 97843}; !reflect.DeepEqual(gap.Behind, want) {
		t.Errorf("unexpected behind: got %v, want %v", gap.Behind, want)
	}
	if want := "97843 transactions behind in domain 0 (0-10-15117498 of 0-10-15215341)"; gap.String() != want {
		t.Errorf("unexpected description: got %q, want %q", gap.String(), want)
	}

	gap, err = ParseGtidGap("0-10-5", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := map[uint32]uint64{0: 5}; !reflect.DeepEqual(gap.Behind, want) {
		t.Errorf("an empty replica position must be behind every primary domain: got %v, want %v", gap.Behind, want)
	}

	gap, err = ParseGtidGap("", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !gap.InSync() {
		t.Errorf("two empty positions must be in sync, got %v", gap)
	}

	if _, err := ParseGtidGap("nonsense", "0-10-5"); err == nil {
		t.Error("expected an error parsing an invalid primary position")
	}
}

func TestAdvanceToBackupGtid(t *testing.T) {
	tests := []struct {
		name       string
		gtidPos    string
		backupGtid string
		want       string
		wantErr    bool
	}{
		{
			name:       "empty position starts at the backup",
			gtidPos:    "",
			backupGtid: "0-10-57",
			want:       "0-10-57",
		},
		{
			name:       "stale position of the backup domain is advanced",
			gtidPos:    "0-10-12",
			backupGtid: "0-10-57",
			want:       "0-10-57",
		},
		{
			name:       "position past the backup is kept",
			gtidPos:    "0-10-80",
			backupGtid: "0-10-57",
			want:       "0-10-80",
		},
		{
			name:       "other domains are kept",
			gtidPos:    "1-20-3",
			backupGtid: "0-10-57",
			want:       "0-10-57,1-20-3",
		},
		{
			name:       "other domains are kept while the backup domain advances",
			gtidPos:    "0-10-12,1-20-3",
			backupGtid: "0-10-57",
			want:       "0-10-57,1-20-3",
		},
		{
			name:       "invalid backup GTID",
			gtidPos:    "0-10-12",
			backupGtid: "0-10",
			wantErr:    true,
		},
		{
			name:       "invalid position",
			gtidPos:    "0-x-12",
			backupGtid: "0-10-57",
			wantErr:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := AdvanceToBackupGtid(tt.gtidPos, tt.backupGtid)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("AdvanceToBackupGtid(%q, %q) = %q, want %q", tt.gtidPos, tt.backupGtid, got, tt.want)
			}
		})
	}
}
