package replication

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
)

// compile-time interface assertions
var (
	_ encoding.TextMarshaler   = (*Gtid)(nil)
	_ encoding.TextUnmarshaler = (*Gtid)(nil)
	_ json.Marshaler           = (*Gtid)(nil)
	_ json.Unmarshaler         = (*Gtid)(nil)
)

// Gtid is a Global Transaction ID. See: https://mariadb.com/docs/server/ha-and-performance/standard-replication/gtid#implementation.
// +kubebuilder:validation:Type=string
type Gtid struct {
	DomainID   uint32
	ServerID   uint32
	SequenceID uint64
}

func (g *Gtid) String() string {
	return fmt.Sprintf("%d-%d-%d", g.DomainID, g.ServerID, g.SequenceID)
}

func (g *Gtid) MarshalText() ([]byte, error) {
	if g == nil {
		return nil, nil
	}
	return []byte(g.String()), nil
}

func (g *Gtid) UnmarshalText(text []byte) error {
	if g == nil {
		return fmt.Errorf("nil Gtid receiver")
	}
	if len(text) == 0 {
		return fmt.Errorf("empty GTID text")
	}
	parsed, err := ParseGtid(string(text))
	if err != nil {
		return err
	}
	*g = *parsed
	return nil
}

func (g *Gtid) MarshalJSON() ([]byte, error) {
	if g == nil {
		return []byte("null"), nil
	}
	return json.Marshal(g.String())
}

func (g *Gtid) UnmarshalJSON(data []byte) error {
	if g == nil {
		return fmt.Errorf("nil Gtid receiver")
	}
	if len(data) == 0 || string(data) == "null" {
		*g = Gtid{}
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("gtid: expected JSON string or null: %w", err)
	}
	parsed, err := ParseGtid(s)
	if err != nil {
		return err
	}
	*g = *parsed
	return nil
}

func (g *Gtid) LessThan(o *Gtid) (bool, error) {
	if g == nil || o == nil {
		return false, nil
	}
	if g.DomainID != o.DomainID {
		return false, fmt.Errorf("domain IDs are different (%d and %d). Not comparable", g.DomainID, o.DomainID)
	}
	return g.SequenceID < o.SequenceID, nil
}

func (g *Gtid) Equal(o *Gtid) bool {
	if g == nil || o == nil {
		return false
	}
	return g.DomainID == o.DomainID &&
		g.ServerID == o.ServerID &&
		g.SequenceID == o.SequenceID
}

func (g *Gtid) GreaterThan(o *Gtid) (bool, error) {
	if g == nil || o == nil {
		return false, nil
	}
	if g.DomainID != o.DomainID {
		return false, fmt.Errorf("domain IDs are different (%d and %d). Not comparable", g.DomainID, o.DomainID)
	}
	return g.SequenceID > o.SequenceID, nil
}

// Diff returns the sequence difference between the current GTID and the one provided as argument.
// If the GTID provided as argument is older than the current GTID, -1 is returned.
// Otherwise the sequence difference is returned.
func (g *Gtid) Diff(o *Gtid) (int, error) {
	if g == nil || o == nil {
		return 0, nil
	}
	if g.DomainID != o.DomainID {
		return 0, fmt.Errorf("domain IDs are different (%d and %d). Not comparable", g.DomainID, o.DomainID)
	}
	if o.SequenceID <= g.SequenceID {
		return -1, nil
	}
	return int(o.SequenceID - g.SequenceID), nil
}

func ParseGtidWithDomainId(rawGtid string, domainId uint32, logger logr.Logger) (*Gtid, error) {
	if !strings.Contains(rawGtid, ",") {
		return ParseGtid(rawGtid)
	}
	parts := strings.Split(rawGtid, ",")

	for _, part := range parts {
		rawGtid = strings.TrimSpace(part)
		if part == "" {
			logger.Info("Ignoring empty GTID")
			continue
		}

		gtid, err := ParseGtid(rawGtid)
		if err != nil {
			logger.Error(err, "Error parsing GTID", "gtid", rawGtid)
			continue
		}
		if gtid.DomainID == domainId {
			return gtid, nil
		}
	}
	return nil, fmt.Errorf("GTID for domain ID %d not found", domainId)
}

func ParseGtid(rawGtid string) (*Gtid, error) {
	if rawGtid == "" {
		return nil, fmt.Errorf("empty GTID string")
	}
	parts := strings.Split(rawGtid, "-")
	if len(parts) != 3 {
		return nil, fmt.Errorf("invalid GTID format: expected 3 parts (domain-server-sequence), got %d", len(parts))
	}

	domainID, err := strconv.ParseUint(parts[0], 10, 32)
	if err != nil {
		return nil, fmt.Errorf("invalid domain ID: %v", err)
	}
	serverID, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return nil, fmt.Errorf("invalid server ID: %v", err)
	}
	sequenceID, err := strconv.ParseUint(parts[2], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid sequence ID: %v", err)
	}

	return &Gtid{
		DomainID:   uint32(domainID),
		ServerID:   uint32(serverID),
		SequenceID: sequenceID,
	}, nil
}

// ParseGtidInMetadataFile extracts the raw GTID from a mariadb-operator.info file.
// Example line: "mariadb-repl-bin.000001 335 0-10-9"
func ParseRawGtidInMetaFile(fileBytes []byte) (string, error) {
	trimmed := bytes.TrimSpace(fileBytes)
	if len(trimmed) == 0 {
		return "", errors.New("file is empty")
	}
	parts := strings.Fields(string(trimmed))
	if len(parts) < 3 {
		return "", errors.New("unexpected file format, expected at least 3 fields")
	}
	return parts[2], nil
}

func ParseAllGtids(rawGtid string) ([]Gtid, error) {
	if rawGtid == "" {
		return nil, errors.New("input raw GTID must be set")
	}
	if !strings.Contains(rawGtid, ",") {
		gtid, err := ParseGtid(rawGtid)
		if err != nil {
			return nil, fmt.Errorf("error parsing GTID %s: %v", rawGtid, err)
		}
		return []Gtid{*gtid}, nil
	}
	var gtids []Gtid

	for rawPart := range strings.SplitSeq(rawGtid, ",") {
		part := strings.TrimSpace(rawPart)
		if part == "" {
			continue
		}
		gtid, err := ParseGtid(part)
		if err != nil {
			return nil, fmt.Errorf("error parsing GTID %s: %v", part, err)
		}
		gtids = append(gtids, *gtid)
	}
	return gtids, nil
}

func FilterByDomain(gtids []Gtid, keepDomains ...uint32) []Gtid {
	var filtered []Gtid
	keepMap := make(map[uint32]bool)
	for _, d := range keepDomains {
		keepMap[d] = true
	}

	for _, g := range gtids {
		if keepMap[g.DomainID] {
			filtered = append(filtered, g)
		}
	}
	return filtered
}

func GtidsToString(gtids ...Gtid) string {
	if len(gtids) == 0 {
		return ""
	}
	gtidStrings := make([]string, len(gtids))
	for i, g := range gtids {
		gtidStrings[i] = g.String()
	}
	return strings.Join(gtidStrings, ",")
}

// MergeByDomain merges the given GTIDs by replication domain, the last GTID for a given domain
// taking precedence over the previous ones. The result is sorted by domain to keep it deterministic.
func MergeByDomain(gtids ...[]Gtid) []Gtid {
	byDomain := make(map[uint32]Gtid)
	for _, list := range gtids {
		for _, gtid := range list {
			byDomain[gtid.DomainID] = gtid
		}
	}

	union := make([]Gtid, 0, len(byDomain))
	for _, gtid := range byDomain {
		union = append(union, gtid)
	}
	sort.Slice(union, func(i, j int) bool {
		return union[i].DomainID < union[j].DomainID
	})
	return union
}

func GtidsOutsideHistory(gtids, history []Gtid) []Gtid {
	var outside []Gtid
	for _, gtid := range gtids {
		if !isInHistory(gtid, history) {
			outside = append(outside, gtid)
		}
	}
	return outside
}

func isInHistory(gtid Gtid, history []Gtid) bool {
	for _, known := range history {
		if known.DomainID == gtid.DomainID && known.ServerID == gtid.ServerID && known.SequenceID >= gtid.SequenceID {
			return true
		}
	}
	return false
}

// GtidGap is how far a replica's GTID position is from the primary's, per replication domain.
type GtidGap struct {
	// Behind is the number of transactions the replica lacks, by domain.
	Behind map[uint32]uint64
	// Errant are the replica GTIDs the primary's position does not reach: a higher sequence in a domain, or a domain
	// the primary never wrote.
	Errant []Gtid

	primary map[uint32]Gtid
	replica map[uint32]Gtid
}

// GtidGapFrom compares a replica position with the primary's, domain by domain. Sequence numbers are compared
// regardless of server_id, as a domain's sequence keeps increasing across primaries.
func GtidGapFrom(primary, replica []Gtid) GtidGap {
	gap := GtidGap{
		Behind:  make(map[uint32]uint64),
		primary: make(map[uint32]Gtid),
		replica: make(map[uint32]Gtid),
	}
	for _, gtid := range primary {
		gap.primary[gtid.DomainID] = gtid
	}
	for _, gtid := range replica {
		gap.replica[gtid.DomainID] = gtid
	}
	for domain, primaryGtid := range gap.primary {
		replicaGtid, ok := gap.replica[domain]
		if !ok {
			gap.Behind[domain] = primaryGtid.SequenceID
			continue
		}
		if replicaGtid.SequenceID < primaryGtid.SequenceID {
			gap.Behind[domain] = primaryGtid.SequenceID - replicaGtid.SequenceID
		}
	}
	for _, replicaGtid := range MergeByDomain(replica) {
		primaryGtid, ok := gap.primary[replicaGtid.DomainID]
		if !ok || replicaGtid.SequenceID > primaryGtid.SequenceID {
			gap.Errant = append(gap.Errant, replicaGtid)
		}
	}
	return gap
}

// ParseGtidGap compares two raw GTID positions, such as the primary's gtid_binlog_pos and a replica's gtid_current_pos.
// An empty position has no GTIDs.
func ParseGtidGap(primaryPos, replicaPos string) (GtidGap, error) {
	var positions [2][]Gtid
	for i, pos := range []string{primaryPos, replicaPos} {
		if pos == "" {
			continue
		}
		gtids, err := ParseAllGtids(pos)
		if err != nil {
			return GtidGap{}, fmt.Errorf("error parsing GTID position %q: %v", pos, err)
		}
		positions[i] = gtids
	}
	return GtidGapFrom(positions[0], positions[1]), nil
}

// InSync reports whether the replica has every primary transaction and none the primary lacks.
func (g GtidGap) InSync() bool {
	return len(g.Behind) == 0 && len(g.Errant) == 0
}

// BehindTransactions is the number of transactions the replica lacks, over all domains.
func (g GtidGap) BehindTransactions() uint64 {
	var total uint64
	for _, behind := range g.Behind {
		total += behind
	}
	return total
}

func (g GtidGap) String() string {
	domains := make([]uint32, 0, len(g.Behind))
	for domain := range g.Behind {
		domains = append(domains, domain)
	}
	sort.Slice(domains, func(i, j int) bool { return domains[i] < domains[j] })

	var parts []string
	for _, domain := range domains {
		primaryGtid := g.primary[domain]
		replicaPos := "nothing"
		if replicaGtid, ok := g.replica[domain]; ok {
			replicaPos = replicaGtid.String()
		}
		parts = append(parts, fmt.Sprintf("%d transactions behind in domain %d (%s of %s)",
			g.Behind[domain], domain, replicaPos, primaryGtid.String()))
	}
	if len(g.Errant) > 0 {
		parts = append(parts, fmt.Sprintf("errant %s", GtidsToString(g.Errant...)))
	}
	if len(parts) == 0 {
		return "in sync"
	}
	return strings.Join(parts, "; ")
}

func AdvanceToBackupGtid(gtidPos, backupGtid string) (string, error) {
	backup, err := ParseGtid(backupGtid)
	if err != nil {
		return "", fmt.Errorf("error parsing backup GTID %s: %v", backupGtid, err)
	}
	if gtidPos == "" {
		return backup.String(), nil
	}
	current, err := ParseAllGtids(gtidPos)
	if err != nil {
		return "", fmt.Errorf("error parsing GTID position %s: %v", gtidPos, err)
	}
	for _, gtid := range current {
		if gtid.DomainID == backup.DomainID && gtid.SequenceID >= backup.SequenceID {
			return GtidsToString(MergeByDomain(current)...), nil
		}
	}
	return GtidsToString(MergeByDomain(current, []Gtid{*backup})...), nil
}
