// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// The 053 archive contains exactly the rows hashed by digestReverseTable,
// including marker-only rows. The source seal, return binding and subsequent
// v27/v28 releases and journals must be checked separately by the live reader.
type scyllaRecommissionBaseline struct {
	tables []catalogTable
	format int
	shapes map[string]recommissionRowShape
	rows   map[recommissionCoordinate]ScyllaMySQLReverseNativeRow
	bytes  int
	sealed bool

	// Set only after the two live scans agree and the closing offline check passes.
	tableIDs     map[string]gocql.UUID
	liveSnapshot reverseSourceSnapshot
}

type recommissionRowShape struct {
	columns []string
	keys    int
}

type recommissionCoordinate struct {
	table string
	key   [sha256.Size]byte
}

func newScyllaRecommissionBaseline() (*scyllaRecommissionBaseline, error) {
	tables, err := reverseSourceTablesForCatalog(catalogMySQLIssueDispatchVersion)
	if err != nil {
		return nil, err
	}
	b := &scyllaRecommissionBaseline{tables: tables, format: executionstorage.ScyllaMySQLReverseNativeIssueFormat,
		shapes: make(map[string]recommissionRowShape),
		rows:   make(map[recommissionCoordinate]ScyllaMySQLReverseNativeRow)}
	for _, table := range tables {
		keys, values, err := reverseSourceColumns(table)
		if err != nil {
			return nil, err
		}
		b.shapes[table.name] = recommissionRowShape{columns: append(keys, values...), keys: len(keys)}
	}
	return b, nil
}

func (b *scyllaRecommissionBaseline) coordinate(table string, columns []string, cells []reverseSourceCell) (recommissionCoordinate, error) {
	shape, ok := b.shapes[table]
	if !ok || len(cells) != len(columns) || !slices.Equal(columns, shape.columns) ||
		slices.ContainsFunc(cells[:shape.keys], func(cell reverseSourceCell) bool { return cell.data == nil }) {
		return recommissionCoordinate{}, errors.New("invalid ScyllaDB recommission native coordinates")
	}
	return recommissionCoordinate{table, reverseSourceRowDigest(cells[:shape.keys])}, nil
}

func recommissionCells(row ScyllaMySQLReverseNativeRow) []reverseSourceCell {
	cells := make([]reverseSourceCell, len(row.Cells))
	for i, data := range row.Cells {
		cells[i].data = data
	}
	return cells
}

func cloneRecommissionRow(row ScyllaMySQLReverseNativeRow) ScyllaMySQLReverseNativeRow {
	row.Columns = slices.Clone(row.Columns)
	row.Cells = slices.Clone(row.Cells)
	for i, data := range row.Cells {
		row.Cells[i] = slices.Clone(data)
	}
	return row
}

func (b *scyllaRecommissionBaseline) capture(input executionstorage.ScyllaMySQLNativeRow) error {
	row := ScyllaMySQLReverseNativeRow(input)
	if b.sealed || len(b.rows) >= reverseSourceMaxRows ||
		!scyllaReverseSupportedTable(row.Table) && row.Table != mysqlIssueDispatchImportTable &&
			row.Table != issueIndexTable && row.Table != issueCounterTable {
		return errors.New("unexpected ScyllaDB recommission archive row")
	}
	key, err := b.coordinate(row.Table, row.Columns, recommissionCells(row))
	if err != nil {
		return err
	}
	scope := row.text("scope")
	reportApproval := b.format == executionstorage.ScyllaMySQLReverseReportFormat && scope == mySQLScyllaReportApprovalScope
	if _, duplicate := b.rows[key]; duplicate || row.Table == mySQLHandoffTable && scope != mySQLHandoffScope && !reportApproval {
		return errors.New("duplicate or unexpected ScyllaDB recommission archive coordinate")
	}
	for _, data := range row.Cells {
		if len(data) > scyllaReverseMaxNativeBytes-b.bytes {
			return errors.New("ScyllaDB recommission archive exceeds its bounded native size")
		}
		b.bytes += len(data)
	}
	b.rows[key] = cloneRecommissionRow(row)
	return nil
}

// seal authenticates the old rows with the current physical table identities.
// Only after that check may the committed v27 image replace the old project
// in the expected live view. The caller derives image from the pinned SQL audit.
func (b *scyllaRecommissionBaseline) seal(keyspace string, ids map[string]gocql.UUID, snapshot string, image scyllaRestoreProjectImage) error {
	if b.sealed || validateKeyspace(keyspace) != nil || !validMySQLHistorySHA256(snapshot) || len(ids) != len(b.tables) {
		return errors.New("ScyllaDB recommission requires the exact sealed v26 snapshot and table identities")
	}
	old, err := b.coordinate(image.old.Table, image.old.Columns, recommissionCells(image.old))
	if err != nil {
		return err
	}
	restored, err := b.coordinate(image.new.Table, image.new.Columns, recommissionCells(image.new))
	if err != nil || old.table != projectTable || old != restored || sameRecommissionCells(image.old, image.new) {
		return errors.New("ScyllaDB recommission requires the distinct restored project at its original coordinate")
	}
	rows := make(map[string][][sha256.Size]byte)
	for key, row := range b.rows {
		rows[key.table] = append(rows[key.table], reverseSourceRowDigest(recommissionCells(row)))
	}
	if len(rows[projectTable]) != 1 || !sameRecommissionCells(b.rows[old], image.old) {
		return errors.New("ScyllaDB recommission project differs from its native backup")
	}
	header, err := reverseSourceSnapshotHeaderForFormat(keyspace, catalogMySQLIssueDispatchVersion, b.format)
	if err != nil {
		return err
	}
	hash := sha256.New()
	manifest := json.NewEncoder(hash)
	if err := manifest.Encode(header); err != nil {
		return err
	}
	seen := make(map[gocql.UUID]bool)
	for _, table := range b.tables {
		id := ids[table.name]
		if id == (gocql.UUID{}) || seen[id] {
			return errors.New("ScyllaDB recommission has missing or duplicate native table identities")
		}
		seen[id] = true
		digests := rows[table.name] // Empty tables were encoded as JSON null.
		slices.SortFunc(digests, func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
		if err := manifest.Encode(reverseSourceSnapshotTable(catalogMySQLIssueDispatchVersion, table, id, digests)); err != nil {
			return err
		}
	}
	if hex.EncodeToString(hash.Sum(nil)) != snapshot {
		return errors.New("ScyllaDB recommission archive or physical tables differ from the sealed native snapshot")
	}
	b.rows[old] = cloneRecommissionRow(image.new)
	b.sealed = true
	return nil
}

func sameRecommissionCells(row, other ScyllaMySQLReverseNativeRow) bool {
	return slices.EqualFunc(row.Cells, other.Cells, func(a, b []byte) bool {
		return (a == nil) == (b == nil) && bytes.Equal(a, b)
	})
}

type scyllaRecommissionScan struct {
	baseline *scyllaRecommissionBaseline
	seen     map[recommissionCoordinate]bool
	matched  int
}

func (b *scyllaRecommissionBaseline) scan() *scyllaRecommissionScan {
	return &scyllaRecommissionScan{baseline: b, seen: make(map[recommissionCoordinate]bool)}
}

// A false result without error is a new coordinate. It still requires an
// independent positive scope and execution-history check by the live reader.
func (s *scyllaRecommissionScan) match(table string, columns []string, cells []reverseSourceCell) (bool, error) {
	if !s.baseline.sealed || len(s.seen) >= reverseSourceMaxRows {
		return false, errors.New("unverified or oversized ScyllaDB recommission scan")
	}
	key, err := s.baseline.coordinate(table, columns, cells)
	if err != nil {
		return false, err
	}
	if s.seen[key] {
		return false, errors.New("duplicate ScyllaDB recommission live coordinate")
	}
	s.seen[key] = true
	expected, found := s.baseline.rows[key]
	if !found {
		return false, nil
	}
	for i, cell := range cells {
		if (cell.data == nil) != (expected.Cells[i] == nil) || !bytes.Equal(cell.data, expected.Cells[i]) {
			return true, errors.New("ScyllaDB recommission found changed historical native data")
		}
	}
	s.matched++
	return true, nil
}

func (s *scyllaRecommissionScan) finish() error {
	if !s.baseline.sealed || s.matched != len(s.baseline.rows) {
		return errors.New("ScyllaDB recommission could not confirm every original native row")
	}
	return nil
}
