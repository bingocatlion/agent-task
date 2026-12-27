// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const reverseSourceMaxRows = executionstorage.ScyllaMySQLReverseMaxNativeRows

type reverseSourceSnapshot struct {
	rows   int
	digest string
}

// reverseSourceTables describes the legacy v25 snapshot.
func reverseSourceTables() ([]catalogTable, error) {
	return reverseSourceTablesForCatalog(mySQLReverseSourceCatalog)
}

func reverseSourceCatalogPlan(version int) ([]catalogMigration, error) {
	plan, err := readCatalogPlan()
	if err != nil || len(plan) != mySQLReverseSourceCatalog {
		return nil, errors.New("ScyllaDB reverse source requires the exact audited v25 execution catalog")
	}
	switch version {
	case mySQLReverseSourceCatalog:
		return plan, nil
	case catalogMySQLIssueDispatchVersion:
		return readMySQLIssueDispatchCatalogPlan(plan)
	default:
		return nil, errors.New("unsupported ScyllaDB reverse source catalog version")
	}
}

func reverseSourceTablesForCatalog(version int) ([]catalogTable, error) {
	plan, err := reverseSourceCatalogPlan(version)
	if err != nil {
		return nil, err
	}
	var tables []catalogTable
	for _, step := range plan {
		for _, table := range step.tables {
			shape := catalogTableShapes(table, plan, version, false)[0]
			if shape.ttl != 0 {
				return nil, errors.New("ScyllaDB reverse source cannot include a table with a default TTL")
			}
			tables = append(tables, shape)
		}
	}
	slices.SortFunc(tables, func(a, b catalogTable) int { return strings.Compare(a.name, b.name) })
	return tables, nil
}

func (target *mySQLScyllaTarget) readOfflineReverseSnapshot(ctx context.Context, project string, version, format int, tables []catalogTable,
) (MySQLScyllaReverseSourceReceipt, error) {
	var zero MySQLScyllaReverseSourceReceipt
	keyspace := target.candidate.Administrator.Keyspace
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, table.name)
	}
	if err := target.checkReverseSnapshotOffline(ctx, project, version, names); err != nil {
		return zero, err
	}
	before, err := target.digestReverseSnapshotForFormat(ctx, version, format, tables, nil)
	if err != nil {
		return zero, err
	}
	after, err := target.digestReverseSnapshotForFormat(ctx, version, format, tables, nil)
	if err != nil {
		return zero, err
	}
	if before != after {
		return zero, errors.New("ScyllaDB reverse source changed between independent snapshot scans")
	}
	if err := target.checkReverseSnapshotOffline(ctx, project, version, names); err != nil {
		return zero, err
	}
	return MySQLScyllaReverseSourceReceipt{Kind: mySQLReverseSourceKind, Version: format, Scope: mySQLReverseSourceScope,
		Keyspace: keyspace, CatalogVersion: version, Tables: len(tables), Rows: before.rows, NativeSnapshotSHA256: before.digest}, nil
}

func defaultReverseSourceFormat(catalogVersion int) int {
	switch catalogVersion {
	case mySQLReverseSourceCatalog:
		return mySQLReverseSourceLegacyFormat
	case catalogMySQLIssueDispatchVersion:
		return executionstorage.ScyllaMySQLReverseIssueDispatchFormat
	default:
		return 0
	}
}

func (target *mySQLScyllaTarget) checkReverseSnapshotOffline(ctx context.Context, project string, version int, tables []string) error {
	audit, err := AuditCatalog(ctx, target.runs.session, target.candidate.Administrator.Keyspace)
	if err != nil || audit.Version != version || audit.TargetVersion != version || len(audit.Pending) != 0 || len(audit.Attempts) != 0 {
		if version == mySQLReverseSourceCatalog {
			return errors.New("ScyllaDB reverse source requires the exact audited v25 execution catalog")
		}
		return errors.New("ScyllaDB reverse source requires the exact audited v26 Issue dispatch catalog")
	}
	if version == catalogMySQLIssueDispatchVersion &&
		(len(audit.History) != version || audit.History[version-1].Filename != mysqlIssueDispatchCatalogFile) {
		return errors.New("ScyllaDB reverse source catalog is missing its exact v26 Issue dispatch release")
	}
	if err := target.checkHandoffOffline(ctx, "reverse source", tables); err != nil {
		return err
	}
	return target.checkSingleHandoffProject(ctx, project)
}

func (target *mySQLScyllaTarget) digestReverseSnapshot(ctx context.Context, tables []catalogTable, capture scyllaReverseRowCapture) (reverseSourceSnapshot, error) {
	return target.digestReverseSnapshotForCatalog(ctx, mySQLReverseSourceCatalog, tables, capture)
}

func reverseSourceSnapshotHeader(keyspace string, version int) ([]any, error) {
	return reverseSourceSnapshotHeaderForFormat(keyspace, version, defaultReverseSourceFormat(version))
}

func reverseSourceSnapshotHeaderForFormat(keyspace string, version, format int) ([]any, error) {
	if version == mySQLReverseSourceCatalog && format == mySQLReverseSourceLegacyFormat {
		return []any{"scylladb-reverse-native-cells-v1", keyspace, version}, nil
	}
	if version != catalogMySQLIssueDispatchVersion {
		return nil, errors.New("unsupported ScyllaDB reverse source snapshot catalog or format")
	}
	var digestFormat string
	switch format {
	case executionstorage.ScyllaMySQLReverseIssueDispatchFormat:
		digestFormat = "scylladb-reverse-native-cells-v2"
	case executionstorage.ScyllaMySQLReverseNativeIssueFormat:
		digestFormat = "scylladb-reverse-native-cells-v3"
	case executionstorage.ScyllaMySQLReverseReportFormat:
		digestFormat = "scylladb-reverse-report-native-cells-v4"
	default:
		return nil, errors.New("unsupported ScyllaDB reverse source snapshot catalog or format")
	}
	plan, err := reverseSourceCatalogPlan(version)
	if err != nil {
		return nil, err
	}
	release := plan[version-1]
	return []any{digestFormat, keyspace, version, release.Filename, release.SHA256}, nil
}

func reverseSourceSnapshotTable(version int, table catalogTable, id gocql.UUID, rows [][sha256.Size]byte) []any {
	if version == mySQLReverseSourceCatalog {
		return []any{table.name, id.String(), rows}
	}
	columns := make([][]any, 0, len(table.columns))
	for _, name := range slices.Sorted(maps.Keys(table.columns)) {
		column := table.columns[name]
		columns = append(columns, []any{name, column.dataType, column.kind, column.order, column.position})
	}
	return []any{table.name, id.String(), table.comment, table.ttl, columns, rows}
}

func (target *mySQLScyllaTarget) digestReverseSnapshotForCatalog(ctx context.Context, version int, tables []catalogTable,
	capture scyllaReverseRowCapture,
) (reverseSourceSnapshot, error) {
	return target.digestReverseSnapshotForFormat(ctx, version, defaultReverseSourceFormat(version), tables, capture)
}

func (target *mySQLScyllaTarget) digestReverseSnapshotForFormat(ctx context.Context, version, format int, tables []catalogTable,
	capture scyllaReverseRowCapture,
) (reverseSourceSnapshot, error) {
	return target.digestReverseSnapshotForOperation(ctx, version, format, tables, capture, false)
}

func (target *mySQLScyllaTarget) digestReverseSnapshotForOperation(ctx context.Context, version, format int, tables []catalogTable,
	capture scyllaReverseRowCapture, allowSQL065Restorer bool,
) (reverseSourceSnapshot, error) {
	var zero reverseSourceSnapshot
	if (format == executionstorage.ScyllaMySQLReverseReportFormat) != (target.reportReverse != nil) {
		return zero, errors.New("ScyllaDB report reverse requires its exact approved snapshot scope")
	}
	restoring := target.restoreCatalog != nil
	if restoring && !target.restoreCatalog.matchesSnapshot(version, format) {
		return zero, errors.New("ScyllaDB project restore requires its exact original snapshot catalog and format")
	}
	want := target.returnBinding
	sealedFenceRequired := format == executionstorage.ScyllaMySQLReverseNativeIssueFormat ||
		format == executionstorage.ScyllaMySQLReverseReportFormat
	if restoring && sealedFenceRequired && (want == nil || !want.required) {
		return zero, errors.New("ScyllaDB project restore requires its exact immutable return binding")
	}
	if want != nil {
		if !want.binding.matchesSnapshot(version, format) {
			return zero, errors.New("ScyllaDB reverse source snapshot does not match its exact return format")
		}
		if sealedFenceRequired && len(want.sealedFence) == 0 {
			return zero, errors.New("ScyllaDB reverse return requires its exact sealed fence")
		}
		if sealedFenceRequired && !restoring && !allowSQL065Restorer && target.handoff != nil && target.handoff.returnRestorer != "" {
			return zero, errors.New("ScyllaDB reverse return rejects a project restore role outside its restore catalog")
		}
	}
	keyspace := target.candidate.Administrator.Keyspace
	header, err := reverseSourceSnapshotHeaderForFormat(keyspace, version, format)
	if err != nil {
		return zero, err
	}
	return target.digestReverseSnapshotTables(ctx, version, header, tables, capture, nil)
}

func (target *mySQLScyllaTarget) digestReverseSnapshotTables(ctx context.Context, version int, header any,
	tables []catalogTable, capture scyllaReverseRowCapture, observeTable func(catalogTable, gocql.UUID),
) (reverseSourceSnapshot, error) {
	keyspace := target.candidate.Administrator.Keyspace
	var zero reverseSourceSnapshot
	var cutoff time.Time
	if err := target.admin.QueryWithContext(ctx, "SELECT toTimestamp(now()) FROM system.local WHERE key='local'").Consistency(gocql.One).Scan(&cutoff); err != nil || cutoff.IsZero() {
		return zero, errors.New("ScyllaDB reverse source could not pin the server TTL clock")
	}
	digest := sha256.New()
	manifest := json.NewEncoder(digest)
	if err := manifest.Encode(header); err != nil {
		return zero, err
	}
	var result reverseSourceSnapshot
	for _, table := range tables {
		id, err := target.handoffTableID(ctx, keyspace, table.name)
		if err != nil {
			return zero, err
		}
		if observeTable != nil {
			observeTable(table, id)
		}
		rows, err := target.digestReverseTable(ctx, table, cutoff, reverseSourceMaxRows-result.rows, capture)
		if err != nil {
			return zero, err
		}
		result.rows += len(rows)
		if err := manifest.Encode(reverseSourceSnapshotTable(version, table, id, rows)); err != nil {
			return zero, err
		}
	}
	result.digest = hex.EncodeToString(digest.Sum(nil))
	return result, nil
}

// The wire encoding preserves exact scalars and blobs along with nulls.
// gocql owns the returned cell bytes until the next scan.
type reverseSourceCell struct{ data []byte }

func (cell *reverseSourceCell) UnmarshalCQL(_ gocql.TypeInfo, data []byte) error {
	cell.data = data
	return nil
}

func reverseSourceRowDigest(cells []reverseSourceCell) [sha256.Size]byte {
	digest := sha256.New()
	for _, cell := range cells {
		var prefix [binary.MaxVarintLen64]byte
		var length uint64
		if cell.data != nil {
			length = uint64(len(cell.data)) + 1
		}
		digest.Write(binary.AppendUvarint(prefix[:0], length))
		digest.Write(cell.data)
	}
	var result [sha256.Size]byte
	digest.Sum(result[:0])
	return result
}

func reverseSourceColumns(table catalogTable) (keys, values []string, err error) {
	for _, name := range slices.Sorted(maps.Keys(table.columns)) {
		switch table.columns[name].kind {
		case "partition_key", "clustering":
			keys = append(keys, `"`+name+`"`)
		case "regular":
			values = append(values, `"`+name+`"`)
		default:
			return nil, nil, errors.New("ScyllaDB reverse source encountered a column outside its native snapshot codec")
		}
	}
	return keys, values, nil
}

func (target *mySQLScyllaTarget) digestReverseTable(ctx context.Context, table catalogTable, cutoff time.Time, remaining int, capture scyllaReverseRowCapture,
) ([][sha256.Size]byte, error) {
	keys, values, err := reverseSourceColumns(table)
	if err != nil {
		return nil, err
	}
	columns := append(slices.Clone(keys), values...)
	selectors := slices.Clone(columns)
	for _, name := range values {
		selectors = append(selectors, "TTL("+name+")")
	}
	cells := make([]reverseSourceCell, len(selectors))
	dest := make([]any, len(cells))
	for i := range cells {
		dest[i] = &cells[i]
	}
	query := "SELECT " + strings.Join(selectors, ",") + " FROM " + qualifiedTable(target.candidate.Administrator.Keyspace, table.name)
	iter := target.runs.query(ctx, query).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	var rows [][sha256.Size]byte
	var markerOnly map[[sha256.Size]byte]bool
	returnSeen, returnFenceSeen := false, false
	reportApprovalSeen := false
	restoreCatalogSeen, recommissionCatalogSeen := false, false
	cutoverCatalogSeen := false
	for iter.Scan(dest...) {
		for _, ttl := range cells[len(columns):] {
			if ttl.data != nil {
				return nil, errors.Join(fmt.Errorf("ScyllaDB reverse source table %s contains TTL-managed cells; wait for expiry before sealing", table.name), iter.Close())
			}
		}
		if table.name == engineInstanceTable {
			return nil, errors.Join(errors.New("ScyllaDB reverse source requires all runtime heartbeat rows to drain"), iter.Close())
		}
		if table.name == catalogHistoryTable && target.restoreCatalog != nil {
			extra, err := target.restoreCatalog.matchCatalogRow(columns, cells[:len(columns)])
			if err != nil {
				return nil, errors.Join(err, iter.Close())
			}
			if extra {
				if restoreCatalogSeen {
					return nil, errors.Join(errors.New("ScyllaDB project restore catalog row occurred more than once in the snapshot"), iter.Close())
				}
				restoreCatalogSeen = true
				continue
			}
			if state := target.recommission; state != nil {
				extra, err := state.catalog.matchCatalogRow(columns, cells[:len(columns)])
				if err != nil {
					return nil, errors.Join(err, iter.Close())
				}
				if extra {
					if recommissionCatalogSeen {
						return nil, errors.Join(errors.New("ScyllaDB Worker recommission catalog row occurred more than once in the snapshot"), iter.Close())
					}
					recommissionCatalogSeen = true
					continue
				}
			}
			if state := target.cutoverCatalog; state != nil {
				extra, err := state.matchCatalogRow(columns, cells[:len(columns)])
				if err != nil || extra && cutoverCatalogSeen {
					return nil, errors.Join(errors.New("ScyllaDB runtime cutover catalog changed during the sealed snapshot read"), err, iter.Close())
				}
				if extra {
					cutoverCatalogSeen = true
					continue
				}
			}
		}
		if table.name == mySQLHandoffTable {
			switch string(cells[0].data) {
			case mySQLReverseSourceScope:
				if want := target.returnBinding; want != nil && len(want.sealedFence) != 0 {
					if !bytes.Equal(cells[1].data, want.sealedFence) {
						return nil, errors.Join(errors.New("ScyllaDB native Issue return source fence changed during the snapshot read"), iter.Close())
					}
					returnFenceSeen = true
				}
				continue // the native snapshot binds the authorization, not itself
			case mySQLHandoffScope:
			case mySQLScyllaReportApprovalScope:
				report := target.reportReverse
				if report == nil || artifactDigest(append(bytes.Clone(cells[1].data), '\n')) != report.ApprovalSHA256 {
					return nil, errors.Join(errors.New("ScyllaDB reverse source has an unexpected report cutover approval"), iter.Close())
				}
				reportApprovalSeen = true
			case mySQLReverseReturnScope:
				if err := verifyReverseSnapshotReturnRow(target.returnBinding, cells[1].data); err != nil {
					return nil, errors.Join(err, iter.Close())
				}
				returnSeen = true
				continue // the exact return binding was committed after sealing
			default:
				return nil, errors.Join(errors.New("ScyllaDB reverse source contains an unexpected handoff scope"), iter.Close())
			}
		}
		if len(rows) >= remaining {
			return nil, errors.Join(errors.New("ScyllaDB reverse source exceeds its bounded native snapshot size"), iter.Close())
		}
		if !slices.ContainsFunc(cells[len(keys):len(columns)], func(cell reverseSourceCell) bool { return cell.data != nil }) {
			if markerOnly == nil {
				markerOnly = make(map[[sha256.Size]byte]bool)
			}
			markerOnly[reverseSourceRowDigest(cells[:len(keys)])] = false
		}
		data := cells[:len(columns)]
		if capture != nil {
			if err := capture(table.name, columns, data); err != nil {
				return nil, errors.Join(err, iter.Close())
			}
		}
		rows = append(rows, reverseSourceRowDigest(data))
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("could not read ScyllaDB reverse source table %s", table.name)
	}
	if table.name == mySQLHandoffTable && target.reportReverse != nil && !reportApprovalSeen {
		return nil, errors.New("ScyllaDB report reverse snapshot is missing its original cutover approval")
	}
	if table.name == mySQLHandoffTable && target.returnBinding != nil {
		if len(target.returnBinding.sealedFence) != 0 && !returnFenceSeen {
			return nil, errors.New("ScyllaDB native Issue return requires its exact immutable source seal")
		}
		if target.returnBinding.required && !returnSeen {
			return nil, errors.New("ScyllaDB reverse handoff requires its immutable bound MySQL destination")
		}
	}
	if table.name == catalogHistoryTable && target.restoreCatalog != nil &&
		(target.restoreCatalog.record.version != 0) != restoreCatalogSeen {
		return nil, errors.New("ScyllaDB project restore catalog row changed during the sealed snapshot read")
	}
	if state := target.recommission; table.name == catalogHistoryTable && state != nil &&
		(state.catalog.record.version != 0) != recommissionCatalogSeen {
		return nil, errors.New("ScyllaDB Worker recommission catalog row changed during the sealed snapshot read")
	}
	if state := target.cutoverCatalog; table.name == catalogHistoryTable && state != nil &&
		(state.record.version != 0) != cutoverCatalogSeen {
		return nil, errors.New("ScyllaDB runtime cutover catalog row changed during the sealed snapshot read")
	}
	if len(markerOnly) > 0 {
		if err := target.checkReverseRowMarkers(ctx, table.name, keys, markerOnly, cutoff); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(rows, func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
	return rows, nil
}

func verifyReverseSnapshotReturnRow(want *mySQLScyllaReturnExpectation, stored []byte) error {
	if want == nil {
		return errors.New("ScyllaDB reverse source contains an unexpected handoff scope")
	}
	expected, err := json.Marshal(want.binding)
	if err != nil || !bytes.Equal(stored, expected) {
		return errors.New("ScyllaDB source is already bound to a different MySQL return target or verified reconciliation")
	}
	return nil
}

func (target *mySQLScyllaTarget) checkReverseRowMarkers(ctx context.Context, table string, keys []string,
	markerOnly map[[sha256.Size]byte]bool, cutoff time.Time,
) error {
	// TTL(column) cannot see a primary-key-only row's expiring liveness marker.
	// Scan bounded local mutation metadata unpaged on this single-node source.
	// Compaction can change physical fragments, so they never enter the digest.
	const maxFragments = reverseSourceMaxRows
	query := "SELECT " + strings.Join(keys, ",") + ", mutation_fragment_kind, metadata FROM MUTATION_FRAGMENTS(" +
		qualifiedTable(target.candidate.Administrator.Keyspace, table) + fmt.Sprintf(") LIMIT %d", maxFragments+1)
	iter := target.admin.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).PageSize(0).Iter()
	var kind, metadata string
	cells := make([]reverseSourceCell, len(keys))
	dest := make([]any, 0, len(keys)+2)
	for i := range cells {
		dest = append(dest, &cells[i])
	}
	dest = append(dest, &kind, &metadata)
	var count int
	for iter.Scan(dest...) {
		count++
		if count > maxFragments {
			return errors.Join(errors.New("ScyllaDB reverse source exceeds its bounded mutation marker audit"), iter.Close())
		}
		if kind != "clustering row" {
			continue
		}
		key := reverseSourceRowDigest(cells)
		if _, observed := markerOnly[key]; !observed {
			continue
		}
		var row struct {
			Marker *struct {
				Timestamp *int64 `json:"timestamp"`
				TTL       string `json:"ttl"`
				Expiry    string `json:"expiry"`
			} `json:"marker"`
		}
		if json.Unmarshal([]byte(metadata), &row) != nil {
			return errors.Join(fmt.Errorf("could not decode ScyllaDB reverse source row markers in %s", table), iter.Close())
		}
		if row.Marker == nil || row.Marker.Timestamp == nil {
			continue
		}
		if row.Marker.TTL == "" && row.Marker.Expiry == "" {
			markerOnly[key] = true
			continue
		}
		expiry, err := time.Parse("2006-01-02 15:04:05z", row.Marker.Expiry)
		if err != nil || expiry.After(cutoff) {
			return errors.Join(fmt.Errorf("ScyllaDB reverse source table %s contains a TTL-managed row marker; wait for expiry before sealing", table), iter.Close())
		}
	}
	if err := iter.Close(); err != nil {
		return fmt.Errorf("could not audit ScyllaDB reverse source row markers in %s: %w", table, err)
	}
	for _, verified := range markerOnly {
		if !verified {
			return fmt.Errorf("could not prove permanent row markers in ScyllaDB reverse source table %s", table)
		}
	}
	return nil
}
