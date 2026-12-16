// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

type scyllaRuntimeRestoreReadback func(context.Context, scyllaReverseRowCapture) (map[string]gocql.UUID, error)
type scyllaRuntimeRestoreWriteRow func(context.Context, ScyllaMySQLReverseNativeRow) error

type MySQLScyllaRuntimeRestoreReadbackReceipt struct {
	Kind                    string                                    `json:"kind"`
	Version                 int                                       `json:"version"`
	Binding                 executionstorage.ScyllaMySQLReturnBinding `json:"binding"`
	AuthoritySHA256         string                                    `json:"authoritySha256"`
	AuditSHA256             string                                    `json:"auditSha256"`
	SourceBindingSHA256     string                                    `json:"sourceBindingSha256"`
	PlanSHA256              string                                    `json:"planSha256"`
	NativeBaselineSHA256    string                                    `json:"nativeBaselineSha256"`
	NativeRowsSHA256        string                                    `json:"nativeRowsSha256"`
	ArchivedHistorySHA256   string                                    `json:"archivedHistorySha256,omitempty"`
	NativeRowCounts         map[string]int                            `json:"nativeRowCounts"`
	ArchivedHistoryRows     map[string]int                            `json:"archivedHistoryRows,omitempty"`
	PreparationSHA256       string                                    `json:"preparationSha256,omitempty"`
	RuntimeWriterAuthorized bool                                      `json:"runtimeWriterAuthorized"`
}

// A readback receipt may be issued by the independent auditor only after an
// exact union scan. The conditional writer never issues this receipt.
func (i *scyllaRuntimeRestoreNativeInventory) readbackRuntimeNativeRestore(ctx context.Context, plan MySQLScyllaRuntimeRestorePlan,
	verifiedPlanSHA string, checkFences func(context.Context) error, readback scyllaRuntimeRestoreReadback,
) (MySQLScyllaRuntimeRestoreReadbackReceipt, error) {
	if !validMySQLHistorySHA256(plan.AuthoritySHA256) || !validMySQLHistorySHA256(plan.AuditSHA256) || !validMySQLHistorySHA256(plan.SourceBindingSHA256) {
		return MySQLScyllaRuntimeRestoreReadbackReceipt{}, errScyllaRuntimeRestorePlan
	}
	if err := i.verifyRuntimeNativeRows(ctx, plan, verifiedPlanSHA, checkFences, readback); err != nil {
		return MySQLScyllaRuntimeRestoreReadbackReceipt{}, err
	}
	return MySQLScyllaRuntimeRestoreReadbackReceipt{Kind: "scylladb-mysql-runtime-restore-readback", Version: 1,
		Binding: plan.Binding, AuthoritySHA256: plan.AuthoritySHA256, AuditSHA256: plan.AuditSHA256, PlanSHA256: plan.PlanSHA256,
		SourceBindingSHA256:  plan.SourceBindingSHA256,
		NativeBaselineSHA256: plan.NativeBaselineSHA256, NativeRowsSHA256: plan.NativeRowsSHA256, ArchivedHistorySHA256: plan.ArchivedHistorySHA256,
		NativeRowCounts: maps.Clone(plan.NativeRowCounts), ArchivedHistoryRows: maps.Clone(plan.ArchivedHistoryRows)}, nil
}

// restoreRuntimeNativeRows is a data-only conditional application step. The
// caller owns the bound historical restorer and independent auditor sessions,
// and keeps both MySQL writer fences pinned for the entire operation. An
// interruption can leave only a byte-identical subset of the approved rows.
func (i *scyllaRuntimeRestoreNativeInventory) restoreRuntimeNativeRows(ctx context.Context, plan MySQLScyllaRuntimeRestorePlan,
	verifiedPlanSHA string, checkFences func(context.Context) error, readback scyllaRuntimeRestoreReadback, writeRow scyllaRuntimeRestoreWriteRow,
	prepare func(context.Context) error,
) error {
	if checkFences == nil || readback == nil || writeRow == nil {
		return errors.New("SQL 065 restore requires both pinned writer fences and separate storage access")
	}
	if err := i.checkVerifiedPlan(plan, verifiedPlanSHA); err != nil {
		return err
	}
	if err := checkFences(ctx); err != nil {
		return err
	}
	missing, err := i.readRuntimeNativeRows(ctx, plan, readback, false)
	if err != nil {
		return err
	}
	if err := checkFences(ctx); err != nil {
		return err
	}
	if prepare != nil {
		if err := prepare(ctx); err != nil {
			return err
		}
	}
	for _, row := range missing {
		if err := writeRow(ctx, row); err != nil {
			return err
		}
	}
	return i.verifyRuntimeNativeRows(ctx, plan, verifiedPlanSHA, checkFences, readback)
}

// verifyRuntimeNativeRows independently reads every sealed and new physical
// row. A writer result, matching row count or matching public Run is insufficient.
func (i *scyllaRuntimeRestoreNativeInventory) verifyRuntimeNativeRows(ctx context.Context, plan MySQLScyllaRuntimeRestorePlan,
	verifiedPlanSHA string, checkFences func(context.Context) error, readback scyllaRuntimeRestoreReadback,
) error {
	if checkFences == nil || readback == nil {
		return errors.New("SQL 065 readback requires both pinned writer fences and independent storage access")
	}
	if err := i.checkVerifiedPlan(plan, verifiedPlanSHA); err != nil {
		return err
	}
	if err := checkFences(ctx); err != nil {
		return err
	}
	if _, err := i.readRuntimeNativeRows(ctx, plan, readback, true); err != nil {
		return err
	}
	return checkFences(ctx)
}

func (i *scyllaRuntimeRestoreNativeInventory) checkVerifiedPlan(plan MySQLScyllaRuntimeRestorePlan, verifiedPlanSHA string) error {
	nativeSHA, counts, err := i.digest()
	if err != nil || plan.Kind != scyllaRuntimeRestorePlanKind || plan.Version != scyllaRuntimeRestorePlanVersion || plan.RuntimeWriterAuthorized ||
		!validMySQLHistorySHA256(plan.NativeBaselineSHA256) || !validMySQLHistorySHA256(verifiedPlanSHA) ||
		plan.PlanSHA256 != verifiedPlanSHA || plan.NativeRowsSHA256 != nativeSHA || !maps.Equal(counts, plan.NativeRowCounts) ||
		plan.ArchivedHistorySHA256 != i.historicalSHA256 || !maps.Equal(plan.ArchivedHistoryRows, i.historicalRows) {
		return errScyllaRuntimeRestorePlan
	}
	// A table awaiting native runtime support can be written only as its
	// complete immutable archival projection. This confers no runtime use.
	for _, table := range plan.RequiresNativeMapping {
		if !scyllaRuntimeRestoreHistoricalTable(table) || plan.AddedRowCounts[table] == 0 ||
			plan.AddedRowCounts[table] != i.historicalRows[table] {
			return errors.New("SQL 065 restore lacks a complete immutable archival projection for pending native history")
		}
	}
	for table, rows := range plan.AddedRowCounts {
		if scyllaRuntimeRestoreHistoricalTable(table) && rows != i.historicalRows[table] {
			return errors.New("SQL 065 restore is missing an added SQL historical row")
		}
	}
	plan.PlanSHA256 = ""
	sha, err := hashMySQLScyllaReport(plan)
	if err != nil || sha != verifiedPlanSHA {
		return errScyllaRuntimeRestorePlan
	}
	return nil
}

func (i *scyllaRuntimeRestoreNativeInventory) readRuntimeNativeRows(ctx context.Context, plan MySQLScyllaRuntimeRestorePlan,
	readback scyllaRuntimeRestoreReadback, requireComplete bool,
) ([]ScyllaMySQLReverseNativeRow, error) {
	seen := make(map[recommissionCoordinate]bool, len(i.sealed)+len(i.added))
	sealedSeen, addedSeen := 0, 0
	physical, err := readback(ctx, func(table string, columns []string, cells []reverseSourceCell) error {
		key, err := i.shapes.coordinate(table, columns, cells)
		if err != nil || seen[key] {
			return errors.New("SQL 065 native readback contains invalid or duplicate physical coordinates")
		}
		seen[key] = true
		actual := reverseSourceRowDigest(cells)
		if expected, found := i.sealed[key]; found {
			if expected != actual {
				return errors.New("SQL 065 native readback changed a sealed ScyllaDB row")
			}
			sealedSeen++
			return nil
		}
		if expected, found := i.added[key]; !found || reverseSourceRowDigest(recommissionCells(expected)) != actual {
			return errors.New("SQL 065 native readback differs from the exact additive ScyllaDB projection")
		}
		addedSeen++
		return nil
	})
	if err != nil {
		return nil, err
	}
	if sealedSeen != len(i.sealed) || requireComplete && addedSeen != len(i.added) {
		return nil, errors.New("SQL 065 native readback is missing a sealed or planned ScyllaDB row")
	}
	format, version := scyllaReturnSnapshotVersions(plan.Binding.Source.Format)
	baseline, err := i.sealedPhysicalSnapshot(plan.Binding.Source.Keyspace, version, format, physical)
	if err != nil || baseline != plan.NativeBaselineSHA256 {
		return nil, errors.New("SQL 065 native readback does not match the authenticated ScyllaDB keyspace and physical tables")
	}
	missing := make([]ScyllaMySQLReverseNativeRow, 0, len(i.added)-addedSeen)
	for _, key := range i.orderedAddedCoordinates() {
		if !seen[key] {
			missing = append(missing, i.added[key])
		}
	}
	return missing, nil
}

func (i *scyllaRuntimeRestoreNativeInventory) sealedPhysicalSnapshot(keyspace string, version int, format int,
	ids map[string]gocql.UUID,
) (string, error) {
	header, err := reverseSourceSnapshotHeaderForFormat(keyspace, version, format)
	if err != nil || len(ids) != len(i.catalog) || validateKeyspace(keyspace) != nil {
		return "", errScyllaRuntimeRestorePlan
	}
	digest := sha256.New()
	encoder := json.NewEncoder(digest)
	if err := encoder.Encode(header); err != nil {
		return "", err
	}
	rows := make(map[string][][32]byte)
	for key, hash := range i.sealed {
		rows[key.table] = append(rows[key.table], hash)
	}
	seen := map[gocql.UUID]bool{}
	for _, table := range slices.Sorted(maps.Keys(i.catalog)) {
		id := ids[table]
		if id == (gocql.UUID{}) || seen[id] {
			return "", errScyllaRuntimeRestorePlan
		}
		seen[id] = true
		digests := rows[table]
		slices.SortFunc(digests, func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
		if err := encoder.Encode(reverseSourceSnapshotTable(version, i.catalog[table], id, digests)); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func (i *scyllaRuntimeRestoreNativeInventory) scanRuntimeNativeRows(ctx context.Context, auditor *mySQLScyllaTarget,
	plan MySQLScyllaRuntimeRestorePlan, capture scyllaReverseRowCapture,
) (map[string]gocql.UUID, error) {
	keyspace := auditor.candidate.Administrator.Keyspace
	if keyspace != plan.Binding.Source.Keyspace {
		return nil, errScyllaRuntimeRestorePlan
	}
	var tables []catalogTable
	before := make(map[string]gocql.UUID, len(i.catalog))
	for _, name := range slices.Sorted(maps.Keys(i.catalog)) {
		id, err := auditor.handoffTableID(ctx, keyspace, name)
		if err != nil {
			return nil, err
		}
		before[name] = id
		tables = append(tables, i.catalog[name])
	}
	format, version := scyllaReturnSnapshotVersions(plan.Binding.Source.Format)
	if _, err := auditor.digestReverseSnapshotForOperation(ctx, version, format, tables, capture, true); err != nil {
		return nil, err
	}
	for _, table := range tables {
		id, err := auditor.handoffTableID(ctx, keyspace, table.name)
		if err != nil || id != before[table.name] {
			return nil, errors.New("SQL 065 restore physical table changed during independent ScyllaDB readback")
		}
	}
	return before, nil
}

// A verified historical writer uses the same compare-after-LWT path as the
// earlier stage importer. It binds only non-NULL cells and reads the full row
// after a competing insert or an uncertain response.
func (i *scyllaRuntimeRestoreNativeInventory) insertRuntimeNativeRow(ctx context.Context, target *mySQLScyllaTarget,
	row ScyllaMySQLReverseNativeRow,
) error {
	cells := recommissionCells(row)
	coordinate, err := i.shapes.coordinate(row.Table, row.Columns, cells)
	expected, planned := i.added[coordinate]
	if err != nil || !planned || !sameRecommissionCells(row, expected) {
		return errScyllaRuntimeRestorePlan
	}
	table := qualifiedTable(target.candidate.Administrator.Keyspace, row.Table)
	shape := i.shapes.shapes[row.Table]
	var columns, placeholders, where []string
	var args, keys []any
	for index, column := range row.Columns {
		if row.Cells[index] == nil {
			continue
		}
		cell := scyllaRuntimeRestoreWireArgument(row.Cells[index])
		columns, placeholders, args = append(columns, column), append(placeholders, "?"), append(args, cell)
		if index < shape.keys {
			where, keys = append(where, column+"=?"), append(keys, cell)
		}
	}
	insert := "INSERT INTO " + table + " (" + strings.Join(columns, ",") + ") VALUES (" + strings.Join(placeholders, ",") + ") IF NOT EXISTS"
	return target.insertExact(ctx, insert, func(ctx context.Context) (bool, error) {
		stored := make([]reverseSourceCell, len(row.Columns))
		values := make([]any, len(stored))
		for index := range stored {
			values[index] = &stored[index]
		}
		query := "SELECT " + strings.Join(row.Columns, ",") + " FROM " + table + " WHERE " + strings.Join(where, " AND ")
		err := target.runs.query(ctx, query, keys...).Consistency(gocql.LocalSerial).Scan(values...)
		return err == nil && reverseSourceRowDigest(stored) == reverseSourceRowDigest(cells), err
	}, args...)
}

type scyllaRuntimeRestoreWireArgument []byte

func (cell scyllaRuntimeRestoreWireArgument) MarshalCQL(gocql.TypeInfo) ([]byte, error) {
	return cell, nil
}
