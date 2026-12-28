// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const cutoverFamilyArchiveKind = "scylladb-mysql-cutover-family-return-archive-v1"

// MySQLScyllaCutoverFamilyArchive retains native cells and physical table
// identities for offline projection. The contents can include Runner input,
// execution results and artifacts and must be stored as private data.
type MySQLScyllaCutoverFamilyArchive struct {
	Kind                 string                                          `json:"kind"`
	Keyspace             string                                          `json:"keyspace"`
	Plan                 MySQLScyllaCutoverFamilyReturnPlan              `json:"plan"`
	Tables               []scyllaCutoverFamilyArchiveTable               `json:"tables"`
	Dependencies         *executionstorage.ScyllaMySQLFamilyDependencies `json:"dependencies,omitempty"`
	OrdinaryDependencies *executionstorage.ScyllaMySQLFamilyDependencies `json:"ordinaryDependencies,omitempty"`
	OrdinarySealClocks   []cutoverOrdinarySealClock                      `json:"ordinarySealClocks,omitempty"`
	nativeBytes          int
}

type scyllaCutoverFamilyArchiveTable struct {
	Name string     `json:"name"`
	ID   gocql.UUID `json:"id"`
	Rows [][][]byte `json:"rows"`
}

func cutoverFamilySnapshotHeader(keyspace, cutoverSHA256, familySHA256 string) []any {
	return []any{cutoverFamilyReturnSnapshotFormat, keyspace, scyllaCutoverRunFamilyVersion, cutoverSHA256, familySHA256}
}

// ArchiveMySQLScyllaCutoverFamilyReturn exports the exact native bytes only
// when they still match the independently reviewed offline plan. It does not
// write to either database or grant production cutover authority.
func ArchiveMySQLScyllaCutoverFamilyReturn(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256, planSHA256 string, original, returned *sql.DB, includeOrdinary bool,
) (MySQLScyllaCutoverFamilyArchive, error) {
	var zero MySQLScyllaCutoverFamilyArchive
	if !validMySQLHistorySHA256(planSHA256) {
		return zero, errors.New("ScyllaDB family archive requires the independently reviewed plan digest")
	}
	archive := MySQLScyllaCutoverFamilyArchive{Kind: cutoverFamilyArchiveKind, Keyspace: candidate.Administrator.Keyspace}
	plan, err := readMySQLScyllaCutoverFamilyReturn(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
		nativeReportSHA256, familySHA256, original, returned, includeOrdinary, &archive)
	if err != nil {
		return zero, err
	}
	archive.Plan = plan
	tables, err := cutoverFamilyReturnTables()
	if err != nil {
		return zero, err
	}
	for i, table := range tables {
		keys, _, err := reverseSourceColumns(table)
		if err != nil {
			return zero, err
		}
		slices.SortFunc(archive.Tables[i].Rows, func(a, b [][]byte) int {
			return slices.CompareFunc(a[:len(keys)], b[:len(keys)], bytes.Compare)
		})
	}
	if err := archive.Verify(planSHA256); err != nil {
		return zero, err
	}
	return archive, nil
}

func (archive *MySQLScyllaCutoverFamilyArchive) observeTable(table catalogTable, id gocql.UUID) {
	archive.Tables = append(archive.Tables, scyllaCutoverFamilyArchiveTable{Name: table.name, ID: id, Rows: [][][]byte{}})
}

func (archive *MySQLScyllaCutoverFamilyArchive) capture(cells []reverseSourceCell) error {
	row := make([][]byte, len(cells))
	for i, cell := range cells {
		if len(cell.data) > scyllaReverseMaxNativeBytes-archive.nativeBytes {
			return errors.New("ScyllaDB family archive exceeds its native byte limit")
		}
		archive.nativeBytes += len(cell.data)
		row[i] = slices.Clone(cell.data)
	}
	table := &archive.Tables[len(archive.Tables)-1]
	table.Rows = append(table.Rows, row)
	return nil
}

// Verify reconstructs the audited v46 snapshot from the archive alone. The
// expected plan digest must come from the independently verified source.
func (archive MySQLScyllaCutoverFamilyArchive) Verify(planSHA256 string) error {
	plan := archive.Plan
	actualPlan, err := hashMySQLScyllaReport(plan)
	if err != nil || !validMySQLHistorySHA256(planSHA256) || actualPlan != planSHA256 {
		return errors.New("ScyllaDB family archive differs from the independently reviewed plan digest")
	}
	if archive.Kind != cutoverFamilyArchiveKind || validateKeyspace(archive.Keyspace) != nil ||
		plan.Kind != "scylladb-mysql-cutover-family-return-plan" || plan.Format != cutoverFamilyReturnSnapshotFormat ||
		plan.CatalogVersion != scyllaCutoverRunFamilyVersion || plan.NativeRows < 0 || plan.NativeRows > reverseSourceMaxRows ||
		!validMySQLHistorySHA256(plan.VerifiedCutoverSHA256) || !validMySQLHistorySHA256(plan.VerifiedFamilySHA256) ||
		!validMySQLHistorySHA256(plan.NativeSnapshotSHA256) || plan.RootRuns < 0 || plan.ChildRuns < 0 || plan.SealedUnpublishedAttempts < 0 {
		return errors.New("invalid ScyllaDB family archive scope")
	}
	if (archive.Dependencies == nil) != (plan.DependencySHA256 == "") ||
		(archive.OrdinaryDependencies == nil) != (plan.OrdinaryDependencySHA256 == "") ||
		archive.OrdinaryDependencies != nil && archive.Dependencies == nil {
		return errCutoverFamilyReturnDependencies
	}
	if (len(archive.OrdinarySealClocks) == 0) != (plan.OrdinarySealClocksSHA256 == "") ||
		len(archive.OrdinarySealClocks) > 0 && archive.OrdinaryDependencies == nil {
		return errCutoverOrdinarySealClock
	}
	if plan.OrdinaryDeletedDispatches < 0 || plan.OrdinaryDeletedDispatches > plan.NativeRows ||
		plan.OrdinaryDeletedDispatches > 0 && archive.OrdinaryDependencies == nil {
		return errCutoverFamilyReturnDependencies
	}
	dependencyKeys, ordinaryKeys := newCutoverFamilyDependencies(), newCutoverFamilyDependencies()
	sealed := make(map[string]gocql.UUID)
	tables, err := cutoverFamilyReturnTables()
	if err != nil || len(tables) != len(archive.Tables) {
		return errors.New("ScyllaDB family archive differs from the exact v46 table inventory")
	}
	digest := sha256.New()
	manifest := json.NewEncoder(digest)
	if err := manifest.Encode(cutoverFamilySnapshotHeader(archive.Keyspace, plan.VerifiedCutoverSHA256, plan.VerifiedFamilySHA256)); err != nil {
		return err
	}
	ids := make(map[gocql.UUID]bool, len(tables))
	var count, nativeBytes, deletedDispatches int
	for i, table := range tables {
		captured := archive.Tables[i]
		if captured.Name != table.name || captured.ID == (gocql.UUID{}) || ids[captured.ID] || len(captured.Rows) > plan.NativeRows-count {
			return errors.New("ScyllaDB family archive table identity or row count differs")
		}
		ids[captured.ID] = true
		keys, values, err := reverseSourceColumns(table)
		if err != nil {
			return err
		}
		columns := append(keys, values...)
		var rows [][sha256.Size]byte
		if len(captured.Rows) > 0 {
			rows = make([][sha256.Size]byte, 0, len(captured.Rows))
		}
		for position, row := range captured.Rows {
			if len(row) != len(keys)+len(values) || slices.ContainsFunc(row[:len(keys)], func(value []byte) bool { return value == nil }) ||
				position > 0 && slices.CompareFunc(captured.Rows[position-1][:len(keys)], row[:len(keys)], bytes.Compare) >= 0 {
				return errors.New("ScyllaDB family archive contains invalid or duplicated native coordinates")
			}
			cells := make([]reverseSourceCell, len(row))
			for index, value := range row {
				if len(value) > scyllaReverseMaxNativeBytes-nativeBytes {
					return errors.New("ScyllaDB family archive exceeds its native byte limit")
				}
				nativeBytes += len(value)
				cells[index].data = value
			}
			if archive.Dependencies != nil && table.name == runFamilyTable {
				if err := dependencyKeys.capture(ScyllaMySQLReverseNativeRow{Columns: columns, Cells: row}); err != nil {
					return err
				}
			}
			if archive.OrdinaryDependencies != nil && table.name == runCommandTable {
				native := ScyllaMySQLReverseNativeRow{Columns: columns, Cells: row}
				if len(archive.OrdinarySealClocks) > 0 {
					if err := captureCutoverOrdinarySeal(native, sealed, &ordinaryKeys); err != nil {
						return err
					}
				}
				if plan.OrdinaryDeletedDispatches > 0 && isCutoverNativeDeleted(native) {
					deletedDispatches++
				}
				if err := ordinaryKeys.captureOrdinary(native, plan.OrdinaryDeletedDispatches > 0); err != nil {
					return err
				}
			}
			rows = append(rows, reverseSourceRowDigest(cells))
		}
		count += len(rows)
		slices.SortFunc(rows, func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
		if err := manifest.Encode(reverseSourceSnapshotTable(plan.CatalogVersion, table, captured.ID, rows)); err != nil {
			return err
		}
	}
	if count != plan.NativeRows || hex.EncodeToString(digest.Sum(nil)) != plan.NativeSnapshotSHA256 {
		return errors.New("ScyllaDB family archive does not reproduce the verified source snapshot")
	}
	if deletedDispatches != plan.OrdinaryDeletedDispatches {
		return errCutoverFamilyReturnDependencies
	}
	if archive.Dependencies != nil {
		verified, err := dependencyKeys.verify(*archive.Dependencies)
		if err != nil || verified != plan.DependencySHA256 {
			return errCutoverFamilyReturnDependencies
		}
	}
	if archive.OrdinaryDependencies != nil {
		verified, err := ordinaryKeys.verify(*archive.OrdinaryDependencies)
		if err != nil || verified != plan.OrdinaryDependencySHA256 {
			return errCutoverFamilyReturnDependencies
		}
	}
	if sealSHA, err := bindCutoverOrdinarySealClocks(archive.OrdinarySealClocks, sealed); err != nil || sealSHA != plan.OrdinarySealClocksSHA256 {
		return errCutoverOrdinarySealClock
	}
	return nil
}
