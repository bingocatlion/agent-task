// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/migrations"
)

const (
	ScyllaMySQLFamilyReturnRowsTable = "execution_scylladb_family_return_rows"
	familyMaterializationKind        = "scylladb-mysql-family-return-materialization"
)

var errFamilyMaterialization = errors.New("MySQL family materialization differs from the exact staged projection or rollback receipt")

var familyMaterializationJournal = mysqlReverseRelationsFor([]reverseManifestRelation{{
	name: ScyllaMySQLFamilyReturnRowsTable, columns: "slot:i receipt:j", order: "slot",
}})

type ScyllaMySQLFamilyMaterializationAction string

const (
	ScyllaMySQLFamilyApply    ScyllaMySQLFamilyMaterializationAction = "apply"
	ScyllaMySQLFamilyVerify   ScyllaMySQLFamilyMaterializationAction = "verify"
	ScyllaMySQLFamilyRollback ScyllaMySQLFamilyMaterializationAction = "rollback"
)

type ScyllaMySQLFamilyMaterializationReceipt struct {
	Kind              string    `json:"kind"`
	Version           int       `json:"version"`
	StageSHA256       string    `json:"stageSha256"`
	ProjectionSHA256  string    `json:"projectionSha256"`
	RowsSHA256        string    `json:"rowsSha256"`
	Rows              int       `json:"rows"`
	ReleaseSHA256     string    `json:"releaseSha256"`
	PredecessorSHA256 string    `json:"predecessorSha256,omitempty"`
	AppliedAt         time.Time `json:"appliedAt"`
	RolledBackAt      time.Time `json:"rolledBackAt,omitempty"`
}

// ProcessScyllaMySQLFamilyMaterialization writes only the verified family
// scope on the offline candidate. It atomically records and reads back the
// typed rows. Rollback requires the independent apply digest and exact current
// rows before deleting the family-owned keys in the same transaction.
func ProcessScyllaMySQLFamilyMaterialization(ctx context.Context, db *sql.DB, intent ScyllaMySQLFamilyReturnStageIntent,
	stageSHA, appliedSHA string, action ScyllaMySQLFamilyMaterializationAction, source ScyllaMySQLFamilyReturnSource,
) (ScyllaMySQLFamilyMaterializationReceipt, error) {
	return processFamilyMaterialization(ctx, db, intent, stageSHA, appliedSHA, action, source, nil, nil)
}

// ScyllaMySQLFamilyRepositoryReader reads the verified family through ordinary
// repository methods on the same read-only transaction as the physical audit.
type ScyllaMySQLFamilyRepositoryReader func(context.Context, *sql.Tx, ScyllaMySQLFamilyMaterializationReceipt, []MySQLReverseStageRow) error

func WithVerifiedScyllaMySQLFamilyMaterialization(ctx context.Context, db *sql.DB, intent ScyllaMySQLFamilyReturnStageIntent,
	stageSHA, appliedSHA string, source ScyllaMySQLFamilyReturnSource, read ScyllaMySQLFamilyRepositoryReader,
) error {
	if read == nil {
		return errFamilyMaterialization
	}
	_, err := processFamilyMaterialization(ctx, db, intent, stageSHA, appliedSHA, ScyllaMySQLFamilyVerify, source, read, nil)
	return err
}

func processFamilyMaterialization(ctx context.Context, db *sql.DB, intent ScyllaMySQLFamilyReturnStageIntent,
	stageSHA, appliedSHA string, action ScyllaMySQLFamilyMaterializationAction, source ScyllaMySQLFamilyReturnSource,
	read ScyllaMySQLFamilyRepositoryReader, activation *scyllaFamilyRuntimeOperation,
) (ScyllaMySQLFamilyMaterializationReceipt, error) {
	var result ScyllaMySQLFamilyMaterializationReceipt
	if err := validateFamilyReturnStageIntent(intent); err != nil {
		return result, err
	}
	if db == nil || source == nil || !migrationDigestPattern.MatchString(stageSHA) ||
		action != ScyllaMySQLFamilyApply && action != ScyllaMySQLFamilyVerify && action != ScyllaMySQLFamilyRollback ||
		action == ScyllaMySQLFamilyApply && appliedSHA != "" || action != ScyllaMySQLFamilyApply && !migrationDigestPattern.MatchString(appliedSHA) {
		return result, errFamilyMaterialization
	}
	processed := false
	err := source(ctx, func(evidence ScyllaMySQLFamilyReturnSourceEvidence, recheck func(context.Context) error) error {
		if processed || recheck == nil || !familyReturnDestinationIsolated(intent.Candidate, evidence) || evidence.Rows == nil {
			return errFamilyMaterialization
		}
		processed = true
		var err error
		result, err = materializeFamilyReturn(ctx, db, intent, stageSHA, appliedSHA, action, evidence, recheck, read, activation)
		return err
	})
	if err != nil {
		return ScyllaMySQLFamilyMaterializationReceipt{}, sanitizeMySQLReverseCandidateError(err)
	}
	if !processed || result.Kind != familyMaterializationKind {
		return ScyllaMySQLFamilyMaterializationReceipt{}, errFamilyMaterialization
	}
	return result, nil
}

func materializeFamilyReturn(ctx context.Context, db *sql.DB, intent ScyllaMySQLFamilyReturnStageIntent, stageSHA, appliedSHA string,
	action ScyllaMySQLFamilyMaterializationAction, evidence ScyllaMySQLFamilyReturnSourceEvidence, recheck func(context.Context) error,
	read ScyllaMySQLFamilyRepositoryReader, activation *scyllaFamilyRuntimeOperation,
) (ScyllaMySQLFamilyMaterializationReceipt, error) {
	var zero ScyllaMySQLFamilyMaterializationReceipt
	expected, err := bindFamilyMaterializationRows(stageSHA, intent.ProjectionSHA256, evidence.Rows, evidence.DeletedRunIDs)
	if err != nil {
		return zero, err
	}
	conn, release, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	checkFence := func(q mysqlReverseQueries) error {
		if activation != nil {
			return activation.checkAccounts(ctx, q, intent.Candidate)
		}
		return checkFamilyMaterializationAccount(ctx, q, intent.Candidate, action)
	}
	if err := checkFence(conn); err != nil {
		return zero, err
	}
	readOnly := action == ScyllaMySQLFamilyVerify && (activation == nil || !activation.authorize)
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: readOnly})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	catalog := append(append(slices.Clone(scyllaMySQLFamilyMaterializationRelations), familyReturnStageRelations...), familyMaterializationJournal...)
	if err := checkMySQLReverseRowCatalog(ctx, tx, catalog); err != nil {
		return zero, err
	}
	if err := checkFamilyMaterializationCapacity(ctx, tx, expected); err != nil {
		return zero, err
	}
	if err := checkFamilyReturnSideEffects(ctx, tx); err != nil {
		return zero, err
	}
	baseline, err := familyReturnVerifiedStageBaseline(ctx, tx, intent, evidence)
	if err != nil {
		return zero, err
	}
	staged, aborted, err := readFamilyReturnStage(ctx, tx, baseline)
	if err != nil || staged.Kind != familyReturnStageKind {
		return zero, errors.Join(errFamilyMaterialization, err)
	}
	observed, err := mysqlReverseReceiptSHA256(staged)
	if err != nil || observed != stageSHA {
		return zero, errFamilyMaterialization
	}
	journal, err := readFamilyMaterializationJournal(ctx, tx)
	applied, rolledBack := journal.applied, journal.rolledBack
	if err != nil || !aborted.AbortedAt.IsZero() && (action != ScyllaMySQLFamilyVerify || rolledBack.RolledBackAt.IsZero()) {
		return zero, errors.Join(errFamilyMaterialization, err)
	}
	if activation == nil && journal.authority.Kind != "" {
		return zero, errors.New("MySQL family materialization is closed by its runtime authority")
	}
	present := applied.Kind != "" && rolledBack.Kind == ""
	owned := expected.ordered
	verifyRows := func(present bool) error {
		return verifyFamilyMaterializationRows(ctx, tx, stageSHA, intent.ProjectionSHA256, expected, present)
	}
	var predecessorSHA string
	if intent.PreservePredecessor {
		history, err := readBoundScyllaMySQLRetainedHistory(ctx, evidence)
		if err != nil {
			return zero, err
		}
		deleted := make(map[string]bool, len(evidence.DeletedRunIDs))
		for _, id := range evidence.DeletedRunIDs {
			deleted[id] = true
		}
		for _, row := range history.Rows {
			if row.Table == "runs" && deleted[familyRowString(row, "id")] {
				return zero, errors.New("MySQL predecessor has a live Run row for a deleted dispatch")
			}
		}
		plan, err := planScyllaMySQLPredecessorMaterialization(ctx, tx, intent.Candidate, stageSHA, intent.ProjectionSHA256, history, owned)
		if err != nil {
			return zero, err
		}
		owned, predecessorSHA = plan.owned, plan.predecessorSHA256
		verifyRows = func(present bool) error { return plan.verify(ctx, tx, present) }
	}
	if err := verifyRows(present); err != nil {
		return zero, err
	}
	want := ScyllaMySQLFamilyMaterializationReceipt{Kind: familyMaterializationKind, Version: 1, StageSHA256: stageSHA,
		ProjectionSHA256: intent.ProjectionSHA256, RowsSHA256: expected.digest, Rows: len(expected.ordered),
		ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaFamilyReturnRowsRelease), PredecessorSHA256: predecessorSHA}
	if applied.Kind != "" {
		want.AppliedAt = applied.AppliedAt
		pin, err := mysqlReverseReceiptSHA256(applied)
		if err != nil || applied != want || appliedSHA != "" && pin != appliedSHA {
			return zero, errFamilyMaterialization
		}
	}
	switch action {
	case ScyllaMySQLFamilyApply:
		if rolledBack.Kind != "" {
			return zero, errors.New("MySQL family materialization was rolled back")
		}
		if applied.Kind == "" {
			for _, row := range owned {
				if err := insertMySQLReverseRow(ctx, tx, scyllaMySQLFamilyMaterializationRelations, row); err != nil {
					return zero, err
				}
			}
			if err := verifyRows(true); err != nil {
				return zero, err
			}
			applied = want
			applied.AppliedAt = time.Now().UTC().Truncate(time.Microsecond)
			if err := insertFamilyMaterializationReceipt(ctx, tx, 1, applied); err != nil {
				return zero, err
			}
		}
	case ScyllaMySQLFamilyVerify, ScyllaMySQLFamilyRollback:
		if applied.Kind == "" {
			return zero, errFamilyMaterialization
		}
		if action == ScyllaMySQLFamilyRollback && rolledBack.Kind == "" {
			for i := len(owned) - 1; i >= 0; i-- {
				if err := deleteFamilyMaterializationRow(ctx, tx, owned[i]); err != nil {
					return zero, err
				}
			}
			if err := verifyRows(false); err != nil {
				return zero, err
			}
			rolledBack = applied
			rolledBack.RolledBackAt = time.Now().UTC().Truncate(time.Microsecond)
			if err := insertFamilyMaterializationReceipt(ctx, tx, 2, rolledBack); err != nil {
				return zero, err
			}
		}
	}
	if read != nil {
		if !present {
			return zero, errors.New("MySQL family repository readback requires a materialization that remains applied")
		}
		if err := read(ctx, tx, applied, expected.ordered); err != nil {
			return zero, err
		}
	}
	if activation != nil {
		if !present {
			return zero, ErrScyllaMySQLFamilyRuntimeAuthority
		}
		journal.authority, err = activation.record(ctx, tx, journal.authority, expected.ordered, predecessorSHA != "")
		if err != nil {
			return zero, err
		}
	}
	journal.applied, journal.rolledBack = applied, rolledBack
	again, err := readFamilyMaterializationJournal(ctx, tx)
	if err != nil || again != journal {
		return zero, errors.Join(errFamilyMaterialization, err)
	}
	if err := checkFence(tx); err != nil {
		return zero, err
	}
	if err := recheck(ctx); err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, errors.Join(errors.New("MySQL family materialization commit requires exact receipt replay"), err)
	}
	if rolledBack.Kind != "" {
		return rolledBack, nil
	}
	return applied, nil
}

func checkFamilyMaterializationAccount(ctx context.Context, q mysqlReverseQueries, candidate MySQLReverseCandidate, action ScyllaMySQLFamilyMaterializationAction) error {
	write := action != ScyllaMySQLFamilyVerify
	account := candidate.ReaderAccount
	if write {
		account = candidate.WriterAccount
	}
	database := quoteMySQLReverseName(candidate.Database) + "."
	return checkScyllaMySQLCandidateScope(ctx, q, candidate, account, write, func(_ string, privileges, object string) bool {
		if !write {
			return false
		}
		if object == database+quoteMySQLReverseName(ScyllaMySQLFamilyReturnRowsTable) {
			return mysqlReverseCandidateInsertGrant(privileges)
		}
		for _, relation := range scyllaMySQLFamilyMaterializationRelations {
			if object != database+quoteMySQLReverseName(relation.name) {
				continue
			}
			if action == ScyllaMySQLFamilyApply {
				return mysqlReverseCandidateInsertGrant(privileges)
			}
			return privileges == "DELETE" || privileges == "SELECT, DELETE"
		}
		return false
	})
}

func insertFamilyMaterializationReceipt(ctx context.Context, tx *sql.Tx, slot int64, receipt any) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	relation := familyMaterializationJournal[0]
	return insertMySQLReverseRow(ctx, tx, familyMaterializationJournal, MySQLReverseStageRow{
		Table: relation.name, Columns: relation.columns, Values: []any{slot, json.RawMessage(raw)},
	})
}

type scyllaFamilyMaterializationJournal struct {
	applied, rolledBack ScyllaMySQLFamilyMaterializationReceipt
	authority           ScyllaMySQLFamilyRuntimeAuthority
}

func readFamilyMaterializationJournal(ctx context.Context, tx *sql.Tx) (scyllaFamilyMaterializationJournal, error) {
	var journal, zero scyllaFamilyMaterializationJournal
	rows, err := tx.QueryContext(ctx, "SELECT slot, receipt FROM "+ScyllaMySQLFamilyReturnRowsTable+" ORDER BY slot LIMIT 3")
	if err != nil {
		return zero, err
	}
	defer rows.Close()
	for rows.Next() {
		var slot int
		var raw []byte
		if err := rows.Scan(&slot, &raw); err != nil {
			return zero, err
		}
		if err := journal.readSlot(slot, raw); err != nil {
			return zero, err
		}
	}
	return journal, rows.Err()
}

func (j *scyllaFamilyMaterializationJournal) readSlot(slot int, raw []byte) error {
	var header struct{ Kind string }
	if len(raw) > 4096 || json.Unmarshal(raw, &header) != nil {
		return errFamilyMaterialization
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	terminal := slot == 2 && j.applied.Kind != "" && j.rolledBack.Kind == "" && j.authority.Kind == ""
	if header.Kind == scyllaFamilyRuntimeAuthorityKind {
		var authority ScyllaMySQLFamilyRuntimeAuthority
		if !terminal || decoder.Decode(&authority) != nil || !authority.matches(j.applied) {
			return ErrScyllaMySQLFamilyRuntimeAuthority
		}
		j.authority = authority
		return nil
	}
	var receipt ScyllaMySQLFamilyMaterializationReceipt
	if header.Kind != familyMaterializationKind || decoder.Decode(&receipt) != nil || receipt.Version != 1 || receipt.AppliedAt.IsZero() ||
		receipt.PredecessorSHA256 != "" && !migrationDigestPattern.MatchString(receipt.PredecessorSHA256) {
		return errFamilyMaterialization
	}
	if slot == 1 && j.applied.Kind == "" && receipt.RolledBackAt.IsZero() {
		j.applied = receipt
		return nil
	}
	if terminal && !receipt.RolledBackAt.IsZero() && !receipt.RolledBackAt.Before(j.applied.AppliedAt) {
		original := receipt
		original.RolledBackAt = time.Time{}
		if original == j.applied {
			j.rolledBack = receipt
			return nil
		}
	}
	return errFamilyMaterialization
}

func checkFamilyMaterializationAbort(ctx context.Context, tx *sql.Tx, stageSHA string) error {
	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`,
		ScyllaMySQLFamilyReturnRowsTable).Scan(&installed); err != nil || !installed {
		return err
	}
	journal, err := readFamilyMaterializationJournal(ctx, tx)
	if err != nil {
		return err
	}
	if journal.applied.Kind != "" && (journal.applied.StageSHA256 != stageSHA || journal.rolledBack.Kind == "") {
		return errors.New("MySQL family return archive requires exact row rollback before abort")
	}
	return nil
}
