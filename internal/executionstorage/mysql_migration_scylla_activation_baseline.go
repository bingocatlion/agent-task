// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/domain"
	"agentflow/migrations"
)

const scyllaMySQLActivationBaselineTable = "execution_scylladb_activation_baseline"

var errActivationBaseline = errors.New("SQL 062 requires the exact independently verified SQL 061 evidence, scoped baseline journal and locked prospective runtime")

type ScyllaMySQLActivationBaselineIntent struct {
	Return                 ScyllaMySQLReturnIntent
	VerifiedRecoverySHA256 string
	ProspectiveRuntime     string
}

func (i ScyllaMySQLActivationBaselineIntent) Validate() error {
	if err := i.Return.Validate(); err != nil {
		return err
	}
	if !migrationDigestPattern.MatchString(i.VerifiedRecoverySHA256) || !mysqlReverseCandidateAccount(i.ProspectiveRuntime) {
		return errActivationBaseline
	}
	candidate := i.Return.Stage.Candidate
	for _, account := range []string{candidate.WriterAccount, candidate.ReaderAccount, i.Return.OperatorAccount, i.Return.RuntimeAccount} {
		if i.ProspectiveRuntime == account {
			return errActivationBaseline
		}
	}
	return nil
}

type ScyllaMySQLActivationBaseline struct {
	Kind                    string                   `json:"kind"`
	Version                 int                      `json:"version"`
	Binding                 ScyllaMySQLReturnBinding `json:"binding"`
	ProspectiveRuntime      string                   `json:"prospectiveRuntime"`
	VerifiedRecoverySHA256  string                   `json:"verifiedRecoverySha256"`
	RecoveryOperationSHA256 string                   `json:"recoveryOperationSha256"`
	SourceBindingSHA256     string                   `json:"sourceBindingSha256"`
	OriginalMySQLSHA256     string                   `json:"originalMySqlServerSha256"`
	NativeSnapshotSHA256    string                   `json:"nativeSnapshotSha256"`
	ReleaseSHA256           string                   `json:"releaseSha256"`
	RuntimeWriterAuthorized bool                     `json:"runtimeWriterAuthorized"`
}

// ProcessScyllaMySQLActivationBaseline appends or independently verifies the
// pre-write baseline. The operator can only insert into the baseline journal.
// The verifier uses the frozen candidate and a different, read-only account.
func ProcessScyllaMySQLActivationBaseline(ctx context.Context, db *sql.DB, i ScyllaMySQLActivationBaselineIntent,
	write bool, source ScyllaMySQLReturnSource, use ScyllaRecoveryInspection,
) error {
	if err := i.Validate(); err != nil {
		return err
	}
	return sanitizeMySQLReverseCandidateError(withScyllaRecovery(ctx, db, i.Return, scyllaRecoveryMode{readOnly: !write, baseline: &i}, source, use))
}

func checkScyllaMySQLBaselineAccount(ctx context.Context, q mysqlReverseQueries, i ScyllaMySQLActivationBaselineIntent, write bool) error {
	if !write {
		if err := checkScyllaMySQLFrozenReader(ctx, q, i.Return); err != nil {
			return err
		}
		return checkMySQLReverseRuntimeAccountLocked(ctx, q, i.ProspectiveRuntime)
	}
	return checkScyllaMySQLActivationAppendAccount(ctx, q, i, scyllaMySQLActivationBaselineTable, nil)
}

func checkScyllaMySQLActivationAppendAccount(ctx context.Context, q mysqlReverseQueries, i ScyllaMySQLActivationBaselineIntent,
	journal string, metadata func(string, string) bool,
) error {
	c := i.Return.Stage.Candidate
	hasInsert := false
	if err := checkScyllaMySQLCandidateScope(ctx, q, c, i.Return.OperatorAccount, true, func(_, priv, object string) bool {
		if object == "`performance_schema`.`persisted_variables`" {
			return priv == "SELECT"
		}
		if metadata != nil && metadata(priv, object) {
			return true
		}
		allowed := scyllaMySQLActivationInsertGrant(priv, object, c.Database, journal)
		hasInsert = hasInsert || allowed
		return allowed
	}); err != nil {
		return err
	}
	// Keep the candidate fail-closed on restart throughout the brief append
	// window. An administrative change to the live variable is external.
	var persisted bool
	if err := q.QueryRowContext(ctx, `SELECT @@GLOBAL.persisted_globals_load AND EXISTS (
		SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME)='super_read_only'
		AND UPPER(VARIABLE_VALUE) IN ('ON','1'))`).Scan(&persisted); err != nil {
		return err
	}
	if !hasInsert || !persisted {
		return errActivationBaseline
	}
	for _, account := range []string{c.WriterAccount, c.ReaderAccount, i.Return.RuntimeAccount, i.ProspectiveRuntime} {
		if err := checkMySQLReverseRuntimeAccountLocked(ctx, q, account); err != nil {
			return err
		}
	}
	return nil
}

func scyllaMySQLActivationInsertGrant(privileges, object, database, journal string) bool {
	return object == quoteMySQLReverseName(database)+"."+quoteMySQLReverseName(journal) &&
		(privileges == "INSERT" || privileges == "SELECT, INSERT")
}

func checkScyllaMySQLActivationCatalog(ctx context.Context, tx *sql.Tx, journal string) error {
	if err := checkMySQLReverseJournalTable(ctx, tx, journal); err != nil {
		return err
	}
	var exact bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.TABLE_CONSTRAINTS t JOIN information_schema.CHECK_CONSTRAINTS c
			ON c.CONSTRAINT_SCHEMA=t.CONSTRAINT_SCHEMA AND c.CONSTRAINT_NAME=t.CONSTRAINT_NAME
		WHERE t.TABLE_SCHEMA=DATABASE() AND t.TABLE_NAME=? AND t.CONSTRAINT_TYPE='CHECK' AND t.ENFORCED='YES'
			AND REGEXP_REPLACE(REPLACE(LOWER(c.CHECK_CLAUSE), CHAR(96), ''), '[[:space:]()]+', '')='slot=1'
	) AND (SELECT COUNT(*)=1 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?
		AND INDEX_NAME='PRIMARY' AND INDEX_TYPE='BTREE')`, journal, journal).Scan(&exact); err != nil {
		return err
	}
	if !exact {
		return errActivationBaseline
	}
	return nil
}

func (t *RecoveryTransaction) RecordActivationBaseline(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaMySQLActivationBaseline, error) {
	if t.ordinary != nil {
		return ScyllaMySQLActivationBaseline{}, errActivationBaseline
	}
	var stored ScyllaMySQLActivationBaseline
	want, err := t.activationBaseline(ctx, head, session)
	if err != nil {
		return stored, err
	}
	found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLActivationBaselineTable, &stored)
	if err != nil {
		return stored, err
	}
	if !found && !t.readOnly {
		if err := t.check(ctx); err != nil {
			return stored, err
		}
		if err := t.insert(ctx, scyllaMySQLActivationBaselineTable, want); err != nil {
			return stored, err
		}
		found, err = readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLActivationBaselineTable, &stored)
	}
	if err != nil || !found || stored != want {
		return ScyllaMySQLActivationBaseline{}, errActivationBaseline
	}
	t.complete = true
	return stored, nil
}

func (t *RecoveryTransaction) activationBaseline(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaMySQLActivationBaseline, error) {
	var zero ScyllaMySQLActivationBaseline
	if t.baseline == nil || t.complete {
		return zero, errActivationBaseline
	}
	report, err := t.verifyRecoveryReport(ctx, head, session)
	if err != nil {
		return zero, err
	}
	digest, err := mysqlReverseReceiptSHA256(report)
	if err != nil || digest != t.baseline.VerifiedRecoverySHA256 {
		return zero, errActivationBaseline
	}
	return ScyllaMySQLActivationBaseline{
		Kind: "scylladb-mysql-activation-baseline", Version: 1, Binding: report.Binding,
		ProspectiveRuntime: t.baseline.ProspectiveRuntime, VerifiedRecoverySHA256: digest,
		RecoveryOperationSHA256: report.Decision.Grant.OperationSHA256, SourceBindingSHA256: report.Decision.SourceBindingSHA256,
		OriginalMySQLSHA256: t.stage.OriginalMySQLServerSHA256, NativeSnapshotSHA256: t.stage.NativeSnapshotSHA256,
		ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaActivationBaselineRelease),
	}, nil
}
