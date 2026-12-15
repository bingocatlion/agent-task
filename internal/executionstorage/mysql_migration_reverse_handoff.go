// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

type MySQLReverseHandoffAction string

const (
	AuthorizeMySQLReverseHandoff MySQLReverseHandoffAction = "migration-reverse-authorize"
	AbortMySQLReverseHandoff     MySQLReverseHandoffAction = "migration-reverse-abort"
	mysqlReverseHandoffJournal                             = "execution_reverse_handoff"
	mysqlReverseHandoffVersion                             = 1
)

type MySQLReverseHandoffIntent struct {
	Stage               MySQLReverseCandidateIntent
	OperatorAccount     string
	RuntimeAccount      string
	VerifiedStageSHA256 string
}

func (intent MySQLReverseHandoffIntent) Validate() error {
	if err := intent.Stage.Validate(); err != nil {
		return err
	}
	candidate := intent.Stage.Candidate
	if !mysqlReverseCandidateAccount(intent.OperatorAccount) || !mysqlReverseCandidateAccount(intent.RuntimeAccount) ||
		intent.OperatorAccount == intent.RuntimeAccount ||
		intent.OperatorAccount == candidate.WriterAccount || intent.OperatorAccount == candidate.ReaderAccount ||
		intent.RuntimeAccount == candidate.WriterAccount || intent.RuntimeAccount == candidate.ReaderAccount {
		return errors.New("MySQL reverse handoff needs exact operator and runtime accounts separate from staging and verification")
	}
	if !migrationDigestPattern.MatchString(intent.VerifiedStageSHA256) {
		return errors.New("MySQL reverse handoff requires the SHA-256 of the verified staging receipt")
	}
	return nil
}

type MySQLReverseHandoffReceipt struct {
	Kind                        string    `json:"kind"`
	Version                     int       `json:"version"`
	State                       string    `json:"state"`
	ProjectID                   string    `json:"projectId"`
	BatchID                     string    `json:"batchId"`
	CandidateIdentitySHA256     string    `json:"candidateIdentitySha256"`
	VerifiedStageSHA256         string    `json:"verifiedStageSha256"`
	ForwardSourceSHA256         string    `json:"forwardSourceSha256"`
	ReverseSourceSHA256         string    `json:"reverseSourceSha256"`
	OriginalMySQLIdentitySHA256 string    `json:"originalMySQLIdentitySha256"`
	PostgresRuntimeRole         string    `json:"postgresRuntimeRole"`
	OperatorAccount             string    `json:"operatorAccount"`
	RuntimeAccount              string    `json:"runtimeAccount"`
	StageWriterAccount          string    `json:"stageWriterAccount"`
	StageReaderAccount          string    `json:"stageReaderAccount"`
	DecidedAt                   time.Time `json:"decidedAt"`
	RuntimeWriterAuthorized     bool      `json:"runtimeWriterAuthorized"`
}

// ApplyMySQLReverseHandoff decides an exact, verified batch while every
// runtime remains fenced. The DBA manages account locks and PostgreSQL grants
// after observing the durable decision.
func ApplyMySQLReverseHandoff(ctx context.Context, candidate *sql.DB, action MySQLReverseHandoffAction, intent MySQLReverseHandoffIntent,
	openPostgres, openOriginal func(context.Context) (*sql.DB, error), checkPostgresCatalog func(context.Context, *sql.Tx) error,
) (MySQLReverseHandoffReceipt, error) {
	receipt, err := applyMySQLReverseHandoff(ctx, candidate, action, intent, openPostgres, openOriginal, checkPostgresCatalog)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func applyMySQLReverseHandoff(ctx context.Context, candidate *sql.DB, action MySQLReverseHandoffAction, intent MySQLReverseHandoffIntent,
	openPostgres, openOriginal func(context.Context) (*sql.DB, error), checkPostgresCatalog func(context.Context, *sql.Tx) error,
) (MySQLReverseHandoffReceipt, error) {
	var zero MySQLReverseHandoffReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	state := "authorized"
	if action == AbortMySQLReverseHandoff {
		state = "aborted"
	} else if action != AuthorizeMySQLReverseHandoff {
		return zero, errors.New("unknown MySQL reverse handoff action")
	}
	if candidate == nil {
		return zero, errors.New("MySQL reverse handoff requires its candidate operator connection")
	}
	conn, release, err := lockMySQL(ctx, candidate, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	if err := checkMySQLReverseHandoffOperator(ctx, conn, intent); err != nil {
		return zero, err
	}
	steps, err := mysqlPlan()
	if err != nil {
		return zero, err
	}
	audit, err := inspectMySQL(ctx, conn, steps)
	if err != nil {
		return zero, err
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return zero, errors.New("MySQL reverse handoff requires a complete initialized candidate release schema")
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseJournalTable(ctx, tx, mysqlReverseHandoffJournal); err != nil {
		return zero, err
	}
	var decision MySQLReverseHandoffReceipt
	found, err := readMySQLReverseJournalReceipt(ctx, tx, mysqlReverseHandoffJournal, &decision)
	if err != nil {
		return zero, err
	}
	if found {
		if err := checkMySQLReverseHandoffReplay(intent, decision, state); err != nil {
			return zero, err
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		return decision, nil
	}
	if openPostgres == nil || openOriginal == nil || checkPostgresCatalog == nil {
		return zero, errors.New("a new MySQL reverse handoff decision requires both fenced source connections")
	}
	if err := checkMySQLReverseHandoffMaintenance(ctx, tx, intent); err != nil {
		return zero, err
	}
	relations := mysqlReverseRelations()
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return zero, err
	}
	if err := checkMySQLReverseJournal(ctx, tx); err != nil {
		return zero, err
	}
	staged, found, err := readMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if !found {
		return zero, errors.New("MySQL reverse handoff requires a committed candidate stage")
	}
	verifiedSHA, err := mysqlReverseReceiptSHA256(staged)
	if err != nil {
		return zero, err
	}
	if verifiedSHA != intent.VerifiedStageSHA256 {
		return zero, errors.New("MySQL reverse handoff receipt differs from the verified candidate stage")
	}
	if err := verifyMySQLReverseCandidateReceipt(ctx, tx, relations, intent.Stage, staged); err != nil {
		return zero, err
	}
	original, err := openOriginal(ctx)
	if err != nil {
		return zero, err
	}
	if original == nil || original == candidate {
		return zero, errors.New("MySQL reverse handoff requires a separate frozen original MySQL instance")
	}
	defer original.Close()
	originalUUID, err := readMySQLReverseOriginalUUID(ctx, original)
	if err != nil {
		return zero, err
	}
	if originalUUID == intent.Stage.Candidate.ServerUUID || mysqlReverseHash(originalUUID) != staged.OriginalMySQLServerSHA256 {
		return zero, errors.New("frozen original MySQL server differs from the staged reverse receipt")
	}
	fence, err := lockMySQLMigrationSource(ctx, original)
	if err != nil {
		return zero, err
	}
	defer func() {
		_ = tx.Rollback()
		unlockMySQLMigrationSource(fence)
	}()
	postgres, err := openPostgres(ctx)
	if err != nil {
		return zero, err
	}
	if postgres == nil {
		return zero, errors.New("MySQL reverse handoff requires the fenced PostgreSQL source")
	}
	defer postgres.Close()
	if err := verifyMySQLReverseHandoffSource(ctx, postgres, fence, originalUUID, intent, staged, checkPostgresCatalog); err != nil {
		return zero, err
	}
	if err := checkDurableMySQLCutoverFence(ctx, fence); err != nil {
		return zero, err
	}
	if err := checkMySQLReverseHandoffMaintenance(ctx, tx, intent); err != nil {
		return zero, err
	}
	decision = MySQLReverseHandoffReceipt{
		Kind: "postgres-mysql-reverse-handoff", Version: mysqlReverseHandoffVersion, State: state,
		ProjectID: staged.ProjectID, BatchID: staged.BatchID, CandidateIdentitySHA256: staged.CandidateIdentitySHA256,
		VerifiedStageSHA256: verifiedSHA, ForwardSourceSHA256: staged.OriginalSourceSHA256, ReverseSourceSHA256: staged.ReverseSHA256,
		OriginalMySQLIdentitySHA256: staged.OriginalMySQLIdentitySHA256, PostgresRuntimeRole: staged.PostgresRuntimeRole,
		OperatorAccount: intent.OperatorAccount, RuntimeAccount: intent.RuntimeAccount, DecidedAt: time.Now().UTC().Truncate(time.Microsecond),
		StageWriterAccount: intent.Stage.Candidate.WriterAccount, StageReaderAccount: intent.Stage.Candidate.ReaderAccount,
		RuntimeWriterAuthorized: state == "authorized",
	}
	raw, err := json.Marshal(decision)
	if err != nil {
		return zero, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO execution_reverse_handoff (slot, receipt) VALUES (1, CAST(? AS JSON))`, string(raw)); err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, fmt.Errorf("commit MySQL reverse handoff; retry the exact decision to reconcile the outcome: %v", sanitizeMySQLReverseCandidateError(err))
	}
	return decision, nil
}

func mysqlReverseReceiptSHA256(receipt any) (string, error) {
	body, err := json.Marshal(receipt)
	if err != nil {
		return "", err
	}
	return mysqlReverseHash(string(body) + "\n"), nil
}

func checkMySQLReverseHandoffReplay(intent MySQLReverseHandoffIntent, receipt MySQLReverseHandoffReceipt, state string) error {
	forward := intent.Stage.Forward
	if !validMySQLReverseHandoffReceipt(receipt) || receipt.ProjectID != forward.ProjectID || receipt.BatchID != forward.BatchID ||
		receipt.PostgresRuntimeRole != forward.RuntimeRole || receipt.ForwardSourceSHA256 != forward.SourceSHA256 ||
		receipt.CandidateIdentitySHA256 != mysqlReverseCandidateIdentity(intent.Stage.Candidate) ||
		receipt.VerifiedStageSHA256 != intent.VerifiedStageSHA256 || receipt.ReverseSourceSHA256 != intent.Stage.ReverseSHA256 ||
		receipt.OperatorAccount != intent.OperatorAccount || receipt.RuntimeAccount != intent.RuntimeAccount ||
		receipt.StageWriterAccount != intent.Stage.Candidate.WriterAccount || receipt.StageReaderAccount != intent.Stage.Candidate.ReaderAccount {
		return errors.New("MySQL reverse candidate already has a different handoff decision")
	}
	if state == "aborted" && receipt.RuntimeWriterAuthorized {
		return errors.New("MySQL reverse candidate was authorized to write; returning to PostgreSQL requires reconciliation of candidate writes")
	}
	if receipt.State != state {
		return errors.New("MySQL reverse candidate handoff was aborted")
	}
	return nil
}

func validMySQLReverseHandoffReceipt(receipt MySQLReverseHandoffReceipt) bool {
	return receipt.Kind == "postgres-mysql-reverse-handoff" && receipt.Version == mysqlReverseHandoffVersion &&
		(receipt.State == "authorized" && receipt.RuntimeWriterAuthorized || receipt.State == "aborted" && !receipt.RuntimeWriterAuthorized) &&
		!receipt.DecidedAt.IsZero() && migrationDigestPattern.MatchString(receipt.CandidateIdentitySHA256) &&
		migrationDigestPattern.MatchString(receipt.VerifiedStageSHA256) && migrationDigestPattern.MatchString(receipt.ForwardSourceSHA256) &&
		migrationDigestPattern.MatchString(receipt.ReverseSourceSHA256) && migrationDigestPattern.MatchString(receipt.OriginalMySQLIdentitySHA256)
}

func checkMySQLReverseHandoffOperator(ctx context.Context, conn mysqlReverseQueries, intent MySQLReverseHandoffIntent) error {
	var uuid, database, account string
	var noRoles bool
	err := conn.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE(), CURRENT_USER(),
		CURRENT_ROLE() = 'NONE' AND @@GLOBAL.mandatory_roles = ''`).Scan(&uuid, &database, &account, &noRoles)
	if err != nil {
		return err
	}
	if uuid != intent.Stage.Candidate.ServerUUID || database != intent.Stage.Candidate.Database || account != intent.OperatorAccount || !noRoles {
		return errors.New("MySQL reverse handoff operator or candidate differs from the exact requested identity")
	}
	return checkMySQLReverseGrants(ctx, conn, func(grant string) bool {
		return mysqlReverseHandoffOperatorGrant(grant, database)
	})
}

func mysqlReverseHandoffOperatorGrant(grant, database string) bool {
	privileges, object, valid := mysqlReverseGrantParts(grant)
	if !valid {
		return false
	}
	if mysqlReverseCandidateSelectGrant(privileges, object, database) {
		return true
	}
	switch object {
	case "`performance_schema`.`threads`", "`performance_schema`.`replication_connection_configuration`":
		return privileges == "SELECT"
	case "`mysql`.`user`":
		columns, found := strings.CutPrefix(privileges, "SELECT (")
		columns, closed := strings.CutSuffix(columns, ")")
		if !found || !closed {
			return false
		}
		for _, column := range strings.Split(columns, ",") {
			name := strings.ToLower(strings.Trim(strings.TrimSpace(column), "`"))
			if !slices.Contains([]string{"user", "host", "account_locked", "super_priv", "create_user_priv", "grant_priv"}, name) {
				return false
			}
		}
		return true
	default:
		return object == quoteMySQLReverseName(database)+"."+quoteMySQLReverseName(mysqlReverseHandoffJournal) &&
			(privileges == "INSERT" || privileges == "SELECT, INSERT" || privileges == "INSERT, SELECT")
	}
}

func checkMySQLReverseHandoffMaintenance(ctx context.Context, tx *sql.Tx, intent MySQLReverseHandoffIntent) error {
	if err := checkMySQLReverseCandidateMaintenance(ctx, tx, intent.Stage.Candidate, intent.OperatorAccount, true); err != nil {
		return err
	}
	return checkMySQLReverseRuntimeAccountLocked(ctx, tx, intent.RuntimeAccount)
}

func checkMySQLReverseRuntimeAccountLocked(ctx context.Context, conn mysqlReverseQueries, account string) error {
	user, host, _ := strings.Cut(account, "@")
	var locked bool
	err := conn.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM mysql.user WHERE CAST(User AS BINARY) = ? AND CAST(Host AS BINARY) = ?
			AND account_locked = 'Y' AND Super_priv = 'N' AND Create_user_priv = 'N' AND Grant_priv = 'N'
	)`, user, host).Scan(&locked)
	if err != nil {
		return err
	}
	if !locked {
		return errors.New("MySQL reverse handoff requires the exact ordinary runtime account to exist and be locked")
	}
	return nil
}

func verifyMySQLReverseHandoffSource(ctx context.Context, postgres *sql.DB, original *sql.Conn, originalUUID string,
	intent MySQLReverseHandoffIntent, staged MySQLReverseCandidateReceipt,
	checkCatalog func(context.Context, *sql.Tx) error,
) error {
	checkUnfilteredCatalog := func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SET LOCAL row_security = off`); err != nil {
			return err
		}
		return checkCatalog(ctx, tx)
	}
	var roleOID int64
	checkRuntimeFenced := func(tx *sql.Tx) error {
		var denied bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles
			WHERE oid::bigint = $1 AND rolname = $2 AND NOT rolcanlogin
			AND NOT has_database_privilege(oid, current_database(), 'CONNECT')
			AND NOT has_schema_privilege(oid, 'mantis_execution'::text, 'USAGE'))`,
			roleOID, staged.PostgresRuntimeRole).Scan(&denied)
		if err != nil {
			return postgresMigrationStageError("verify PostgreSQL handoff runtime fence", err)
		}
		if !denied {
			return errors.New("PostgreSQL reverse handoff requires the original runtime login, database CONNECT and execution schema USAGE revoked")
		}
		return nil
	}
	return withPostgresReverseSnapshotCheck(ctx, postgres, intent.Stage.Forward, checkUnfilteredCatalog,
		func(tx *sql.Tx, batch postgresMigrationBatchRecord, activated postgresCutoverRecord) error {
			roleOID = activated.roleOID
			if err := checkRuntimeFenced(tx); err != nil {
				return err
			}
			if err := checkPostgresReverseStageCoverage(ctx, tx); err != nil {
				return err
			}
			if err := checkPostgresReverseStageCursors(ctx, tx, batch.ProjectID); err != nil {
				return err
			}
			plan, err := collectPostgresReversePlan(ctx, tx, batch, activated.RuntimeRole, true)
			if err != nil {
				return err
			}
			if plan.SourceSHA256 != staged.ReverseSHA256 || len(plan.MissingOriginalRunIDs) != 0 ||
				activated.SourceIdentitySHA256 != staged.OriginalMySQLIdentitySHA256 {
				return errors.New("PostgreSQL reverse source no longer matches the verified candidate stage")
			}
			_, err = verifyOriginalMySQLReverseCandidateSource(ctx, original, originalUUID, PostgresMySQLReverseStageInput{
				Plan: plan, OriginalMySQLIdentitySHA256: staged.OriginalMySQLIdentitySHA256,
			})
			return err
		}, checkRuntimeFenced)
}
