// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	mysqlReverseJournal          = "execution_reverse_migration_batches"
	mysqlReverseCandidateVersion = 1
)

var mysqlReverseServerUUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// MySQLReverseCandidate identifies a dedicated instance with a separately
// prepared release catalog and staging journal. The operation account is the
// only unlocked non-DBA account during its maintenance window.
type MySQLReverseCandidate struct {
	ServerUUID    string
	Database      string
	WriterAccount string
	ReaderAccount string
}

type MySQLReverseCandidateIntent struct {
	Candidate     MySQLReverseCandidate
	Forward       MySQLPostgresCutover
	ReverseSHA256 string
}

func (intent MySQLReverseCandidateIntent) Validate() error {
	if err := intent.Forward.Validate(); err != nil {
		return err
	}
	if !migrationDigestPattern.MatchString(intent.ReverseSHA256) {
		return errors.New("MySQL reverse candidate requires the exact SHA-256 from migration-reverse-plan")
	}
	return intent.Candidate.validate()
}

func (candidate MySQLReverseCandidate) validate() error {
	if !mysqlReverseServerUUID.MatchString(candidate.ServerUUID) || candidate.Database == "" ||
		strings.TrimSpace(candidate.Database) != candidate.Database || strings.ContainsRune(candidate.Database, 0) ||
		!mysqlReverseCandidateAccount(candidate.WriterAccount) || !mysqlReverseCandidateAccount(candidate.ReaderAccount) ||
		candidate.WriterAccount == candidate.ReaderAccount {
		return errors.New("MySQL reverse candidate requires an exact server UUID, database, and separate writer and verifier accounts")
	}
	return nil
}

func mysqlReverseCandidateAccount(account string) bool {
	user, host, found := strings.Cut(account, "@")
	return found && user != "" && host != "" && !strings.ContainsRune(host, '@') &&
		!strings.ContainsRune(account, 0) && strings.TrimSpace(account) == account
}

type MySQLReverseCandidateReceipt struct {
	Kind                        string         `json:"kind"`
	Version                     int            `json:"version"`
	ProjectID                   string         `json:"projectId"`
	BatchID                     string         `json:"batchId"`
	PostgresRuntimeRole         string         `json:"postgresRuntimeRole"`
	OriginalMySQLIdentitySHA256 string         `json:"originalMySQLIdentitySha256"`
	OriginalMySQLServerSHA256   string         `json:"originalMySQLServerSha256"`
	OriginalSourceSHA256        string         `json:"originalSourceSha256"`
	ForwardStagedTargetSHA256   string         `json:"forwardStagedTargetSha256"`
	ForwardDispatchSHA256       string         `json:"forwardDispatchSha256"`
	CandidateIdentitySHA256     string         `json:"candidateIdentitySha256"`
	DigestFormat                string         `json:"digestFormat"`
	ReverseSHA256               string         `json:"reverseSha256"`
	Counts                      map[string]int `json:"counts"`
	CompletedAt                 time.Time      `json:"completedAt"`
}

// StagePostgresMySQLReverseCandidate stages the validated PostgreSQL history on
// a separately initialized MySQL candidate. A restore of the original MySQL
// remains fenced. Only the exact staged receipt can be replayed without either
// source connection. The operation has no account or runtime activation path.
func StagePostgresMySQLReverseCandidate(ctx context.Context, candidate, postgres *sql.DB, intent MySQLReverseCandidateIntent,
	openOriginal func(context.Context) (*sql.DB, error), checkPostgresCatalog func(context.Context, *sql.Tx) error,
) (MySQLReverseCandidateReceipt, error) {
	receipt, err := processMySQLReverseCandidate(ctx, candidate, postgres, intent, nil, openOriginal, checkPostgresCatalog, true)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

// StagePostgresMySQLReverseCandidateFromSources opens and owns its source
// connections only for a new stage, after resolving the candidate journal.
func StagePostgresMySQLReverseCandidateFromSources(ctx context.Context, candidate *sql.DB, intent MySQLReverseCandidateIntent,
	openPostgres, openOriginal func(context.Context) (*sql.DB, error), checkPostgresCatalog func(context.Context, *sql.Tx) error,
) (MySQLReverseCandidateReceipt, error) {
	receipt, err := processMySQLReverseCandidate(ctx, candidate, nil, intent, openPostgres, openOriginal, checkPostgresCatalog, true)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

// VerifyMySQLReverseCandidate checks the immutable staging receipt and every
// recorded business row under independent SELECT-only credentials.
func VerifyMySQLReverseCandidate(ctx context.Context, candidate *sql.DB, intent MySQLReverseCandidateIntent) (MySQLReverseCandidateReceipt, error) {
	receipt, err := processMySQLReverseCandidate(ctx, candidate, nil, intent, nil, nil, nil, false)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func processMySQLReverseCandidate(ctx context.Context, candidate, postgres *sql.DB, intent MySQLReverseCandidateIntent,
	openPostgres, openOriginal func(context.Context) (*sql.DB, error), checkPostgresCatalog func(context.Context, *sql.Tx) error,
	staging bool,
) (MySQLReverseCandidateReceipt, error) {
	var zero MySQLReverseCandidateReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if candidate == nil {
		return zero, errors.New("MySQL reverse requires a dedicated candidate connection")
	}
	conn, release, err := lockMySQL(ctx, candidate, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	if err := checkMySQLReverseCandidateFence(ctx, conn, intent.Candidate, staging, false); err != nil {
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
		return zero, errors.New("MySQL reverse candidate requires a complete initialized execution release schema")
	}
	isolation := sql.LevelRepeatableRead
	if staging {
		isolation = sql.LevelReadCommitted
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: !staging})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseJournal(ctx, tx); err != nil {
		return zero, err
	}
	receipt, found, err := readMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if found {
		if err := verifyMySQLReverseCandidateReceipt(ctx, tx, intent, receipt); err != nil {
			return zero, err
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		if err := checkMySQLReverseCandidateFence(ctx, conn, intent.Candidate, staging, false); err != nil {
			return zero, err
		}
		return receipt, nil
	}
	if !staging {
		return zero, errors.New("MySQL reverse candidate has no committed staging receipt")
	}
	if (postgres == nil && openPostgres == nil) || openOriginal == nil || checkPostgresCatalog == nil {
		return zero, errors.New("a new MySQL reverse stage requires the fenced original MySQL and PostgreSQL source connections")
	}
	if err := checkMySQLReverseCandidateClosure(ctx, tx, nil, true); err != nil {
		return zero, err
	}
	if postgres == nil {
		postgres, err = openPostgres(ctx)
		if err != nil {
			return zero, err
		}
		if postgres == nil {
			return zero, errors.New("a new MySQL reverse stage requires a dedicated PostgreSQL source connection")
		}
		defer postgres.Close()
	}
	original, err := openOriginal(ctx)
	if err != nil {
		return zero, err
	}
	if original == nil || original == candidate {
		return zero, errors.New("MySQL reverse requires a distinct original MySQL connection")
	}
	defer original.Close()
	originalUUID, err := readMySQLReverseOriginalUUID(ctx, original)
	if err != nil {
		return zero, err
	}
	if originalUUID == intent.Candidate.ServerUUID {
		return zero, errors.New("MySQL reverse candidate must use a separate server UUID from the frozen original")
	}
	fence, err := lockMySQLMigrationSource(ctx, original)
	if err != nil {
		return zero, err
	}
	defer func() {
		_ = tx.Rollback()
		unlockMySQLMigrationSource(fence)
	}()
	var pendingRows int
	err = WithPostgresMySQLReverseStageInput(ctx, postgres, intent.Forward, intent.ReverseSHA256, checkPostgresCatalog,
		func(input PostgresMySQLReverseStageInput) (func(PostgresMySQLReverseStageRow) error, error) {
			plan := input.Plan
			relations, err := mysqlReverseRelationsForDigest(plan.DigestFormat)
			if err != nil {
				return nil, err
			}
			if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
				return nil, err
			}
			originalDispatches, err := verifyOriginalMySQLReverseCandidateSource(ctx, fence, originalUUID, input)
			if err != nil {
				return nil, err
			}
			if err := checkMySQLReverseCandidateFence(ctx, tx, intent.Candidate, true, true); err != nil {
				return nil, err
			}
			receipt = MySQLReverseCandidateReceipt{
				Kind: "postgres-mysql-reverse-stage", Version: mysqlReverseCandidateVersion,
				ProjectID: plan.ProjectID, BatchID: plan.BatchID, PostgresRuntimeRole: plan.RuntimeRole,
				OriginalMySQLIdentitySHA256: input.OriginalMySQLIdentitySHA256, OriginalMySQLServerSHA256: mysqlReverseHash(originalUUID),
				OriginalSourceSHA256: plan.OriginalSourceSHA256, ForwardStagedTargetSHA256: plan.ForwardStagedTargetSHA256,
				ForwardDispatchSHA256: input.ForwardDispatchSHA256, CandidateIdentitySHA256: mysqlReverseCandidateIdentity(intent.Candidate),
				DigestFormat: plan.DigestFormat, ReverseSHA256: plan.SourceSHA256, Counts: plan.Counts,
			}
			for _, count := range plan.Counts {
				pendingRows += count
			}
			return func(row PostgresMySQLReverseStageRow) error {
				if err := reconcileMySQLReverseDispatchRow(row, originalDispatches); err != nil {
					return err
				}
				if err := insertMySQLReverseRow(ctx, tx, relations, row); err != nil {
					return err
				}
				pendingRows--
				if pendingRows == 0 {
					return sealMySQLReverseCandidateSnapshot(ctx, tx, relations, &receipt)
				}
				return nil
			}, nil
		})
	if err != nil {
		return zero, err
	}
	if pendingRows != 0 || receipt.CompletedAt.IsZero() {
		return zero, errors.New("MySQL reverse candidate did not receive the complete source manifest")
	}
	if err := checkDurableMySQLCutoverFence(ctx, fence); err != nil {
		return zero, err
	}
	if err := checkMySQLReverseCandidateFence(ctx, tx, intent.Candidate, true, true); err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, fmt.Errorf("commit MySQL reverse candidate; retry the exact batch to reconcile the outcome: %v", sanitizeMySQLReverseCandidateError(err))
	}
	return receipt, nil
}

// Write the journal and verify native readback before the source's final
// maintenance check. Both remain uncommitted until that check has passed.
func sealMySQLReverseCandidateSnapshot(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, receipt *MySQLReverseCandidateReceipt) error {
	receipt.CompletedAt = time.Now().UTC().Truncate(time.Microsecond)
	packed, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO execution_reverse_migration_batches (slot, receipt)
		VALUES (1, CAST(? AS JSON))`, string(packed)); err != nil {
		return err
	}
	stored, found, err := readMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return err
	}
	storedJSON, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	if !found || string(storedJSON) != string(packed) {
		return errors.New("MySQL reverse candidate did not preserve the exact staging receipt")
	}
	return checkMySQLReverseCandidateContent(ctx, tx, relations, *receipt)
}

func readMySQLReverseOriginalUUID(ctx context.Context, original *sql.DB) (string, error) {
	var uuid string
	if err := original.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&uuid); err != nil {
		return "", err
	}
	if !mysqlReverseServerUUID.MatchString(uuid) {
		return "", errors.New("could not verify the original MySQL server UUID")
	}
	return uuid, nil
}

func verifyOriginalMySQLReverseCandidateSource(ctx context.Context, original *sql.Conn, uuid string, input PostgresMySQLReverseStageInput) (map[string]mysqlMigrationDispatchReceipt, error) {
	var pinned string
	if err := original.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&pinned); err != nil {
		return nil, err
	}
	identity, err := identifyMySQLMigrationSource(ctx, original)
	if err != nil {
		return nil, err
	}
	if pinned != uuid || identity != input.OriginalMySQLIdentitySHA256 {
		return nil, errors.New("original MySQL server or database differs from the activated PostgreSQL journal")
	}
	if err := checkDurableMySQLCutoverFence(ctx, original); err != nil {
		return nil, err
	}
	dispatches := make(map[string]mysqlMigrationDispatchReceipt)
	baseline, err := fingerprintMySQLMigrationProject(ctx, original, input.Plan.ProjectID,
		func(project *mysqlFrozenMigrationProject, run func(*MySQLSettledMigrationRoot) error, dispatch func(mysqlMigrationDispatchReceipt) error) error {
			if err := checkOriginalIssueDispatchAttempts(project.issueDispatch, input.Plan.issueDispatch); err != nil {
				return err
			}
			return walkMySQLFrozenProject(ctx, project, run, dispatch)
		}, nil, func(dispatch mysqlMigrationDispatchReceipt) error {
			dispatches[dispatch.entry.Key] = dispatch
			return nil
		})
	if err != nil {
		return nil, err
	}
	if baseline.SourceSHA256 != input.Plan.OriginalSourceSHA256 {
		return nil, errors.New("original frozen MySQL no longer matches the forward source digest")
	}
	postgresKeys := make(map[string]PostgresReverseKey, len(input.Plan.Dispatches))
	for _, dispatch := range input.Plan.Dispatches {
		postgresKeys[dispatch.KeySHA256] = dispatch
	}
	for key, original := range dispatches {
		current, present := postgresKeys[mysqlReverseHash(key)]
		if !present || current.RunID != original.entry.RunID || current.Disposition != original.entry.Disposition {
			return nil, errors.New("PostgreSQL reverse source lost or changed an original MySQL dispatch identity")
		}
	}
	return dispatches, nil
}

func reconcileMySQLReverseDispatchRow(row PostgresMySQLReverseStageRow, original map[string]mysqlMigrationDispatchReceipt) error {
	if row.Table != "run_dispatch_keys" {
		return nil
	}
	prior, exists := original[row.Values[1].(string)]
	if !exists {
		return nil
	}
	if row.Values[2] != prior.entry.Fingerprint || row.Values[3] != prior.entry.RunID ||
		!row.Values[4].(time.Time).Equal(prior.createdAt) {
		return errors.New("PostgreSQL reverse source changed an original MySQL dispatch fingerprint or timestamp")
	}
	return nil
}

func checkMySQLReverseJournal(ctx context.Context, tx *sql.Tx) error {
	return checkMySQLReverseJournalTable(ctx, tx, mysqlReverseJournal)
}

func checkMySQLReverseJournalTable(ctx context.Context, tx *sql.Tx, table string) error {
	var exact bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'
	) AND (
		SELECT COUNT(*) = 2 AND SUM(CASE
			WHEN COLUMN_NAME = 'slot' AND COLUMN_TYPE = 'tinyint unsigned' AND COLUMN_KEY = 'PRI' AND IS_NULLABLE = 'NO' AND EXTRA = '' THEN 1
			WHEN COLUMN_NAME = 'receipt' AND DATA_TYPE = 'json' AND COLUMN_KEY = '' AND IS_NULLABLE = 'NO' AND EXTRA = '' THEN 1
			ELSE 0 END) = 2 FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
	)`, table, table).Scan(&exact)
	if err != nil {
		return err
	}
	if !exact {
		return errors.New("MySQL reverse candidate requires a prepared InnoDB staging journal")
	}
	return nil
}

func readMySQLReverseCandidateReceipt(ctx context.Context, tx *sql.Tx) (MySQLReverseCandidateReceipt, bool, error) {
	var receipt MySQLReverseCandidateReceipt
	found, err := readMySQLReverseJournalReceipt(ctx, tx, mysqlReverseJournal, &receipt)
	return receipt, found, err
}

func readMySQLReverseJournalReceipt(ctx context.Context, db mysqlReverseQueries, table string, receipt any) (bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT slot, receipt FROM `+quoteMySQLReverseName(table)+` LIMIT 2`)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return false, rows.Err()
	}
	var slot int
	var raw []byte
	if err := rows.Scan(&slot, &raw); err != nil {
		return false, err
	}
	if slot != 1 || rows.Next() || json.Unmarshal(raw, receipt) != nil {
		return false, errors.New("MySQL reverse candidate has an invalid journal receipt")
	}
	return true, rows.Err()
}

func verifyMySQLReverseCandidateReceipt(ctx context.Context, tx *sql.Tx, intent MySQLReverseCandidateIntent, receipt MySQLReverseCandidateReceipt) error {
	relations, err := mysqlReverseRelationsForDigest(receipt.DigestFormat)
	if err != nil {
		return err
	}
	if receipt.DigestFormat == postgresReverseIssueDispatchMigrationFormat && receipt.Counts["issue_dispatch_attempts"] <= 0 {
		return errors.New("MySQL reverse candidate receipt is missing its Issue dispatch ledger")
	}
	if receipt.Kind != "postgres-mysql-reverse-stage" || receipt.Version != mysqlReverseCandidateVersion ||
		receipt.ProjectID != intent.Forward.ProjectID || receipt.BatchID != intent.Forward.BatchID ||
		receipt.PostgresRuntimeRole != intent.Forward.RuntimeRole || receipt.OriginalSourceSHA256 != intent.Forward.SourceSHA256 ||
		receipt.CandidateIdentitySHA256 != mysqlReverseCandidateIdentity(intent.Candidate) ||
		receipt.OriginalMySQLServerSHA256 == mysqlReverseHash(intent.Candidate.ServerUUID) ||
		receipt.ReverseSHA256 != intent.ReverseSHA256 ||
		!migrationDigestPattern.MatchString(receipt.OriginalMySQLIdentitySHA256) ||
		!migrationDigestPattern.MatchString(receipt.OriginalMySQLServerSHA256) ||
		!migrationDigestPattern.MatchString(receipt.ForwardStagedTargetSHA256) ||
		!migrationDigestPattern.MatchString(receipt.ForwardDispatchSHA256) || receipt.CompletedAt.IsZero() {
		return errors.New("MySQL reverse candidate is already bound to a different staging batch or has invalid receipt provenance")
	}
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return err
	}
	return checkMySQLReverseCandidateContent(ctx, tx, relations, receipt)
}

func checkMySQLReverseCandidateContent(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, receipt MySQLReverseCandidateReceipt) error {
	if err := checkMySQLReverseCandidateClosure(ctx, tx, relations, false); err != nil {
		return err
	}
	plan := PostgresMySQLReversePlan{ProjectID: receipt.ProjectID, BatchID: receipt.BatchID, DigestFormat: receipt.DigestFormat,
		OriginalSourceSHA256: receipt.OriginalSourceSHA256, ForwardStagedTargetSHA256: receipt.ForwardStagedTargetSHA256}
	digest, counts, err := digestMySQLReverseRows(ctx, tx, relations, plan)
	if err != nil {
		return err
	}
	if digest != receipt.ReverseSHA256 || !maps.Equal(counts, receipt.Counts) {
		return errors.New("MySQL reverse candidate content differs from the exact PostgreSQL manifest")
	}
	return nil
}

func mysqlReverseCandidateIdentity(candidate MySQLReverseCandidate) string {
	return mysqlReverseHash("mysql-execution-reverse-candidate-v1\x00" + candidate.ServerUUID + "\x00" + candidate.Database)
}

func mysqlReverseHash(text string) string {
	digest := sha256.Sum256([]byte(text))
	return hex.EncodeToString(digest[:])
}

func sanitizeMySQLReverseCandidateError(err error) error {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return fmt.Errorf("MySQL reverse candidate operation failed (error %d)", mysqlErr.Number)
	}
	return err
}
