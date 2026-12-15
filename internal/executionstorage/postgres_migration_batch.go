// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
)

var migrationBatchIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
var migrationDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

type MySQLPostgresMigrationBatch struct {
	ProjectID    string
	BatchID      string
	SourceSHA256 string
}

func (batch MySQLPostgresMigrationBatch) Validate() error {
	if batch.ProjectID == "" || strings.TrimSpace(batch.ProjectID) != batch.ProjectID || strings.ContainsRune(batch.ProjectID, 0) {
		return errors.New("migration batch requires one exact project ID via -db-project")
	}
	if !migrationBatchIDPattern.MatchString(batch.BatchID) {
		return errors.New("migration batch requires a 1–128 character -db-migration-batch ID using letters, digits, dots, hyphens or underscores and starting with a letter or digit")
	}
	if !migrationDigestPattern.MatchString(batch.SourceSHA256) {
		return errors.New("migration batch requires the lowercase SHA-256 from migration-plan via -db-migration-source-sha256")
	}
	return nil
}

type MySQLPostgresMigrationBatchReceipt struct {
	Kind               string                           `json:"kind"`
	Version            int                              `json:"version"`
	Scope              string                           `json:"scope"`
	ProjectID          string                           `json:"projectId"`
	BatchID            string                           `json:"batchId"`
	SourceDigestFormat string                           `json:"sourceDigestFormat"`
	SourceSHA256       string                           `json:"sourceSha256"`
	TargetDigestFormat string                           `json:"targetDigestFormat"`
	TargetSHA256       string                           `json:"targetSha256"`
	DispatchSHA256     string                           `json:"dispatchSha256"`
	Counts             MySQLPostgresMigrationPlanCounts `json:"counts"`
	CompletedAt        time.Time                        `json:"completedAt"`
	TargetActivation   string                           `json:"targetActivation"`
}

type postgresMigrationBatchRecord struct {
	MySQLPostgresMigrationBatchReceipt
	runIDs         []string
	sourceIdentity sql.NullString
	anchorSHA256   sql.NullString
}

const targetMigrationDigestFormat = "sha256/postgresql-stage-v1"
const targetIssueDispatchMigrationDigestFormat = "sha256/postgresql-stage-v2"

func (record *postgresMigrationBatchRecord) setDigestFormats() {
	if record.Counts.hasIssueDispatch() {
		record.SourceDigestFormat = mysqlPostgresIssueDispatchMigrationDigestFormat
		record.TargetDigestFormat = targetIssueDispatchMigrationDigestFormat
	}
}

// StageMySQLPostgresMigrationBatch stages one verified project and its receipt
// atomically. openSource is called only for a new batch. A retry re-verifies
// the exact committed PostgreSQL batch without requiring MySQL connectivity.
func StageMySQLPostgresMigrationBatch(ctx context.Context, destination *sql.DB, batch MySQLPostgresMigrationBatch,
	openSource func(context.Context) (*sql.DB, error), checkCatalog func(context.Context, *sql.Tx) error,
) (MySQLPostgresMigrationBatchReceipt, error) {
	return checkMySQLPostgresMigrationBatch(ctx, destination, batch, false, openSource, checkCatalog)
}

// VerifyMySQLPostgresMigrationBatch validates the committed copy and dispatch
// identities from an independent read-only PostgreSQL transaction.
func VerifyMySQLPostgresMigrationBatch(ctx context.Context, destination *sql.DB, batch MySQLPostgresMigrationBatch,
	checkCatalog func(context.Context, *sql.Tx) error,
) (MySQLPostgresMigrationBatchReceipt, error) {
	return checkMySQLPostgresMigrationBatch(ctx, destination, batch, true, nil, checkCatalog)
}

func checkMySQLPostgresMigrationBatch(ctx context.Context, destination *sql.DB, batch MySQLPostgresMigrationBatch, readOnly bool,
	openSource func(context.Context) (*sql.DB, error), checkCatalog func(context.Context, *sql.Tx) error,
) (MySQLPostgresMigrationBatchReceipt, error) {
	var zero MySQLPostgresMigrationBatchReceipt
	if err := batch.Validate(); err != nil {
		return zero, err
	}
	target, err := beginPostgresMigrationBatch(ctx, destination, postgresMigrationTxMode{readOnly: readOnly}, checkCatalog)
	if err != nil {
		return zero, err
	}
	defer target.Rollback()
	record, found, err := readPostgresMigrationBatch(ctx, target, batch)
	if err != nil {
		return zero, err
	}
	if found {
		if err := verifyPostgresMigrationCopy(ctx, target, record); err != nil {
			return zero, err
		}
		if err := target.Commit(); err != nil {
			return zero, postgresMigrationStageError("finish PostgreSQL migration receipt verification", err)
		}
		return record.MySQLPostgresMigrationBatchReceipt, nil
	}
	if readOnly {
		return zero, errors.New("PostgreSQL migration batch has no committed receipt")
	}
	var cutoverExists bool
	if err := target.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mantis_execution.execution_migration_cutover)`).Scan(&cutoverExists); err != nil {
		return zero, postgresMigrationStageError("check PostgreSQL migration cutover journal before staging", err)
	}
	if cutoverExists {
		return zero, errors.New("PostgreSQL migration cutover already owns this target database")
	}
	if openSource == nil {
		return zero, errors.New("a new PostgreSQL migration batch requires the fenced MySQL source")
	}
	source, err := openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil || source == destination {
		return zero, errors.New("migration-stage requires a distinct MySQL source")
	}
	defer source.Close()
	fence, err := lockMySQLMigrationSource(ctx, source)
	if err != nil {
		return zero, err
	}
	defer unlockMySQLMigrationSource(fence)
	record, err = insertPostgresMigrationBatch(ctx, target, fence, batch)
	if err != nil {
		return zero, err
	}
	if err := checkMySQLMigrationSourceFence(ctx, fence); err != nil {
		return zero, err
	}
	if err := checkPostgresMigrationTargetFence(ctx, target); err != nil {
		return zero, err
	}
	if err := target.Commit(); err != nil {
		return zero, postgresMigrationStageError("commit PostgreSQL migration batch; retry its exact identity to reconcile the outcome", err)
	}
	return record.MySQLPostgresMigrationBatchReceipt, nil
}

func newPostgresMigrationBatchRecord(batch MySQLPostgresMigrationBatch) postgresMigrationBatchRecord {
	return postgresMigrationBatchRecord{MySQLPostgresMigrationBatchReceipt: MySQLPostgresMigrationBatchReceipt{
		Kind: "mysql-postgres-migration-stage", Version: 1, Scope: "settled-project-run-history",
		ProjectID: batch.ProjectID, BatchID: batch.BatchID, SourceSHA256: batch.SourceSHA256,
		SourceDigestFormat: mysqlPostgresMigrationDigestFormat, TargetDigestFormat: targetMigrationDigestFormat,
		TargetActivation: "operator-controlled",
	}, runIDs: []string{}}
}

func readPostgresMigrationBatch(ctx context.Context, target *sql.Tx, batch MySQLPostgresMigrationBatch) (postgresMigrationBatchRecord, bool, error) {
	record := newPostgresMigrationBatchRecord(batch)
	rows, err := target.QueryContext(ctx, `SELECT batch_id, project_id, source_sha256, target_sha256, dispatch_sha256, counts, run_ids, completed_at,
		source_identity_sha256, anchor_sha256
		FROM mantis_execution.execution_migration_batches WHERE batch_id = $1 OR project_id = $2`, batch.BatchID, batch.ProjectID)
	if err != nil {
		return record, false, postgresMigrationStageError("read PostgreSQL migration batch receipt", err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var id, project, source string
		var counts, runIDs []byte
		if err := rows.Scan(&id, &project, &source, &record.TargetSHA256, &record.DispatchSHA256, &counts, &runIDs, &record.CompletedAt,
			&record.sourceIdentity, &record.anchorSHA256); err != nil {
			return record, false, postgresMigrationStageError("decode PostgreSQL migration batch receipt", err)
		}
		if found || id != batch.BatchID || project != batch.ProjectID || source != batch.SourceSHA256 {
			return record, false, errors.New("PostgreSQL migration batch identity conflicts with an existing batch or project receipt")
		}
		if json.Unmarshal(counts, &record.Counts) != nil || json.Unmarshal(runIDs, &record.runIDs) != nil ||
			record.Counts.IssueDispatchTasks < 0 || record.Counts.IssueDispatchAttempts < record.Counts.IssueDispatchTasks ||
			record.runIDs == nil || record.CompletedAt.IsZero() || !migrationDigestPattern.MatchString(record.TargetSHA256) ||
			!migrationDigestPattern.MatchString(record.DispatchSHA256) || record.sourceIdentity.Valid != record.anchorSHA256.Valid ||
			record.sourceIdentity.Valid && (!migrationDigestPattern.MatchString(record.sourceIdentity.String) || !migrationDigestPattern.MatchString(record.anchorSHA256.String)) {
			return record, false, errors.New("invalid committed PostgreSQL migration batch receipt")
		}
		record.setDigestFormats()
		record.CompletedAt = record.CompletedAt.UTC()
		found = true
	}
	if err := rows.Err(); err != nil {
		return record, false, postgresMigrationStageError("read PostgreSQL migration batch receipt rows", err)
	}
	return record, found, nil
}

func insertPostgresMigrationBatch(ctx context.Context, target *sql.Tx, source *sql.Conn, batch MySQLPostgresMigrationBatch) (postgresMigrationBatchRecord, error) {
	record := newPostgresMigrationBatchRecord(batch)
	dispatchDigest := sha256.New()
	dispatchRecords := json.NewEncoder(dispatchDigest)
	plan, err := collectMySQLPostgresProjectPlan(ctx, source, target, batch.ProjectID, func(root *MySQLSettledMigrationRoot) error {
		record.runIDs = append(record.runIDs, root.Run.ID)
		return insertPostgresMigrationRoot(ctx, target, root)
	}, func(original mysqlMigrationDispatchReceipt) error {
		entry := original.entry
		if err := writePostgresStageDispatchDigest(dispatchRecords, entry.Key, entry.Fingerprint, entry.RunID, entry.Disposition, original.createdAt); err != nil {
			return err
		}
		return insertPostgresMigrationDispatchReceipt(ctx, target, batch.ProjectID, original)
	})
	if err != nil {
		return record, err
	}
	if plan.SourceSHA256 != batch.SourceSHA256 {
		return record, errors.New("MySQL source digest changed since migration-plan; PostgreSQL stage was rolled back")
	}
	record.Counts = plan.Counts
	record.setDigestFormats()
	record.DispatchSHA256 = hex.EncodeToString(dispatchDigest.Sum(nil))
	targetDigest, err := digestPostgresMigrationCopy(ctx, target, record)
	if err != nil {
		return record, err
	}
	record.TargetSHA256 = targetDigest
	sourceIdentity, err := identifyMySQLMigrationSource(ctx, source)
	if err != nil {
		return record, err
	}
	anchorSHA256, err := digestPostgresMigrationAnchors(ctx, target)
	if err != nil {
		return record, err
	}
	counts, err := json.Marshal(record.Counts)
	if err != nil {
		return record, err
	}
	runIDs, err := json.Marshal(record.runIDs)
	if err != nil {
		return record, err
	}
	err = target.QueryRowContext(ctx, `INSERT INTO mantis_execution.execution_migration_batches
		(batch_id, project_id, source_sha256, target_sha256, dispatch_sha256, counts, run_ids, source_identity_sha256, anchor_sha256)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8, $9) RETURNING completed_at`,
		record.BatchID, record.ProjectID, record.SourceSHA256, record.TargetSHA256, record.DispatchSHA256, string(counts), string(runIDs),
		sourceIdentity, anchorSHA256).Scan(&record.CompletedAt)
	if err != nil {
		return record, postgresMigrationStageError("insert durable PostgreSQL migration batch receipt", err)
	}
	record.CompletedAt = record.CompletedAt.UTC()
	return record, nil
}

func writePostgresStageDispatchDigest(records *json.Encoder, key, fingerprint, runID, disposition string, createdAt time.Time) error {
	return records.Encode([]any{key, fingerprint, runID, disposition, createdAt.UTC()})
}
