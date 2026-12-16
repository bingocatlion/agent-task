// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/migrations"
)

type ScyllaMySQLReconciliationCatalogReceipt struct {
	Kind                    string `json:"kind"`
	Version                 int    `json:"version"`
	VerifiedStageSHA256     string `json:"verifiedStageSha256"`
	ReleaseSHA256           string `json:"releaseSha256"`
	CheckpointVersion       int    `json:"checkpointVersion,omitempty"`
	CheckpointReleaseSHA256 string `json:"checkpointReleaseSha256,omitempty"`
}

func ApplyScyllaMySQLReconciliationCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent, verifiedStage string) (ScyllaMySQLReconciliationCatalogReceipt, error) {
	release, err := applyScyllaMySQLReconciliationCatalog(ctx, db, intent, verifiedStage)
	return release, sanitizeMySQLReverseCandidateError(err)
}

func applyScyllaMySQLReconciliationCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent, verifiedStage string) (ScyllaMySQLReconciliationCatalogReceipt, error) {
	var zero ScyllaMySQLReconciliationCatalogReceipt
	if err := intent.validateReconciliation(); err != nil {
		return zero, err
	}
	if db == nil || !migrationDigestPattern.MatchString(verifiedStage) {
		return zero, errors.New("ScyllaDB reconciliation catalog requires the independently verified offline candidate stage receipt")
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer unlock()
	var account string
	if err := conn.QueryRowContext(ctx, `SELECT CURRENT_USER()`).Scan(&account); err != nil {
		return zero, err
	}
	if account == intent.Candidate.WriterAccount || account == intent.Candidate.ReaderAccount {
		return zero, errors.New("ScyllaDB reconciliation catalog requires a separate MySQL maintenance account")
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, intent.Candidate, account, true); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLCandidateIsolation(ctx, conn); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return zero, err
	}
	catalog, err := prepareScyllaMySQLRunnerHistoryCatalog(ctx, conn, intent, verifiedStage)
	if err != nil {
		return zero, err
	}
	if catalog.Kind == "" {
		return zero, errors.New("ScyllaDB reconciliation catalog requires the audited 054 Runner history schema")
	}
	if _, err := conn.ExecContext(ctx, migrations.ExecutionMySQLScyllaReconciliationRelease); err != nil {
		return zero, err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	stage, err := checkScyllaMySQLRunnerHistoryStage(ctx, tx, intent, verifiedStage)
	if err != nil {
		return zero, err
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReconciliationJournal); err != nil {
		return zero, err
	}
	needed, err := needsCheckpointHistory(ctx, tx, stage)
	if err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, err
	}
	release := ScyllaMySQLReconciliationCatalogReceipt{Kind: "scylladb-mysql-reconciliation-catalog", Version: 55, VerifiedStageSHA256: verifiedStage, ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaReconciliationRelease)}
	if needed {
		if err := installCheckpointHistory(ctx, conn, intent, verifiedStage, account); err != nil {
			return zero, err
		}
		release.CheckpointVersion = scyllaCheckpointVersion
		release.CheckpointReleaseSHA256 = checkpointRelease(verifiedStage).ReleaseSHA256
	}
	return release, nil
}
