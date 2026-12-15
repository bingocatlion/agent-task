// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/migrations"
)

func ApplyScyllaMySQLReconciliationCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent, verifiedStage string) (string, error) {
	release, err := applyScyllaMySQLReconciliationCatalog(ctx, db, intent, verifiedStage)
	return release, sanitizeMySQLReverseCandidateError(err)
}

func applyScyllaMySQLReconciliationCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent, verifiedStage string) (string, error) {
	if err := intent.validateLegacyReconciliation(); err != nil {
		return "", err
	}
	if db == nil || !migrationDigestPattern.MatchString(verifiedStage) {
		return "", errors.New("ScyllaDB reconciliation catalog requires the independently verified offline candidate stage receipt")
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return "", err
	}
	defer unlock()
	var account string
	if err := conn.QueryRowContext(ctx, `SELECT CURRENT_USER()`).Scan(&account); err != nil {
		return "", err
	}
	if account == intent.Candidate.WriterAccount || account == intent.Candidate.ReaderAccount {
		return "", errors.New("ScyllaDB reconciliation catalog requires a separate MySQL maintenance account")
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, intent.Candidate, account, true); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLCandidateIsolation(ctx, conn); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return "", err
	}
	catalog, err := prepareScyllaMySQLRunnerHistoryCatalog(ctx, conn, intent, verifiedStage)
	if err != nil {
		return "", err
	}
	if catalog.Kind == "" {
		return "", errors.New("ScyllaDB reconciliation catalog requires the audited 054 Runner history schema")
	}
	if _, err := conn.ExecContext(ctx, migrations.ExecutionMySQLScyllaReconciliationRelease); err != nil {
		return "", err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err := checkScyllaMySQLRunnerHistoryStage(ctx, tx, intent, verifiedStage); err != nil {
		return "", err
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReconciliationJournal); err != nil {
		return "", err
	}
	return mysqlReverseHash(migrations.ExecutionMySQLScyllaReconciliationRelease), tx.Commit()
}
