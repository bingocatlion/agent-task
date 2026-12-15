// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"agentflow/migrations"
)

func VerifyScyllaMySQLReturnReady(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	return InspectScyllaMySQLReverseCandidate(ctx, db, intent.Stage, intent.VerifiedStageSHA256,
		func(ctx context.Context, tx *sql.Tx, _ ScyllaMySQLReverseCandidateReceipt, _ []ScyllaMySQLNativeRow) error {
			_, err := verifyScyllaMySQLReturnTarget(ctx, tx, intent, false)
			return err
		})
}

func ApplyScyllaMySQLReturnCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent) (string, error) {
	release, err := applyScyllaMySQLReturnCatalog(ctx, db, intent)
	return release, sanitizeMySQLReverseCandidateError(err)
}

func applyScyllaMySQLReturnCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent) (string, error) {
	if err := intent.Validate(); err != nil {
		return "", err
	}
	if db == nil {
		return "", errors.New("ScyllaDB reverse handoff catalog requires the dedicated MySQL candidate")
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
	candidate := intent.Stage.Candidate
	if account == candidate.WriterAccount || account == candidate.ReaderAccount || account == intent.OperatorAccount || account == intent.RuntimeAccount {
		return "", errors.New("ScyllaDB reverse handoff catalog requires a separate MySQL maintenance account")
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, true); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLCandidateIsolation(ctx, conn); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLReturnCatalog(ctx, conn, intent, false); err != nil {
		return "", err
	}
	if _, err := conn.ExecContext(ctx, migrations.ExecutionMySQLScyllaReturnRelease); err != nil {
		return "", err
	}
	if err := checkScyllaMySQLReturnCatalog(ctx, conn, intent, true); err != nil {
		return "", err
	}
	return mysqlReverseHash(migrations.ExecutionMySQLScyllaReturnRelease), nil
}

func checkScyllaMySQLReturnCatalog(ctx context.Context, conn *sql.Conn, intent ScyllaMySQLReturnIntent, installed bool) error {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := verifyScyllaMySQLReturnTarget(ctx, tx, intent, false); err != nil {
		return err
	}
	if installed {
		if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReturnJournal); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func checkScyllaMySQLReturnAccount(ctx context.Context, conn mysqlReverseQueries, intent ScyllaMySQLReturnIntent, operator bool) error {
	candidate := intent.Stage.Candidate
	account := candidate.ReaderAccount
	if operator {
		account = intent.OperatorAccount
	}
	if err := checkScyllaMySQLCandidateScope(ctx, conn, candidate, account, operator, func(_ string, privileges, object string) bool {
		return operator && object == quoteMySQLReverseName(candidate.Database)+"."+quoteMySQLReverseName(scyllaMySQLReturnJournal) &&
			(privileges == "INSERT" || privileges == "SELECT, INSERT")
	}); err != nil {
		return err
	}
	locked := []string{candidate.WriterAccount, intent.RuntimeAccount}
	if operator {
		locked = append(locked, candidate.ReaderAccount)
	} else {
		locked = append(locked, intent.OperatorAccount)
	}
	for _, name := range locked {
		if err := checkMySQLReverseRuntimeAccountLocked(ctx, conn, name); err != nil {
			return err
		}
	}
	return nil
}

func scyllaMySQLReturnRuntimeGrant(privileges, object, database string) bool {
	table, match := strings.CutPrefix(object, quoteMySQLReverseName(database)+".")
	// The native wire archive is maintenance-only and contains historic
	// authentication evidence. Never grant the runtime schema-wide SELECT.
	if !match || table == "*" || table == quoteMySQLReverseName(scyllaMySQLReverseNativeTable) ||
		!strings.HasPrefix(table, "`") || !strings.HasSuffix(table, "`") {
		return false
	}
	return privileges == "SELECT"
}
