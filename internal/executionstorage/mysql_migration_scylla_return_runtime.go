// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
)

func checkScyllaMySQLReturnRuntime(ctx context.Context, conn *sql.Conn, intent MySQLReverseRuntimeIntent,
	candidate MySQLReverseCandidate, account string, writable, noRoles bool,
) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	if err := checkLegacyScyllaMySQLReturnMarker(ctx, conn); err != nil {
		return err
	}
	if intent.ProcessRole != "worker" {
		return errors.New("ScyllaDB reverse MySQL runtime authorization requires -role worker")
	}
	if !writable || !noRoles || mysqlReverseCandidateIdentity(candidate) != intent.CandidateIdentitySHA256 {
		return errors.New("ScyllaDB reverse MySQL runtime candidate identity or startup fence does not match")
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReturnJournal); err != nil {
		return err
	}
	receipt, found, err := readScyllaMySQLReturnReceipt(ctx, tx)
	if err != nil {
		return err
	}
	if !found || !validScyllaMySQLReturnReceipt(receipt) || !receipt.RuntimeWriterAuthorized ||
		receipt.Binding.CandidateIdentitySHA256 != intent.CandidateIdentitySHA256 || receipt.Binding.RuntimeAccount != account {
		return errors.New("ScyllaDB reverse MySQL runtime lacks an authorized handoff for its exact account")
	}
	digest, err := mysqlReverseReceiptSHA256(receipt)
	if err != nil || digest != intent.AuthorizationSHA256 {
		return errors.New("ScyllaDB reverse MySQL runtime authorization differs from the configured receipt SHA-256")
	}
	if err := checkScyllaMySQLNativeIssueCatalog(ctx, tx, receipt.Binding.Source.Format); err != nil {
		return err
	}
	if receipt.Binding.Source.Format == ScyllaMySQLReverseInsightFormat {
		var credential bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM insight_sources WHERE token_hash IS NOT NULL)").Scan(&credential); err != nil || credential {
			return errors.New("ScyllaDB report return requires inactive historical Insight sources")
		}
	}
	catalogInstalled, err := checkScyllaMySQLCatalogLedger(ctx, tx)
	if err != nil || !catalogInstalled {
		return errors.New("ScyllaDB reverse MySQL runtime cannot verify the audited candidate SQL release")
	}
	stage, found, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	if err != nil || !found {
		return errors.New("ScyllaDB reverse MySQL runtime cannot verify the committed stage journal")
	}
	history, _, found, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
	if err != nil || !found || !scyllaMySQLReturnMatchesHistory(receipt, stage, history) {
		return errors.New("ScyllaDB reverse MySQL runtime handoff differs from the exact reconciled candidate journals")
	}
	catalog, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, stage, false)
	if err != nil || catalog.Kind == "" {
		return errors.New("ScyllaDB reverse MySQL runtime cannot verify the audited Runner history catalog")
	}
	catalogSHA, err := mysqlReverseReceiptSHA256(catalog)
	if err != nil || history.HistoryCatalogSHA256 != catalogSHA {
		return errors.New("ScyllaDB reverse MySQL runtime history schema differs from its authorized reconciliation")
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, tx, candidate, account, true); err != nil {
		return err
	}
	if err := checkScyllaMySQLCandidateIsolation(ctx, tx); err != nil {
		return err
	}
	for _, locked := range []string{receipt.Binding.StageWriterAccount, receipt.Binding.StageReaderAccount, receipt.Binding.OperatorAccount} {
		if err := checkMySQLReverseRuntimeAccountLocked(ctx, tx, locked); err != nil {
			return err
		}
	}
	business, heartbeat, schemas := false, false, false
	err = checkMySQLReverseGrants(ctx, tx, func(grant string) bool {
		privileges, object, ok := mysqlReverseGrantParts(grant)
		if !ok {
			return false
		}
		if privileges == "SHOW DATABASES" && object == "*.*" {
			schemas = true
			return true
		}
		prefix := quoteMySQLReverseName(candidate.Database) + "."
		if !strings.HasPrefix(object, prefix) {
			return mongoMySQLCandidateGrant(grant, privileges, object, candidate.Database, false)
		}
		if scyllaMySQLReturnRuntimeGrant(privileges, object, candidate.Database) {
			return true
		}
		switch object {
		case prefix + quoteMySQLReverseName("engine_instances"):
			parts := strings.Split(privileges, ", ")
			slices.Sort(parts)
			heartbeat = slices.Equal(parts, []string{"DELETE", "INSERT", "SELECT", "UPDATE"}) ||
				slices.Equal(parts, []string{"DELETE", "INSERT", "UPDATE"})
			return heartbeat
		case prefix + quoteMySQLReverseName("projects"):
			business = privileges == "UPDATE (name)" || privileges == "UPDATE (`name`)" ||
				privileges == "SELECT, UPDATE (name)" || privileges == "SELECT, UPDATE (`name`)"
			return business
		default:
			return false
		}
	})
	if err != nil {
		return err
	}
	if !business || !heartbeat || !schemas {
		return errors.New("ScyllaDB reverse MySQL runtime requires its exact bounded heartbeat, project and inventory grants")
	}
	return tx.Commit()
}
