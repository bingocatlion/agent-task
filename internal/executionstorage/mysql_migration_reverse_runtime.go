// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
)

type MySQLReverseRuntimeIntent struct {
	CandidateIdentitySHA256 string
	AuthorizationSHA256     string
	ProcessRole             string
}

func (intent MySQLReverseRuntimeIntent) Validate() error {
	if !migrationDigestPattern.MatchString(intent.CandidateIdentitySHA256) ||
		!migrationDigestPattern.MatchString(intent.AuthorizationSHA256) {
		return errors.New("MySQL reverse runtime requires the exact candidate identity and authorization receipt SHA-256 values")
	}
	return nil
}

// CheckMySQLReverseRuntimeStartup is the execution process startup gate. A
// candidate runtime account can see its release handoff journal, so even an
// accidental ordinary DSN cannot bypass the configured authorization.
func CheckMySQLReverseRuntimeStartup(ctx context.Context, conn *sql.DB, intent *MySQLReverseRuntimeIntent) error {
	pinned, err := conn.Conn(ctx)
	if err != nil {
		return err
	}
	defer pinned.Close()
	var uuid, database, account string
	var marked, mongoMarked, mongoFamilyMarked, scyllaMarked, scyllaFamilyMarked, writable, noRoles bool
	err = pinned.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE(), CURRENT_USER(),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME IN ('execution_reverse_migration_batches', 'execution_reverse_handoff')),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME IN (?, ?, ?, ?)),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?)),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME IN (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?, ?)),
		NOT @@GLOBAL.read_only AND NOT @@GLOBAL.super_read_only,
		CURRENT_ROLE() = 'NONE' AND @@GLOBAL.mandatory_roles = ''`, mongoMySQLReverseCandidateJournal, mongoMySQLReverseHandoffJournal,
		mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueEvidenceTable, MongoMySQLNativeFamilyAttemptsTable, MongoMySQLLiveFamilyAttemptsTable,
		scyllaMySQLReverseCatalogLedger, scyllaMySQLReverseJournal, scyllaMySQLReverseNativeTable,
		scyllaMySQLRunnerHistoryLedger, scyllaMySQLReconciliationJournal, scyllaMySQLReturnJournal, scyllaMySQLReturnIssueSchemaTable,
		scyllaCheckpointLedger, recoveryGrantTable, recoveryReceiptTable, scyllaMySQLActivationBaselineTable, scyllaMySQLOrdinaryReturnTable,
		scyllaMySQLFirstWriteTable, ScyllaMySQLFamilyReturnStageTable, ScyllaMySQLFamilyReturnRowsTable, ScyllaMySQLFamilyReturnLineageTable).
		Scan(&uuid, &database, &account, &marked, &mongoMarked, &mongoFamilyMarked, &scyllaMarked, &scyllaFamilyMarked, &writable, &noRoles)
	if err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	if scyllaFamilyMarked {
		return errors.New("ScyllaDB family return MySQL candidate is fenced for offline staging")
	}
	if mongoFamilyMarked {
		return errors.New("MongoDB native family MySQL candidate is fenced for offline staging")
	}
	if scyllaMarked {
		if marked || mongoMarked {
			return errors.New("ScyllaDB reverse MySQL candidate has conflicting migration markers")
		}
		if intent == nil {
			return errors.New("ScyllaDB reverse MySQL candidate is fenced for offline staging and reconciliation")
		}
		candidate := MySQLReverseCandidate{ServerUUID: uuid, Database: database}
		return sanitizeMySQLReverseCandidateError(checkScyllaMySQLReturnRuntime(ctx, pinned, *intent, candidate, account, writable, noRoles))
	}
	if mongoMarked {
		if marked {
			return errors.New("MySQL reverse candidate has conflicting handoff markers")
		}
		if intent == nil {
			return errors.New("MongoDB reverse MySQL candidate is fenced for offline staging without dedicated runtime authorization")
		}
		candidate := MySQLReverseCandidate{ServerUUID: uuid, Database: database}
		return sanitizeMySQLReverseCandidateError(checkMongoMySQLReverseRuntimeStartup(ctx, pinned, *intent, candidate, account, writable, noRoles))
	}
	if intent == nil && !marked {
		return nil
	}
	if intent == nil {
		return errors.New("marked MySQL reverse candidate requires dedicated runtime credentials and exact authorization hashes")
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	if !marked || !writable || !noRoles ||
		mysqlReverseCandidateIdentity(MySQLReverseCandidate{ServerUUID: uuid, Database: database}) != intent.CandidateIdentitySHA256 {
		return errors.New("MySQL reverse runtime candidate identity or startup fence does not match")
	}
	var receipt MySQLReverseHandoffReceipt
	found, err := readMySQLReverseJournalReceipt(ctx, pinned, mysqlReverseHandoffJournal, &receipt)
	if err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	if !found || !validMySQLReverseHandoffReceipt(receipt) || !receipt.RuntimeWriterAuthorized ||
		receipt.CandidateIdentitySHA256 != intent.CandidateIdentitySHA256 || receipt.RuntimeAccount != account {
		return errors.New("MySQL reverse runtime lacks an authorized handoff for its exact account")
	}
	receiptSHA, err := mysqlReverseReceiptSHA256(receipt)
	if err != nil {
		return err
	}
	if receiptSHA != intent.AuthorizationSHA256 {
		return errors.New("MySQL reverse runtime authorization receipt differs from the configured SHA-256")
	}
	err = checkMySQLReverseGrants(ctx, pinned, func(grant string) bool {
		return mysqlReverseRuntimeGrant(grant, database)
	})
	return sanitizeMySQLReverseCandidateError(err)
}

func mysqlReverseRuntimeGrant(grant, database string) bool {
	privileges, object, valid := mysqlReverseGrantParts(grant)
	if !valid {
		return false
	}
	if mysqlReverseCandidateSelectGrant(privileges, object, database) {
		return true
	}
	table, match := strings.CutPrefix(object, quoteMySQLReverseName(database)+".")
	if !match || !strings.HasPrefix(table, "`") || !strings.HasSuffix(table, "`") ||
		strings.EqualFold(table, quoteMySQLReverseName("mantis_execution_schema_history")) ||
		strings.EqualFold(table, quoteMySQLReverseName(mysqlReverseJournal)) || strings.EqualFold(table, quoteMySQLReverseName(mysqlReverseHandoffJournal)) ||
		strings.EqualFold(table, quoteMySQLReverseName(mongoMySQLReverseCandidateJournal)) ||
		strings.EqualFold(table, quoteMySQLReverseName(mongoMySQLReverseHandoffJournal)) {
		return false
	}
	for _, privilege := range strings.Split(privileges, ", ") {
		switch privilege {
		case "SELECT", "INSERT", "UPDATE", "DELETE":
		default:
			return false
		}
	}
	return true
}

func mysqlReverseCandidateSelectGrant(privileges, object, database string) bool {
	return privileges == "USAGE" && object == "*.*" ||
		strings.HasPrefix(object, quoteMySQLReverseName(database)+".") && mysqlReverseReadOnlyGrant(privileges, object)
}

func checkMongoMySQLReverseRuntimeStartup(ctx context.Context, conn *sql.Conn, intent MySQLReverseRuntimeIntent,
	candidate MySQLReverseCandidate, account string, writable, noRoles bool,
) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	if intent.ProcessRole != "worker" {
		return errors.New("MongoDB reverse MySQL runtime authorization requires -role worker")
	}
	if !writable || !noRoles || mysqlReverseCandidateIdentity(candidate) != intent.CandidateIdentitySHA256 {
		return errors.New("MongoDB reverse MySQL runtime candidate identity or startup fence does not match")
	}
	decision, found, err := readMongoMySQLReverseHandoffReceipt(ctx, conn)
	if err != nil {
		return err
	}
	if !found || !validMongoMySQLReverseHandoffReceipt(decision) || !decision.RuntimeWriterAuthorized ||
		decision.CandidateIdentitySHA256 != intent.CandidateIdentitySHA256 || decision.RuntimeAccount != account {
		return errors.New("MongoDB reverse MySQL runtime lacks an authorized handoff for its exact account")
	}
	if decision.Source.offlineFamily() {
		return errors.New("MongoDB native family MySQL candidate is fenced for offline staging")
	}
	digest, err := mysqlReverseReceiptSHA256(decision)
	if err != nil || digest != intent.AuthorizationSHA256 {
		return errors.New("MongoDB reverse MySQL runtime authorization receipt differs from the configured SHA-256")
	}
	stage, found, err := readMongoMySQLReverseCandidateReceipt(ctx, conn)
	if err != nil {
		return err
	}
	if !found || !mongoMySQLDecisionMatchesStage(decision, stage) {
		return errors.New("MongoDB reverse MySQL runtime handoff differs from the exact stage journal")
	}
	heartbeat, business := false, false
	err = checkMongoMySQLCandidateScope(ctx, conn, candidate, account, true, func(grant, privileges, object string) bool {
		if mongoMySQLCandidateGrant(grant, privileges, object, candidate.Database, false) {
			return true
		}
		prefix := quoteMySQLReverseName(candidate.Database) + "."
		switch object {
		case prefix + quoteMySQLReverseName("engine_instances"):
			parts := strings.Split(privileges, ", ")
			slices.Sort(parts)
			heartbeat = slices.Equal(parts, []string{"DELETE", "INSERT", "UPDATE"})
			return heartbeat
		case prefix + quoteMySQLReverseName("projects"):
			business = privileges == "UPDATE (name)" || privileges == "UPDATE (`name`)"
			return business
		default:
			return false
		}
	})
	if err != nil {
		return err
	}
	if !heartbeat || !business {
		return errors.New("MongoDB reverse MySQL runtime lacks the exact bounded heartbeat and project grants")
	}
	if stage.Source.Format >= 2 {
		steps, err := mysqlPlan()
		if err != nil {
			return err
		}
		audit, err := inspectMySQL(ctx, conn, steps)
		if err != nil {
			return err
		}
		if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
			return errors.New("MongoDB reverse MySQL runtime requires the complete initialized MySQL release catalog")
		}
	}
	nativeCatalog, err := inspectMongoMySQLReturnIssueCatalog(ctx, conn)
	if err != nil {
		return err
	}
	if err := matchMongoMySQLReturnIssueCatalog(nativeCatalog, stage.Source.Format); err != nil {
		return err
	}
	return nil
}
