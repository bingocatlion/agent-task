// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

func checkScyllaMySQLCandidateFence(ctx context.Context, q mysqlReverseQueries, intent ScyllaMySQLReverseCandidateIntent, staging, writing bool) error {
	return checkScyllaMySQLCandidateStageFence(ctx, q, intent.Candidate, staging, writing, false, intent.Source.Format)
}

func checkScyllaMySQLCandidateStageFence(ctx context.Context, q mysqlReverseQueries, candidate MySQLReverseCandidate,
	staging, writing, reconciling bool, format int,
) error {
	checkpointGrants := false
	if staging && reconciling {
		if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`, scyllaCheckpointLedger).Scan(&checkpointGrants); err != nil {
			return err
		}
	}
	account := candidate.ReaderAccount
	if staging {
		account = candidate.WriterAccount
	}
	return checkScyllaMySQLCandidateScope(ctx, q, candidate, account, writing, func(grant, privileges, object string) bool {
		database := quoteMySQLReverseName(candidate.Database)
		if strings.HasPrefix(object, database+".") {
			if staging && reconciling {
				switch strings.TrimPrefix(object, database+".") {
				case "`" + ScyllaCheckpointHistory + "`", "`" + ScyllaCheckpointChunks + "`", "`" + ScyllaCheckpointCurrent + "`":
					return checkpointGrants && (privileges == "INSERT" || privileges == "SELECT, INSERT")
				case "`runners`", "`runner_tasks`", "`runner_task_events`", "`" + scyllaMySQLReconciliationJournal + "`":
					return privileges == "SELECT" || privileges == "INSERT" || privileges == "SELECT, INSERT"
				}
			}
			if object == database+"."+quoteMySQLReverseName(scyllaMySQLReverseNativeTable) && staging {
				return privileges == "SELECT" || mysqlReverseCandidateInsertGrant(privileges)
			}
			if staging && scyllaMySQLReverseWithIssueDispatch(format) && object == database+"."+quoteMySQLReverseName(reverseIssueDispatchManifestRelation.name) {
				return privileges == "SELECT" || mysqlReverseCandidateInsertGrant(privileges)
			}
			if staging && IsScyllaMySQLReverseReportFormat(format) {
				for _, relation := range mysqlMongoOriginalDeliveryManifest {
					if object == database+"."+quoteMySQLReverseName(relation.name) {
						return privileges == "SELECT" || mysqlReverseCandidateInsertGrant(privileges)
					}
				}
			}
			if staging && format == ScyllaMySQLReverseInsightFormat {
				for _, relation := range scyllaMySQLReverseInsightManifest {
					if object == database+"."+quoteMySQLReverseName(relation.name) {
						return privileges == "SELECT" || mysqlReverseCandidateInsertGrant(privileges)
					}
				}
			}
			return mysqlReverseCandidateJournalGrant(grant, candidate.Database, scyllaMySQLReverseJournal, staging)
		}
		return false
	})
}

func checkScyllaMySQLCandidateScope(ctx context.Context, q mysqlReverseQueries, candidate MySQLReverseCandidate,
	account string, writing bool, allowed func(grant, privileges, object string) bool,
) error {
	if err := checkMySQLReverseCandidateMaintenance(ctx, q, candidate, account, writing); err != nil {
		return err
	}
	var schemas, tables bool
	database := quoteMySQLReverseName(candidate.Database)
	if err := checkMySQLReverseGrants(ctx, q, func(grant string) bool {
		privileges, object, ok := mysqlReverseGrantParts(grant)
		if !ok {
			return false
		}
		if privileges == "SHOW DATABASES" && object == "*.*" {
			schemas = true
			return true
		}
		if privileges == "SELECT" && object == database+".*" {
			tables = true
			return true
		}
		// Reuse the exact inventory grant rules for mysql.user and
		// performance_schema. No other cross-schema grant is accepted.
		return allowed(grant, privileges, object) || mongoMySQLCandidateGrant(grant, privileges, object, candidate.Database, false)
	}); err != nil {
		return err
	}
	if !schemas || !tables {
		return errors.New("ScyllaDB reverse MySQL candidate requires complete schema and table inventory visibility")
	}
	return checkScyllaMySQLCandidateIsolation(ctx, q)
}

func checkScyllaMySQLCandidateIsolation(ctx context.Context, q mysqlReverseQueries) error {
	var isolated, foreignMarker bool
	if err := q.QueryRowContext(ctx, `SELECT NOT EXISTS (SELECT 1 FROM information_schema.SCHEMATA
		WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys') AND SCHEMA_NAME <> DATABASE()),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (?, ?, ?, ?, ?, ?, ?))`,
		mysqlReverseJournal, mysqlReverseHandoffJournal, mongoMySQLReverseCandidateJournal, mongoMySQLReverseHandoffJournal,
		mysqlMongoHandoffSourceTable, mongoMySQLReturnIssueSchemaTable, mongoMySQLReturnIssueEvidenceTable).Scan(&isolated, &foreignMarker); err != nil {
		return err
	}
	if !isolated || foreignMarker {
		return errors.New("ScyllaDB reverse MySQL candidate requires a dedicated database without foreign migration markers")
	}
	return nil
}

func checkScyllaMySQLCandidateClosure(ctx context.Context, tx *sql.Tx, initial bool) error {
	return checkScyllaMySQLCandidateRelations(ctx, tx, initial, false, false, false, 0)
}

func checkScyllaMySQLCandidateRelations(ctx context.Context, tx *sql.Tx, initial, reconciled, allowReturn, inspectStoppedWorker bool, format int) error {
	return checkScyllaMySQLCandidateInventory(ctx, tx, initial, reconciled, allowReturn, inspectStoppedWorker, format, false)
}

func checkScyllaMySQLCandidateInventory(ctx context.Context, tx *sql.Tx, initial, reconciled, allowReturn, inspectStoppedWorker bool, format int, checkpoints bool, additionalRelations ...string) error {
	var sideEffects bool
	if err := tx.QueryRowContext(ctx, `SELECT
		EXISTS (SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA=DATABASE()) OR
		EXISTS (SELECT 1 FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA=DATABASE()) OR
		EXISTS (SELECT 1 FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA=DATABASE()) OR
		EXISTS (SELECT 1 FROM information_schema.EVENTS WHERE EVENT_SCHEMA=DATABASE())`).Scan(&sideEffects); err != nil {
		return err
	}
	if sideEffects {
		return errors.New("ScyllaDB reverse MySQL candidate contains foreign keys, triggers, routines or events")
	}
	rows, err := tx.QueryContext(ctx, `SELECT TABLE_NAME,TABLE_TYPE,ENGINE FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME`)
	if err != nil {
		return err
	}
	defer rows.Close()
	allowed := map[string]bool{"mantis_execution_schema_history": true, scyllaMySQLReverseCatalogLedger: true}
	if scyllaMySQLReverseUsesNativeIssueCatalog(format) {
		allowed[scyllaMySQLReturnIssueSchemaTable] = true
	}
	if !initial {
		allowed[scyllaMySQLReverseJournal], allowed[scyllaMySQLReverseNativeTable] = true, true
		allowed[scyllaMySQLRunnerHistoryLedger] = true
		if !allowReturn {
			allowed[scyllaCheckpointLedger] = true
		}
		for _, relation := range reverseManifestRelations {
			allowed[relation.name] = true
		}
		if scyllaMySQLReverseWithIssueDispatch(format) {
			allowed[reverseIssueDispatchManifestRelation.name] = true
		}
		if IsScyllaMySQLReverseReportFormat(format) {
			for _, relation := range mysqlMongoOriginalDeliveryManifest {
				allowed[relation.name] = true
			}
		}
		if format == ScyllaMySQLReverseInsightFormat {
			for _, relation := range scyllaMySQLReverseInsightManifest {
				allowed[relation.name] = true
			}
		}
	}
	if reconciled {
		allowed[scyllaMySQLReconciliationJournal] = true
		// Only a complete v2 receipt may own non-empty history. The candidate
		// reader verifies its catalog and the full row digest in this transaction.
		if checkpoints && !allowReturn {
			// These append-only records are never admitted by the 056 inventory.
			for _, name := range additionalRelations {
				allowed[name] = true
			}
			for _, r := range scyllaCheckpointRelations {
				allowed[r.name] = true
			}
		}
		if inspectStoppedWorker {
			allowed["engine_instances"] = true
		}
		if allowReturn {
			allowed[scyllaMySQLReturnJournal] = true
		}
		for _, relation := range scyllaMySQLRunnerHistoryManifest {
			allowed[relation.name] = true
		}
	}
	var empty []string
	for rows.Next() {
		var name, kind string
		var engine sql.NullString
		if err := rows.Scan(&name, &kind, &engine); err != nil {
			return err
		}
		if kind != "BASE TABLE" || engine.String != "InnoDB" {
			return errors.New("ScyllaDB reverse MySQL candidate contains a non-InnoDB relation or view")
		}
		if !allowed[name] {
			empty = append(empty, name)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	for _, name := range empty {
		var data bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+quoteMySQLReverseName(name)+")").Scan(&data); err != nil {
			return err
		}
		if data {
			return fmt.Errorf("ScyllaDB reverse MySQL candidate has unexpected existing data in %s", name)
		}
	}
	return nil
}
