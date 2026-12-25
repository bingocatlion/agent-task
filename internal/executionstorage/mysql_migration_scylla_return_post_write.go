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
	"slices"
	"strings"
	"time"
)

// ScyllaMySQLPostWriteAudit describes the durable state of a stopped, fenced
// candidate. A snapshot cannot reconstruct writes overwritten before the read
// or heartbeats deleted at normal Worker shutdown.
type ScyllaMySQLPostWriteAudit struct {
	Kind                         string                   `json:"kind"`
	Version                      int                      `json:"version"`
	Binding                      ScyllaMySQLReturnBinding `json:"binding"`
	AuthorizationSHA256          string                   `json:"authorizationSha256"`
	SourceBindingSHA256          string                   `json:"sourceBindingSha256"`
	NativeSnapshotSHA256         string                   `json:"nativeSnapshotSha256"`
	RunnerHistorySHA256          string                   `json:"runnerHistorySha256"`
	CandidateTypedSHA256         string                   `json:"candidateTypedSha256"`
	BaselineProjectName          *string                  `json:"baselineProjectName"`
	CandidateProjectName         *string                  `json:"candidateProjectName"`
	ProjectNameChanged           bool                     `json:"projectNameChanged"`
	ExpiredWorkerHeartbeats      int                      `json:"expiredWorkerHeartbeats"`
	ExpiredWorkerHeartbeatSHA256 string                   `json:"expiredWorkerHeartbeatSha256"`
	AuditSHA256                  string                   `json:"auditSha256"`
}

func AuditScyllaMySQLPostWrite(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent,
	authorization string, sources ScyllaMySQLReturnSource,
) (ScyllaMySQLPostWriteAudit, error) {
	report, err := auditScyllaMySQLPostWrite(ctx, db, intent, authorization, sources)
	return report, sanitizeMySQLReverseCandidateError(err)
}

func auditScyllaMySQLPostWrite(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent,
	authorization string, sources ScyllaMySQLReturnSource,
) (ScyllaMySQLPostWriteAudit, error) {
	var zero, report ScyllaMySQLPostWriteAudit
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if db == nil || sources == nil || !migrationDigestPattern.MatchString(authorization) {
		return zero, errors.New("ScyllaDB post-write audit requires the exact 056 authorization and all three fenced stores")
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer unlock()
	if err := checkScyllaMySQLFrozenReader(ctx, conn, intent); err != nil {
		return zero, err
	}
	if err := lockScyllaMySQLCandidateSnapshot(ctx, conn); err != nil {
		return zero, err
	}
	defer releaseScyllaMySQLCandidateSnapshot(conn)
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return zero, err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	receipt, stage, history, err := readScyllaMySQLPostWriteEvidence(ctx, tx, intent, authorization)
	if err != nil {
		return zero, err
	}
	proved := false
	err = sources(ctx, func(input ScyllaMySQLReverseCandidateInput, bindingSHA string, recheck func(context.Context) error) error {
		if proved || recheck == nil || input.Proof != stage.Source || input.NativeSnapshotSHA256 != receipt.NativeSnapshotSHA256 ||
			input.OriginalSQLSHA256 != stage.OriginalSQLSHA256 || input.ReportApprovalSHA256 != stage.ReportApprovalSHA256 ||
			!mysqlReverseServerUUID.MatchString(input.OriginalServerUUID) || input.OriginalServerUUID == intent.Stage.Candidate.ServerUUID ||
			mysqlReverseHash(input.OriginalServerUUID) != receipt.OriginalMySQLServerSHA256 || bindingSHA != receipt.SourceBindingSHA256 {
			return errors.New("ScyllaDB post-write audit requires both exact fenced sources and their original destination binding")
		}
		report, err = inspectScyllaMySQLPostWrite(ctx, tx, input.Rows, receipt, stage, history, authorization)
		if err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := checkScyllaMySQLFrozenReader(ctx, tx, intent); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		proved = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !proved {
		return zero, errors.New("ScyllaDB post-write audit did not read both exact original sources")
	}
	return report, nil
}

func checkScyllaMySQLFrozenReader(ctx context.Context, conn mysqlReverseQueries, intent ScyllaMySQLReturnIntent) error {
	return checkScyllaMySQLFrozenReaderScope(ctx, conn, intent, nil)
}

func checkScyllaMySQLFrozenReaderScope(ctx context.Context, conn mysqlReverseQueries, intent ScyllaMySQLReturnIntent,
	metadata func(string, string) bool,
) error {
	candidate := intent.Stage.Candidate
	var appliers, persisted bool
	if err := checkScyllaMySQLCandidateScope(ctx, conn, candidate, candidate.ReaderAccount, false,
		func(_ string, privileges, object string) bool {
			switch object {
			case "`performance_schema`.`replication_applier_status`":
				appliers = privileges == "SELECT"
				return appliers
			case "`performance_schema`.`persisted_variables`":
				persisted = privileges == "SELECT"
				return persisted
			default:
				return privileges == "FLUSH_TABLES" && object == "*.*" || metadata != nil && metadata(privileges, object)
			}
		}); err != nil {
		return err
	}
	if !appliers {
		return errors.New("ScyllaDB frozen candidate reader requires SELECT on performance_schema.replication_applier_status")
	}
	if !persisted {
		return errors.New("ScyllaDB frozen candidate reader requires SELECT on performance_schema.persisted_variables")
	}
	for _, account := range []string{candidate.WriterAccount, intent.OperatorAccount, intent.RuntimeAccount} {
		if err := checkMySQLReverseRuntimeAccountLocked(ctx, conn, account); err != nil {
			return err
		}
	}
	if err := checkDurableMySQLCutoverFence(ctx, conn); err != nil {
		return fmt.Errorf("ScyllaDB frozen candidate fence: %w", err)
	}
	return nil
}

func lockScyllaMySQLCandidateSnapshot(ctx context.Context, conn *sql.Conn) error {
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := conn.ExecContext(bounded, "FLUSH TABLES WITH READ LOCK"); err != nil {
		discardMySQLConnection(conn)
		return errors.New("ScyllaDB reverse operation could not pin the drained MySQL candidate under a global read lock")
	}
	return nil
}

func releaseScyllaMySQLCandidateSnapshot(conn *sql.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := conn.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
		discardMySQLConnection(conn)
	}
}

func readScyllaMySQLPostWriteEvidence(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReturnIntent, authorization string) (
	ScyllaMySQLReturnReceipt, ScyllaMySQLReverseCandidateReceipt, ScyllaMySQLReconciliationReceipt, error,
) {
	var receipt ScyllaMySQLReturnReceipt
	var stage ScyllaMySQLReverseCandidateReceipt
	var history ScyllaMySQLReconciliationReceipt
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReturnJournal); err != nil {
		return receipt, stage, history, err
	}
	receipt, found, err := readScyllaMySQLReturnReceipt(ctx, tx)
	digest, digestErr := mysqlReverseReceiptSHA256(receipt)
	if err != nil || !found || !validScyllaMySQLReturnReceipt(receipt) || !receipt.RuntimeWriterAuthorized ||
		receipt.Binding != intent.Binding() || digestErr != nil || digest != authorization {
		return receipt, stage, history, errors.New("ScyllaDB post-write audit requires the exact committed authorized 056 receipt")
	}
	if err := checkScyllaMySQLReverseCatalogForIntent(ctx, tx, intent.Stage); err != nil {
		return receipt, stage, history, err
	}
	stage, staged, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	if err != nil || !staged {
		return receipt, stage, history, errors.New("ScyllaDB post-write audit could not bind the immutable 053 stage")
	}
	history, _, reconciled, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
	if err != nil || !reconciled || !scyllaMySQLReturnMatchesHistory(receipt, stage, history) {
		return receipt, stage, history, errors.New("ScyllaDB post-write audit could not bind the immutable 055 reconciliation")
	}
	if err := checkScyllaMySQLCandidateRelations(ctx, tx, false, true, true, true, intent.Stage.Source.Format); err != nil {
		return receipt, stage, history, err
	}
	if err := verifyScyllaMySQLReconciliationHistory(ctx, tx, stage, history); err != nil {
		return receipt, stage, history, err
	}
	archive, count, err := digestScyllaMySQLArchive(ctx, tx)
	if err != nil || stage.NativeRows <= 0 || count != stage.NativeRows || archive != stage.Source.NativeEvidenceSHA256 {
		return receipt, stage, history, errors.New("ScyllaDB post-write audit native archive differs from the immutable stage")
	}
	return receipt, stage, history, nil
}

func inspectScyllaMySQLPostWrite(ctx context.Context, tx *sql.Tx, rows []MySQLReverseStageRow,
	receipt ScyllaMySQLReturnReceipt, stage ScyllaMySQLReverseCandidateReceipt, history ScyllaMySQLReconciliationReceipt, authorization string,
) (ScyllaMySQLPostWriteAudit, error) {
	var zero ScyllaMySQLPostWriteAudit
	project := stage.Source.ProjectID
	binding, err := stage.digestBinding()
	if err != nil {
		return zero, err
	}
	baseline := ScyllaMySQLReverseCandidateInput{Proof: stage.Source, NativeSnapshotSHA256: stage.NativeSnapshotSHA256,
		OriginalSQLSHA256: stage.OriginalSQLSHA256, ReportApprovalSHA256: stage.ReportApprovalSHA256, Rows: rows}
	typed, sourceCounts, _, err := baseline.bindRows()
	if err != nil || typed != stage.Source.SourceSHA256 || !maps.Equal(sourceCounts, stage.MySQLRows) {
		return zero, errors.New("ScyllaDB post-write audit could not reconstruct the exact authorized baseline")
	}
	before, err := scyllaMySQLPostWriteBaselineProjectName(rows, project)
	if err != nil {
		return zero, err
	}
	var after sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT CAST(name AS BINARY) FROM projects WHERE CAST(id AS BINARY) = CAST(? AS BINARY)",
		project).Scan(&after); err != nil {
		return zero, errors.New("ScyllaDB post-write audit could not read the exact authorized candidate project")
	}
	relations := scyllaMySQLReverseRelations(stage.Source.Format)
	current, candidateCounts, err := digestMySQLReverseBoundRows(ctx, tx, relations, binding)
	if err != nil {
		return zero, err
	}
	if !maps.Equal(candidateCounts, stage.MySQLRows) {
		return zero, errors.New("ScyllaDB post-write audit found added or missing committed business rows")
	}
	if before != after {
		i := slices.IndexFunc(relations, func(relation mysqlReverseRelation) bool { return relation.name == "projects" })
		if i < 0 || strings.Count(relations[i].selectRows, "CAST(`name` AS BINARY)") != 1 {
			return zero, errors.New("ScyllaDB post-write audit could not bind the project name column in the typed manifest")
		}
		// Restore the original name only in the read projection. Every
		// other row and field, including the project's JSON, stays in the
		// original typed digest with its original NULL/JSON distinctions.
		relations[i].selectRows = strings.Replace(relations[i].selectRows, "CAST(`name` AS BINARY)",
			"CASE WHEN CAST(`id` AS BINARY) = CAST(? AS BINARY) THEN CAST(? AS BINARY) ELSE CAST(`name` AS BINARY) END", 1)
		relations[i].selectArgs = []any{project, before}
		typed, _, err = digestMySQLReverseBoundRows(ctx, tx, relations, binding)
		if err != nil {
			return zero, err
		}
	} else {
		typed = current
	}
	if typed != stage.Source.SourceSHA256 {
		return zero, errors.New("ScyllaDB post-write audit found committed changes outside the authorized project name")
	}
	heartbeats, heartbeatDigest, err := digestScyllaMySQLStoppedWorkerHeartbeats(ctx, tx, authorization)
	if err != nil {
		return zero, err
	}
	report := ScyllaMySQLPostWriteAudit{Kind: "scylladb-mysql-post-write-audit", Version: 1, Binding: receipt.Binding,
		AuthorizationSHA256: authorization, SourceBindingSHA256: receipt.SourceBindingSHA256,
		NativeSnapshotSHA256: receipt.NativeSnapshotSHA256, RunnerHistorySHA256: history.RunnerHistorySHA256, CandidateTypedSHA256: current,
		ProjectNameChanged: before != after, ExpiredWorkerHeartbeats: heartbeats, ExpiredWorkerHeartbeatSHA256: heartbeatDigest}
	if before.Valid {
		report.BaselineProjectName = &before.String
	}
	if after.Valid {
		report.CandidateProjectName = &after.String
	}
	report.AuditSHA256, err = mysqlReverseReceiptSHA256(report)
	if err != nil {
		return zero, err
	}
	return report, nil
}

func scyllaMySQLPostWriteBaselineProjectName(rows []MySQLReverseStageRow, project string) (sql.NullString, error) {
	var before sql.NullString
	projectRows := 0
	for _, row := range rows {
		if row.Table != "projects" {
			continue
		}
		id, name := slices.Index(row.Columns, "id"), slices.Index(row.Columns, "name")
		if id < 0 || name < 0 || len(row.Columns) != len(row.Values) || row.Values[id] != project {
			return before, errors.New("ScyllaDB post-write audit found a project outside the exact baseline scope")
		}
		projectRows++
		before.String, before.Valid = row.Values[name].(string)
		if !before.Valid && row.Values[name] != nil {
			return before, errors.New("ScyllaDB post-write audit found an invalid original project name")
		}
	}
	if projectRows != 1 {
		return before, errors.New("ScyllaDB post-write audit requires exactly one original project row")
	}
	return before, nil
}

func digestScyllaMySQLStoppedWorkerHeartbeats(ctx context.Context, tx *sql.Tx, authorization string) (int, string, error) {
	var columns, primary string
	if err := tx.QueryRowContext(ctx, `SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY COLUMN_NAME)
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='engine_instances'`).Scan(&columns); err != nil ||
		columns != "control_url,heartbeat_at,instance_id,lease_until,role,workspace_host" {
		return 0, "", errors.New("ScyllaDB post-write audit found an unsupported heartbeat relation")
	}
	if err := tx.QueryRowContext(ctx, `SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX)
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='engine_instances'
		AND INDEX_NAME='PRIMARY' AND SUB_PART IS NULL`).Scan(&primary); err != nil || primary != "instance_id" {
		return 0, "", errors.New("ScyllaDB post-write audit found an unsupported heartbeat identity")
	}
	query, err := tx.QueryContext(ctx, `SELECT CAST(instance_id AS BINARY), CAST(role AS BINARY),
		CAST(control_url AS BINARY), CAST(workspace_host AS BINARY),
		DATE_FORMAT(heartbeat_at, '%Y-%m-%dT%H:%i:%s.%fZ'), DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%fZ'),
		lease_until <= UTC_TIMESTAMP(6)
		FROM engine_instances ORDER BY CAST(instance_id AS BINARY)`)
	if err != nil {
		return 0, "", err
	}
	defer query.Close()
	hash := sha256.New()
	records := json.NewEncoder(hash)
	if err := records.Encode([]string{"scylladb-mysql-post-write-heartbeats-v1", authorization}); err != nil {
		return 0, "", err
	}
	count := 0
	for query.Next() {
		var id, role, beatText, leaseText string
		var control, host *string
		var expired bool
		if err := query.Scan(&id, &role, &control, &host, &beatText, &leaseText, &expired); err != nil || !expired ||
			role != "worker" || !strings.HasPrefix(id, "worker-") || strings.TrimSpace(id) != id {
			return 0, "", errors.New("ScyllaDB post-write audit found a live or unsupported Worker heartbeat")
		}
		beat, beatErr := time.Parse(time.RFC3339Nano, beatText)
		lease, leaseErr := time.Parse(time.RFC3339Nano, leaseText)
		if beatErr != nil || leaseErr != nil || !lease.After(beat) || checkMySQLReverseStageText("engine_instances.instance_id", id) != nil {
			return 0, "", errors.New("ScyllaDB post-write audit found malformed Worker heartbeat timestamps or identity")
		}
		for _, value := range []*string{control, host} {
			if value != nil && checkMySQLReverseStageText("engine_instances", *value) != nil {
				return 0, "", errors.New("ScyllaDB post-write audit found malformed Worker heartbeat metadata")
			}
		}
		if err := records.Encode([]any{id, role, control, host, beatText, leaseText}); err != nil {
			return 0, "", err
		}
		count++
	}
	return count, hex.EncodeToString(hash.Sum(nil)), query.Err()
}
