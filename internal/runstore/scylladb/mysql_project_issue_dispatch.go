// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	mysqlIssueDispatchImportTable = "mantis_execution_mysql_issue_dispatch_imports"
	mysqlIssueDispatchAttemptKind = 1
	mysqlIssueDispatchTaskKind    = 2
)

type mysqlIssueDispatchArchiveKey struct {
	issue, entry string
	kind         int
}

type mysqlIssueDispatchArchiveRow struct {
	key     mysqlIssueDispatchArchiveKey
	project string
	payload []byte
}

func decodeMySQLScyllaIssueAttempt(payload []byte) (executionstorage.MySQLIssueDispatchAttempt, error) {
	var out executionstorage.MySQLIssueDispatchAttempt
	var raw []byte
	if err := mySQLTuple(payload, &out, &raw); err != nil || !sameMySQLScyllaJSON(out.Reservation, raw) ||
		out.TaskID == "" || out.IssueID == "" || out.ProjectID == "" || out.WorkflowID == "" ||
		out.Generation < 0 || out.IssueSequence < 0 {
		return executionstorage.MySQLIssueDispatchAttempt{}, errMySQLRunImportInvalid
	}
	out.Reservation = raw
	return out, nil
}

func decodeMySQLScyllaIssueTask(payload []byte) (executionstorage.MySQLIssueDispatchTask, error) {
	var out executionstorage.MySQLIssueDispatchTask
	var raw []byte
	if err := mySQLTuple(payload, &out, &raw); err != nil || !sameMySQLScyllaJSON(out.Payload, raw) || out.ID == "" || out.IssueID == "" {
		return executionstorage.MySQLIssueDispatchTask{}, errMySQLRunImportInvalid
	}
	out.Payload = raw
	return out, nil
}

func projectMySQLScyllaIssueDispatchLedger(project string, counts executionstorage.MySQLMongoProjectCounts,
	proof []executionstorage.MySQLMongoProofRow,
) ([]mysqlIssueDispatchArchiveRow, error) {
	rows := make([]mysqlIssueDispatchArchiveRow, 0)
	seen := make(map[mysqlIssueDispatchArchiveKey]bool)
	attempts := make(map[string]executionstorage.MySQLIssueDispatchAttempt)
	var attempted, tasks int
	for _, proofRow := range proof {
		row := mysqlIssueDispatchArchiveRow{project: project, payload: proofRow.Encoded}
		switch proofRow.Kind {
		case "issue_dispatch_attempt":
			attempt, err := decodeMySQLScyllaIssueAttempt(proofRow.Encoded)
			id := strconv.Itoa(len(attempt.TaskID)) + ":" + attempt.TaskID + ":" + strconv.FormatInt(attempt.Generation, 10)
			if err != nil || attempt.ProjectID != project || id != proofRow.ID {
				return nil, errMySQLRunImportInvalid
			}
			previous, found := attempts[attempt.TaskID]
			if found && previous.Generation >= attempt.Generation {
				return nil, errMySQLRunImportInvalid
			}
			attempts[attempt.TaskID] = attempt
			row.key = mysqlIssueDispatchArchiveKey{issue: attempt.IssueID, entry: id, kind: mysqlIssueDispatchAttemptKind}
			attempted++
		case "issue_dispatch_task":
			task, err := decodeMySQLScyllaIssueTask(proofRow.Encoded)
			attempt, exists := attempts[task.ID]
			var state domain.Task
			if err != nil || !exists || proofRow.ID != task.ID || json.Unmarshal(task.Payload, &state) != nil ||
				state.ID != task.ID || state.IssueID != task.IssueID || state.RunID != task.RunID || state.Status != task.Status ||
				attempt.IssueID != task.IssueID || attempt.RunID != task.RunID || state.WorkflowID != attempt.WorkflowID ||
				state.DispatchGeneration != attempt.Generation {
				return nil, errMySQLRunImportInvalid
			}
			row.key = mysqlIssueDispatchArchiveKey{issue: task.IssueID, entry: task.ID, kind: mysqlIssueDispatchTaskKind}
			tasks++
		default:
			continue
		}
		if seen[row.key] {
			return nil, errMySQLRunImportInvalid
		}
		seen[row.key] = true
		rows = append(rows, row)
	}
	if attempted != counts.IssueDispatchAttempts || tasks != counts.IssueDispatchTasks {
		return nil, errMySQLRunImportInvalid
	}
	return rows, nil
}

func (target *mySQLScyllaTarget) mysqlIssueDispatchTableID(ctx context.Context) (gocql.UUID, bool, error) {
	var id gocql.UUID
	err := target.admin.QueryWithContext(ctx, "SELECT id FROM system_schema.tables WHERE keyspace_name=? AND table_name=?",
		target.candidate.Administrator.Keyspace, mysqlIssueDispatchImportTable).Scan(&id)
	if errors.Is(err, gocql.ErrNotFound) {
		return id, false, nil
	}
	if err != nil || id == (gocql.UUID{}) {
		return id, false, errors.New("could not identify the ScyllaDB imported Issue ledger")
	}
	return id, true, nil
}

func (target *mySQLScyllaTarget) writeMySQLIssueDispatchLedger(ctx context.Context, source executionstorage.MySQLMongoProjectSnapshot,
	intent MySQLScyllaProjectMigration,
) error {
	if source.Plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion {
		return nil
	}
	audit, err := AuditCatalog(ctx, target.runs.session, target.candidate.Administrator.Keyspace)
	if err != nil || audit.Version != audit.TargetVersion || audit.Version < catalogMySQLIssueDispatchVersion {
		return errors.New("ScyllaDB Issue dispatch staging requires the audited v26 execution catalog")
	}
	rows, err := projectMySQLScyllaIssueDispatchLedger(intent.ProjectID, source.Plan.Counts, source.ProofRows)
	if err != nil {
		return err
	}
	table := qualifiedTable(target.candidate.Administrator.Keyspace, mysqlIssueDispatchImportTable)
	query := "INSERT INTO " + table + " (issue_id,kind,entry_id,project_id,payload) VALUES (?,?,?,?,?) IF NOT EXISTS"
	for _, row := range rows {
		key := row.key
		if err := target.insertExact(ctx, query, func(ctx context.Context) (bool, error) {
			var project string
			var payload []byte
			err := target.runs.query(ctx, "SELECT project_id,payload FROM "+table+" WHERE issue_id=? AND kind=? AND entry_id=?",
				key.issue, key.kind, key.entry).Consistency(gocql.LocalSerial).Scan(&project, &payload)
			return err == nil && row.project == project && bytes.Equal(row.payload, payload), err
		}, key.issue, key.kind, key.entry, row.project, row.payload); err != nil {
			return err
		}
	}
	return nil
}

func (target *mySQLScyllaTarget) verifyMySQLIssueDispatchLedger(ctx context.Context, receipt MySQLScyllaProjectReceipt,
	proof []executionstorage.MySQLMongoProofRow,
) (string, error) {
	expected, err := projectMySQLScyllaIssueDispatchLedger(receipt.ProjectID, receipt.Counts, proof)
	if err != nil {
		return "", err
	}
	id, exists, err := target.mysqlIssueDispatchTableID(ctx)
	if err != nil {
		return "", err
	}
	v2 := receipt.Version == executionstorage.MySQLMongoIssueDispatchExportVersion
	if v2 != (len(expected) != 0) || v2 && !exists {
		return "", errMySQLRunImportInvalid
	}
	if !exists {
		return "", nil
	}
	byKey := make(map[mysqlIssueDispatchArchiveKey]mysqlIssueDispatchArchiveRow, len(expected))
	for _, row := range expected {
		byKey[row.key] = row
	}
	table := qualifiedTable(target.candidate.Administrator.Keyspace, mysqlIssueDispatchImportTable)
	query := "SELECT issue_id,kind,entry_id,project_id,payload FROM " + table + " LIMIT ?"
	iter := target.runs.query(ctx, query, len(expected)+1).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	for {
		var row mysqlIssueDispatchArchiveRow
		if !iter.Scan(&row.key.issue, &row.key.kind, &row.key.entry, &row.project, &row.payload) {
			break
		}
		want, found := byKey[row.key]
		if !found || want.project != row.project || !bytes.Equal(want.payload, row.payload) {
			return "", errors.Join(errors.New("ScyllaDB native Issue dispatch ledger differs from the exact source proof"), iter.Close())
		}
		delete(byKey, row.key)
	}
	if err := iter.Close(); err != nil || len(byKey) != 0 {
		return "", errors.New("ScyllaDB native Issue dispatch ledger is incomplete")
	}
	if !v2 {
		return "", nil
	}
	sum := sha256.New()
	encoder := json.NewEncoder(sum)
	if err := encoder.Encode([]any{"mysql-scylladb-issue-dispatch-v2", id.String(), receipt.SourceSHA256}); err != nil {
		return "", err
	}
	for _, row := range expected {
		if err := encoder.Encode([]any{row.key.issue, row.key.kind, row.key.entry, row.project, row.payload}); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

func requireMySQLIssueDispatchPublication(ctx context.Context, session *gocql.Session, publicationTable, project string) error {
	var batch gocql.UUID
	var digest, identity string
	var raw []byte
	query := "SELECT batch_id,source_sha256,source_identity_sha256,receipt FROM " + publicationTable + " WHERE project_id=?"
	err := session.QueryWithContext(ctx, query, project).Consistency(gocql.LocalSerial).Scan(&batch, &digest, &identity, &raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return errMySQLRunImportPending
	}
	var staged MySQLScyllaProjectReceipt
	if err != nil || len(raw) > maxRunGraphBytes || json.Unmarshal(raw, &staged) != nil ||
		staged.Kind != mySQLScyllaStageKind || staged.Version != executionstorage.MySQLMongoIssueDispatchExportVersion ||
		staged.ProjectID != project || staged.CompletedAt.IsZero() || staged.TargetWriteAuthorized ||
		staged.MySQLScyllaProjectMigration.Validate() != nil || batch != staged.batchUUID() ||
		staged.SourceSHA256 != digest || staged.SourceIdentitySHA256 != identity ||
		!validMySQLHistorySHA256(staged.NativeIssueDispatchSHA256) || staged.Counts.IssueDispatchAttempts <= 0 {
		return errMySQLRunImportInvalid
	}
	return nil
}
