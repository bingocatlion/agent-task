// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
)

// MySQLDispatchMigrationAudit is an identity audit for a selected source project.
// It contains no inputs, credentials, workflow definitions, or import payloads.
type MySQLDispatchMigrationAudit struct {
	Kind       string                  `json:"kind"`
	Version    int                     `json:"version"`
	ProjectID  string                  `json:"projectId"`
	Dispatches []MySQLDispatchAuditKey `json:"dispatches"`
}

type MySQLDispatchAuditKey struct {
	Key         string                 `json:"key"`
	Fingerprint string                 `json:"fingerprint"`
	RunID       string                 `json:"runId"`
	Disposition string                 `json:"disposition"`
	Run         *MySQLDispatchAuditRun `json:"run,omitempty"`
}

type MySQLDispatchAuditRun struct {
	WorkflowID        string `json:"workflowId"`
	ResponsibleUserID int64  `json:"responsibleUserId,string"`
	Status            string `json:"status"`
}

var (
	mysqlDispatchAuditKey         = regexp.MustCompile(`^[a-z0-9_-]{1,128}$`)
	mysqlDispatchAuditFingerprint = regexp.MustCompile(`^[0-9a-f]{64}$`)
	mysqlDispatchAuditTables      = []string{"projects", "run_dispatch_keys", "runs", "issues", "users", "run_nodes", "runner_tasks"}
)

// AuditMySQLDispatchMigration reads the dispatch registry and its source gates
// in one read-only transaction. The operator must separately fence writers for
// a cutover. This first format covers independent top-level keyed executions.
func AuditMySQLDispatchMigration(ctx context.Context, db *sql.DB, projectID string) (MySQLDispatchMigrationAudit, error) {
	tx, err := beginMySQLMigrationSnapshot(ctx, db, projectID)
	if err != nil {
		return MySQLDispatchMigrationAudit{}, err
	}
	defer tx.Rollback()
	dispatches, err := readMySQLDispatchAuditKeys(ctx, tx, projectID)
	if err != nil {
		return MySQLDispatchMigrationAudit{}, err
	}
	if err := commitMySQLMigrationSnapshot(ctx, tx, mysqlDispatchAuditTables); err != nil {
		return MySQLDispatchMigrationAudit{}, err
	}
	return MySQLDispatchMigrationAudit{
		Kind: "mysql-dispatch-migration-audit", Version: 1, ProjectID: projectID, Dispatches: dispatches,
	}, nil
}

type mysqlMigrationSnapshotConnection interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

func beginMySQLMigrationSnapshot(ctx context.Context, db mysqlMigrationSnapshotConnection, projectID string) (*sql.Tx, error) {
	if projectID == "" || strings.TrimSpace(projectID) != projectID {
		return nil, errors.New("one exact source project ID is required")
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("open read-only MySQL migration snapshot: %w", err)
	}
	var matchedID string
	err = tx.QueryRowContext(ctx, `SELECT id FROM projects WHERE id = ?`, projectID).Scan(&matchedID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && matchedID != projectID {
		_ = tx.Rollback()
		return nil, errors.New("exact source project ID not found")
	}
	if err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("read MySQL migration project: %w", err)
	}
	return tx, nil
}

func commitMySQLMigrationSnapshot(ctx context.Context, tx *sql.Tx, tables []string) error {
	// The data queries hold metadata locks on their tables through commit. Verify
	// their engines before accepting the snapshot, including empty project results.
	args := make([]any, len(tables))
	for i, table := range tables {
		args[i] = table
	}
	var transactionalTables int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'
		AND TABLE_NAME IN (`+strings.TrimSuffix(strings.Repeat("?,", len(tables)), ",")+`)`, args...).Scan(&transactionalTables)
	if err != nil {
		return fmt.Errorf("check MySQL migration snapshot tables: %w", err)
	}
	if transactionalTables != len(tables) {
		return fmt.Errorf("MySQL migration requires %d InnoDB source tables", len(tables))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("close read-only MySQL migration snapshot: %w", err)
	}
	return nil
}

// Keep all joins and comparisons in the source snapshot. The client receives
// only whitelisted metadata. The application compares fingerprints verbatim.
const mysqlDispatchAuditKeysSQL = `
SELECT d.project_id, d.dispatch_key, d.fingerprint, d.run_id,
       COALESCE(r.id, ''), COALESCE(r.workflow_id, ''), COALESCE(r.status, ''),
       COALESCE(r.kind, ''), COALESCE(r.admission_state, ''),
       COALESCE(r.quota_project_id, ''), COALESCE(r.quota_parent_run_id, ''),
       COALESCE(i.id, ''),
       COALESCE(NULLIF(i.project_id, ''), NULLIF(JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.projectId')), 'null'), ''),
       JSON_OBJECT(
         'projectId', JSON_EXTRACT(r.execution_context, '$.projectId'),
         'issueId', JSON_EXTRACT(r.execution_context, '$.issueId'),
         'responsibleUserId', JSON_EXTRACT(r.execution_context, '$.responsibleUserId'),
         'parentRunId', JSON_EXTRACT(r.execution_context, '$.parentRunId'),
         'workspaceRunId', JSON_EXTRACT(r.execution_context, '$.workspaceRunId'),
         'snapshotWorkflowId', JSON_EXTRACT(r.snapshot, '$.id'),
         'snapshotProjectId', JSON_EXTRACT(r.snapshot, '$.projectId')
       ),
       u.id IS NOT NULL,
       r.lease_until IS NOT NULL OR COALESCE(r.owner_instance_id, '') <> '',
       EXISTS (SELECT 1 FROM run_dispatch_keys AS other
         WHERE d.run_id <> '' AND other.run_id = d.run_id
         AND (other.project_id <> d.project_id OR other.dispatch_key <> d.dispatch_key)),
       EXISTS (SELECT 1 FROM run_nodes AS n
         WHERE d.run_id <> '' AND n.run_id = d.run_id
         AND (r.id IS NULL OR n.status IN ('running', 'pending_input')
           OR NOT (n.status <=> JSON_UNQUOTE(JSON_EXTRACT(n.payload, '$.status'))))),
       EXISTS (SELECT 1 FROM runner_tasks AS t
         WHERE d.run_id <> '' AND JSON_UNQUOTE(JSON_EXTRACT(t.payload, '$.runId')) = d.run_id
         AND (t.status IN (?, ?, ?) OR (t.status = ? AND JSON_UNQUOTE(JSON_EXTRACT(t.payload, '$.error')) = ?))),
       EXISTS (SELECT 1 FROM runs AS child
         WHERE d.run_id <> '' AND (child.quota_parent_run_id = d.run_id
           OR JSON_UNQUOTE(JSON_EXTRACT(child.execution_context, '$.parentRunId')) = d.run_id))
         OR EXISTS (SELECT 1 FROM run_nodes AS n
         WHERE d.run_id <> '' AND n.run_id = d.run_id
           AND COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(n.payload, '$.childRunId')), 'null'), '') <> '')
FROM run_dispatch_keys AS d
LEFT JOIN runs AS r ON d.run_id <> '' AND r.id = d.run_id
LEFT JOIN issues AS i ON i.id = NULLIF(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.issueId')), 'null'), '')
LEFT JOIN users AS u ON u.id = CAST(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.responsibleUserId')) AS SIGNED)
WHERE d.project_id = ?
ORDER BY CAST(d.dispatch_key AS BINARY)`

type mysqlDispatchAuditSource struct {
	projectID, runID, kind, admission, quotaProject, quotaParent, issueID, issueProject string
	actorExists, hasLease, sharedRun, unsafeNode, runnerWork, hasChild                  bool
}

type mysqlDispatchAuditMetadata struct {
	ProjectID          string `json:"projectId"`
	IssueID            string `json:"issueId"`
	ResponsibleUserID  int64  `json:"responsibleUserId"`
	ParentRunID        string `json:"parentRunId"`
	WorkspaceRunID     string `json:"workspaceRunId"`
	SnapshotWorkflowID string `json:"snapshotWorkflowId"`
	SnapshotProjectID  string `json:"snapshotProjectId"`
}

func readMySQLDispatchAuditKeys(ctx context.Context, tx *sql.Tx, projectID string) ([]MySQLDispatchAuditKey, error) {
	return readMySQLMigrationDispatchKeys(ctx, tx, projectID, false)
}

func readMySQLMigrationDispatchKeys(ctx context.Context, tx *sql.Tx, projectID string, verifyFamilies bool) ([]MySQLDispatchAuditKey, error) {
	rows, err := tx.QueryContext(ctx, mysqlDispatchAuditKeysSQL, domain.RunnerTaskQueued, domain.RunnerTaskLeased,
		domain.RunnerTaskRunning, domain.RunnerTaskFailed, runnertaskstore.LeaseExpiredFailure, projectID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL dispatch audit associations: %w", err)
	}
	defer rows.Close()
	dispatches := make([]MySQLDispatchAuditKey, 0)
	for rows.Next() {
		var key MySQLDispatchAuditKey
		var run MySQLDispatchAuditRun
		var source mysqlDispatchAuditSource
		var metadata []byte
		if err := rows.Scan(&source.projectID, &key.Key, &key.Fingerprint, &key.RunID, &source.runID, &run.WorkflowID,
			&run.Status, &source.kind, &source.admission, &source.quotaProject, &source.quotaParent, &source.issueID,
			&source.issueProject, &metadata, &source.actorExists, &source.hasLease, &source.sharedRun, &source.unsafeNode,
			&source.runnerWork, &source.hasChild); err != nil {
			return nil, fmt.Errorf("read MySQL dispatch audit row %d: %w", len(dispatches)+1, err)
		}
		if len(dispatches) != 0 && dispatches[len(dispatches)-1].Key == key.Key {
			return nil, errors.New("MySQL dispatch audit found a duplicate project dispatch key")
		}
		if err := classifyMySQLDispatchAuditKey(projectID, &key, run, source, metadata, verifyFamilies); err != nil {
			return nil, fmt.Errorf("audit MySQL dispatch row %d: %w", len(dispatches)+1, err)
		}
		dispatches = append(dispatches, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read MySQL dispatch audit associations: %w", err)
	}
	return dispatches, nil
}

func classifyMySQLDispatchAuditKey(projectID string, key *MySQLDispatchAuditKey, run MySQLDispatchAuditRun, source mysqlDispatchAuditSource, raw []byte, verifyFamilies bool) error {
	switch {
	case source.projectID != projectID || !mysqlDispatchAuditKey.MatchString(key.Key):
		return errors.New("invalid project scope or dispatch key")
	case source.sharedRun:
		return errors.New("run ID is associated with multiple dispatch keys")
	case key.RunID == "" && key.Fingerprint == "":
		key.Disposition = "sealed"
		return nil
	case key.RunID == "" || strings.TrimSpace(key.RunID) != key.RunID || !mysqlDispatchAuditFingerprint.MatchString(key.Fingerprint):
		return errors.New("invalid stored run ID or fingerprint")
	case source.unsafeNode || source.runnerWork:
		return errors.New("active or inconsistent node or Runner work remains")
	case source.quotaParent != "" || source.hasChild && (!verifyFamilies || source.runID == ""):
		return errors.New("dispatch refers to a child execution outside this audit format")
	case source.runID == "":
		key.Disposition = "deleted"
		return nil
	case source.runID != key.RunID:
		return errors.New("dispatch run ID does not exactly match its source row")
	case !domain.TerminalRunStatus(run.Status) || source.hasLease:
		return errors.New("dispatch requires terminal status and a cleared execution lease")
	case source.admission != "" && source.admission != "released" && source.admission != "unstarted":
		return errors.New("dispatch still has unreleased execution admission")
	}
	var metadata mysqlDispatchAuditMetadata
	if err := json.Unmarshal(raw, &metadata); err != nil {
		return fmt.Errorf("invalid persisted run references: %w", err)
	}
	if source.kind == domain.RunKindWorkspace || metadata.ParentRunID != "" || metadata.WorkspaceRunID != "" {
		return errors.New("dispatch refers to a workspace or parent outside this audit format")
	}
	if metadata.IssueID != "" && (metadata.IssueID != source.issueID || source.issueProject != projectID) {
		return errors.New("linked issue is missing or belongs to another project")
	}
	if (metadata.ProjectID == "" && metadata.IssueID == "") ||
		(metadata.ProjectID != "" && metadata.ProjectID != projectID) ||
		(source.quotaProject != "" && source.quotaProject != projectID) ||
		(metadata.SnapshotProjectID != "" && metadata.SnapshotProjectID != projectID) {
		return errors.New("run or frozen workflow has inconsistent project scope")
	}
	if run.WorkflowID == "" || metadata.SnapshotWorkflowID != run.WorkflowID ||
		metadata.ResponsibleUserID <= 0 || !source.actorExists {
		return errors.New("run has missing or inconsistent workflow or responsible account identity")
	}
	run.ResponsibleUserID = metadata.ResponsibleUserID
	key.Disposition = "present"
	key.Run = &run
	return nil
}
