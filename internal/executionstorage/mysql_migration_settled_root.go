// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
)

// MySQLSettledMigrationRoot is a callback-scoped, in-process staging input for
// an explicitly sanitized source. It is intentionally absent from public
// evidence commands. Its raw values are not JSON export records.
type MySQLSettledMigrationRoot struct {
	Project           MySQLMigrationProjectEvidence   `json:"-"`
	Dispatch          MySQLDispatchAuditKey           `json:"-"`
	DispatchCreatedAt time.Time                       `json:"-"`
	FrozenWorkflow    MySQLMigrationDispatchSnapshot  `json:"-"`
	Workflow          MySQLMigrationWorkflowEvidence  `json:"-"`
	Run               MySQLMigrationRootRun           `json:"-"`
	Nodes             []MySQLMigrationRootNode        `json:"-"`
	Events            []MySQLMigrationRootEvent       `json:"-"`
	LogCount          int                             `json:"-"`
	Telemetry         []MySQLMigrationRootObservation `json:"-"`
	Artifacts         []MySQLMigrationRootArtifact    `json:"-"`
	tx                *sql.Tx
	sourceRunID       string
	sourceProjectID   string
	originalRun       MySQLDispatchAuditRun
	sourceGraphDigest string
	sourceLogSequence sql.NullInt64
	artifactProofs    map[string]MySQLMigrationArtifact
	family            *mysqlMigrationFamilyMember
	issueDispatchTask issueDispatchMigrationTask
}

var mysqlSettledMigrationTables = slices.Concat(mysqlDispatchAuditTables, []string{
	"project_members", "workflows", "generic_templates", "definition_revisions", "run_events", "run_telemetry",
	"run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks", "run_logs", "run_evals", "run_previews",
	"run_workspace_checkpoints", "run_workspace_checkpoint_chunks", "runners",
})

// WithMySQLSettledMigrationRoot hands one verified root to an in-process
// consumer under a single consistent snapshot. The consumer can stage changes
// in its own transaction and must delay their commit until this call succeeds.
// Isolating writers before cutover remains an operator responsibility.
func WithMySQLSettledMigrationRoot(ctx context.Context, db *sql.DB, projectID, dispatchKey string, consume func(*MySQLSettledMigrationRoot) error) error {
	if !mysqlDispatchAuditKey.MatchString(dispatchKey) || consume == nil {
		return errors.New("one exact source dispatch key and an in-process consumer are required")
	}
	tx, err := beginMySQLMigrationSnapshot(ctx, db, projectID)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	ledger, ledgerPresent, err := readMySQLIssueDispatchMigrationLedger(ctx, tx, projectID)
	if err != nil {
		return err
	}
	if !ledger.empty() {
		return errDispatchLedgerMigrationUnsupported
	}
	root, err := readMySQLSettledMigrationRoot(ctx, tx, projectID, dispatchKey)
	if err != nil {
		return err
	}
	defer func() { root.tx = nil }()
	if err := consume(root); err != nil {
		return fmt.Errorf("consume MySQL settled root: %w", err)
	}
	tables := mysqlSettledMigrationTables
	if ledgerPresent {
		tables = append(slices.Clone(tables), "issue_dispatch_attempts", "tasks")
	}
	return commitMySQLMigrationSnapshot(ctx, tx, tables)
}

func readMySQLSettledMigrationRoot(ctx context.Context, tx *sql.Tx, projectID, dispatchKey string) (*MySQLSettledMigrationRoot, error) {
	return readMySQLSettledMigrationRootWithArchivedWorkspaces(ctx, tx, projectID, dispatchKey, false)
}

func readMySQLSettledMigrationRootWithArchivedWorkspaces(ctx context.Context, tx *sql.Tx, projectID, dispatchKey string, archivedWorkspaces bool) (*MySQLSettledMigrationRoot, error) {
	project, err := readMySQLMigrationProject(ctx, tx, projectID)
	if err != nil {
		return nil, err
	}
	dispatches, err := readMySQLDispatchAuditKeys(ctx, tx, projectID)
	if err != nil {
		return nil, err
	}
	selected := slices.IndexFunc(dispatches, func(entry MySQLDispatchAuditKey) bool { return entry.Key == dispatchKey })
	if selected < 0 || dispatches[selected].Run == nil {
		return nil, errors.New("the exact source dispatch must identify a present terminal run")
	}
	dispatch := dispatches[selected]
	if err := checkMySQLMigrationProjectQuiescence(ctx, tx, projectID); err != nil {
		return nil, err
	}
	root := &MySQLSettledMigrationRoot{Project: project, Dispatch: dispatch, tx: tx, sourceRunID: dispatch.RunID,
		sourceProjectID: projectID, originalRun: *dispatch.Run}
	if err := readMySQLMigrationRootAnchors(ctx, tx, root); err != nil {
		return nil, err
	}
	if err := readMySQLMigrationRootBodyWithArchivedWorkspaces(ctx, tx, root, archivedWorkspaces); err != nil {
		return nil, err
	}
	return root, nil
}

func readMySQLMigrationRootBody(ctx context.Context, tx *sql.Tx, root *MySQLSettledMigrationRoot) error {
	return readMySQLMigrationRootBodyWithArchivedWorkspaces(ctx, tx, root, false)
}

func readMySQLMigrationRootBodyWithArchivedWorkspaces(ctx context.Context, tx *sql.Tx, root *MySQLSettledMigrationRoot, archivedWorkspaces bool) error {
	var err error
	root.Run, err = readMySQLMigrationRootRun(ctx, tx, root.Project.ID, root.sourceRunID, root.originalRun, root.family, root.issueDispatchTask)
	if err != nil {
		return err
	}
	if err := checkMySQLMigrationRootDependencies(ctx, tx, &root.Run, archivedWorkspaces); err != nil {
		return err
	}
	return readMySQLMigrationRootRows(ctx, tx, root)
}

func readMySQLMigrationRootAnchors(ctx context.Context, tx *sql.Tx, root *MySQLSettledMigrationRoot) error {
	projectID, dispatch := root.Project.ID, root.Dispatch
	var storedProject, storedKey, storedRun, fingerprint string
	err := tx.QueryRowContext(ctx, `SELECT project_id, dispatch_key, run_id, fingerprint, created_at
		FROM run_dispatch_keys WHERE project_id = ? AND dispatch_key = ?`, projectID, dispatch.Key).
		Scan(&storedProject, &storedKey, &storedRun, &fingerprint, &root.DispatchCreatedAt)
	if err != nil {
		return fmt.Errorf("read original MySQL dispatch receipt: %w", err)
	}
	if storedProject != projectID || storedKey != dispatch.Key || storedRun != dispatch.RunID ||
		fingerprint != dispatch.Fingerprint || root.DispatchCreatedAt.IsZero() {
		return errors.New("original MySQL dispatch identity or timestamp conflicts with its audit")
	}
	snapshots, err := readMySQLMigrationDispatchSnapshots(ctx, tx, projectID, []MySQLDispatchAuditKey{dispatch})
	if err != nil {
		return err
	}
	workflows, err := readMySQLMigrationWorkflows(ctx, tx, projectID, root.Project.WorkflowReferences, mysqlDispatchWorkflowScopes(snapshots))
	if err != nil {
		return err
	}
	root.FrozenWorkflow = snapshots[0]
	root.sourceGraphDigest = root.FrozenWorkflow.Definition.SHA256
	for _, workflow := range workflows {
		if workflow.ID == root.FrozenWorkflow.WorkflowID {
			root.Workflow = workflow
			return nil
		}
	}
	return errors.New("original MySQL workflow identity is absent from source evidence")
}

func checkMySQLMigrationProjectQuiescence(ctx context.Context, tx *sql.Tx, projectID string) error {
	return checkMySQLMigrationQuiescence(ctx, tx, projectID, false)
}

func checkMySQLMigrationQuiescence(ctx context.Context, tx *sql.Tx, projectID string, familiesVerified bool) error {
	// Include unkeyed legacy runs via the same direct, quota and linked-issue
	// project anchors. A terminal header alone does not prove its work ended.
	// A settled child does not own an admission slot, but older rows can retain
	// held after cancellation. Only a validated project family may keep it.
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM runs AS r
		LEFT JOIN issues AS i ON i.id = NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.issueId')), 'null')
		WHERE (r.quota_project_id = ? OR JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.projectId')) = ?
			OR COALESCE(NULLIF(i.project_id, ''), NULLIF(JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.projectId')), 'null')) = ?)
		AND (COALESCE(r.status, '') NOT IN ('succeeded', 'cancelled', 'failed')
			OR COALESCE(r.owner_instance_id, '') <> '' OR r.lease_until IS NOT NULL
			OR (COALESCE(r.admission_state, '') NOT IN ('', 'released', 'unstarted') AND NOT
				(? AND r.admission_state = 'held' AND COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.parentRunId')), 'null'), '') <> ''))
			OR r.workspace_edit_until IS NOT NULL OR r.workspace_cleanup_not_before IS NOT NULL
			OR (r.workspace_cleaned_at IS NULL AND (COALESCE(r.workspace_host, '') <> '' OR COALESCE(r.workspace_root, '') <> '' OR COALESCE(r.sandbox_id, '') <> ''))
			OR EXISTS (SELECT 1 FROM run_workspace_checkpoints AS ck WHERE ck.run_id = r.id AND (ck.lease_until IS NOT NULL OR ck.restore_status = 'restoring'))
			OR EXISTS (SELECT 1 FROM run_previews AS p WHERE p.run_id = r.id AND (p.archive_lease_until IS NOT NULL OR p.status IN (?, ?, ?)))
			OR EXISTS (SELECT 1 FROM run_nodes AS n WHERE n.run_id = r.id AND n.status IN ('running', 'pending_input'))
			OR EXISTS (SELECT 1 FROM runner_tasks AS t WHERE JSON_UNQUOTE(JSON_EXTRACT(t.payload, '$.runId')) = r.id
				AND (COALESCE(t.status, '') IN (?, ?, ?) OR (t.status = ? AND JSON_UNQUOTE(JSON_EXTRACT(t.payload, '$.error')) = ?)
					OR (JSON_UNQUOTE(JSON_EXTRACT(t.payload, '$.action')) = ? AND COALESCE(t.status, '') <> ?)))))`,
		projectID, projectID, projectID, familiesVerified, domain.PreviewPending, domain.PreviewArchiving, domain.PreviewDeleting,
		domain.RunnerTaskQueued, domain.RunnerTaskLeased, domain.RunnerTaskRunning,
		domain.RunnerTaskFailed, runnertaskstore.LeaseExpiredFailure, domain.RunnerTaskActionCleanupRun, domain.RunnerTaskSuccess).Scan(&active)
	if err != nil {
		return fmt.Errorf("check MySQL source project quiescence: %w", err)
	}
	if active {
		return errors.New("MySQL source project has active or uncleared execution or cleanup work")
	}
	return nil
}

func checkMySQLMigrationRootDependencies(ctx context.Context, tx *sql.Tx, run *MySQLMigrationRootRun, archivedWorkspaces bool) error {
	var ancillary bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM run_evals WHERE run_id = ?)
		OR EXISTS (SELECT 1 FROM run_previews WHERE run_id = ?)
		OR (NOT ? AND (EXISTS (SELECT 1 FROM run_workspace_checkpoints WHERE run_id = ?)
			OR EXISTS (SELECT 1 FROM run_workspace_checkpoint_chunks WHERE run_id = ?)))`,
		run.ID, run.ID, archivedWorkspaces, run.ID, run.ID).Scan(&ancillary)
	if err != nil {
		return fmt.Errorf("check MySQL settled root dependencies: %w", err)
	}
	if ancillary {
		return errors.New("MySQL settled root has evaluations, previews, or checkpoints outside this stage")
	}
	return nil
}
