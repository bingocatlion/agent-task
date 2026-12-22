// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
)

type postgresReverseRun struct {
	PostgresReverseRun
	execution domain.TelemetryContext
	workflow  domain.WorkflowDefinition
	cleaned   bool
	physical  bool
}

func checkPostgresReverseClosure(ctx context.Context, tx *sql.Tx, staged postgresMigrationBatchRecord) error {
	var hasFailureReceipts bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM mantis_execution.execution_run_failure_acknowledgements
	)`).Scan(&hasFailureReceipts); err != nil {
		return postgresMigrationStageError("check PostgreSQL reverse failure acknowledgements", err)
	}
	if hasFailureReceipts {
		return errors.New("PostgreSQL reverse source retains Run failure acknowledgement receipts outside the settled-history manifest")
	}
	var scope, settled, portable bool
	err := tx.QueryRowContext(ctx, `SELECT
		(SELECT count(*) = 1 AND bool_and(id = $1) FROM mantis_execution.projects)
		AND (SELECT count(*) = 1 FROM mantis_execution.execution_migration_batches)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.run_dispatch_keys WHERE project_id <> $1)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.issue_dispatch_attempts WHERE project_id IS DISTINCT FROM $1)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.issues
			WHERE (COALESCE(NULLIF(project_id, ''), NULLIF(payload->>'projectId', ''), '') <> $1)
				OR COALESCE(NULLIF(payload->>'projectId', ''), $1) <> $1),
		NOT EXISTS (SELECT 1 FROM mantis_execution.runs r
			WHERE COALESCE(r.status,'') NOT IN ('succeeded','failed','cancelled')
				OR COALESCE(r.owner_instance_id,'') <> '' OR r.lease_until IS NOT NULL
				OR COALESCE(r.workspace_editor_id, 0) <> 0 OR r.workspace_edit_until IS NOT NULL
				OR r.workspace_cleanup_not_before IS NOT NULL
				OR (COALESCE(r.admission_state,'') NOT IN ('','released','unstarted')
					AND NOT (r.admission_state = 'held' AND COALESCE(r.execution_context->>'parentRunId','') <> ''))
		)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.run_nodes
			WHERE status IN ('queued','running','waiting','waiting_approval','pending_input'))
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.runner_tasks
			WHERE status IN ('queued','leased','running')
				OR (lease_until IS NOT NULL AND lease_until > statement_timestamp())
				OR (payload->>'action' = $2 AND COALESCE(status,'') <> $3))
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.engine_instances WHERE lease_until > statement_timestamp()),
		NOT EXISTS (SELECT 1 FROM mantis_execution.run_evals)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.run_previews)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.run_workspace_checkpoints)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.run_workspace_checkpoint_chunks)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.run_asset_pins)
		AND NOT EXISTS (SELECT 1 FROM mantis_execution.issues WHERE payload#>>'{clarification,status}' = 'analyzing')`,
		staged.ProjectID, domain.RunnerTaskActionCleanupRun, domain.RunnerTaskSuccess).Scan(&scope, &settled, &portable)
	if err != nil {
		return postgresMigrationStageError("validate PostgreSQL reverse project closure", err)
	}
	if !scope {
		return errors.New("PostgreSQL reverse requires the dedicated activated project and matching Issue and dispatch scopes")
	}
	if !settled {
		return errors.New("PostgreSQL reverse source has active execution, leases or unfinished cleanup")
	}
	if !portable {
		return errors.New("PostgreSQL reverse source retains previews, evaluations, asset pins, clarification or checkpoints outside the settled-history manifest")
	}
	return nil
}

func readPostgresReverseRuns(ctx context.Context, tx *sql.Tx, projectID string) (map[string]*postgresReverseRun, error) {
	rows, err := tx.QueryContext(ctx, `SELECT r.id, COALESCE(r.workflow_id,''), COALESCE(r.status,''), COALESCE(r.revision,0),
		COALESCE(r.quota_project_id,''), r.quota_parent_run_id, COALESCE(r.kind,''), r.snapshot, r.execution_context,
		COALESCE(i.id,''), COALESCE(i.project_id,''), COALESCE(i.payload->>'projectId',''),
		r.workspace_cleaned_at IS NOT NULL, (COALESCE(r.workspace_host,'') <> '' OR COALESCE(r.workspace_root,'') <> '' OR COALESCE(r.sandbox_id,'') <> ''),
		r.created_at IS NOT NULL AND r.updated_at IS NOT NULL
		FROM mantis_execution.runs r LEFT JOIN mantis_execution.issues i ON i.id = r.execution_context->>'issueId'`)
	if err != nil {
		return nil, postgresMigrationStageError("read PostgreSQL reverse run roster", err)
	}
	defer rows.Close()
	runs := make(map[string]*postgresReverseRun)
	for rows.Next() {
		var run postgresReverseRun
		var quota, kind, issue, issueProject, packedIssueProject string
		var quotaParent sql.NullString
		var workflow, packed []byte
		var dated bool
		if err := rows.Scan(&run.RunID, &run.WorkflowID, &run.Status, &run.Revision, &quota, &quotaParent, &kind, &workflow, &packed,
			&issue, &issueProject, &packedIssueProject, &run.cleaned, &run.physical, &dated); err != nil {
			return nil, postgresMigrationStageError("decode PostgreSQL reverse run roster", err)
		}
		if err := checkMySQLMigrationJSON("runs.snapshot", workflow, '{', true); err != nil {
			return nil, err
		}
		if err := checkMySQLMigrationJSON("runs.execution_context", packed, '{', true); err != nil {
			return nil, err
		}
		e := &run.execution
		if run.RunID == "" || strings.TrimSpace(run.RunID) != run.RunID || run.WorkflowID == "" || run.Revision < 0 || !dated ||
			!domain.TerminalRunStatus(run.Status) || json.Unmarshal(workflow, &run.workflow) != nil || json.Unmarshal(packed, e) != nil ||
			run.workflow.ID != run.WorkflowID || e.ResponsibleUserID < 0 ||
			e.RunID != "" && e.RunID != run.RunID || e.WorkflowID != "" && e.WorkflowID != run.WorkflowID ||
			quotaParent.Valid && quotaParent.String != e.ParentRunID ||
			!sameMySQLFrozenProjectScope(projectID, quota, e.ProjectID, e.IssueID, issue, issueProject, packedIssueProject) {
			return nil, errors.New("PostgreSQL reverse run has unresolved identity, graph, parent, or project")
		}
		if kind == domain.RunKindWorkspace || run.workflow.CollaborationMode == "group" || run.workflow.GroupSOPHandoff != nil ||
			run.workflow.Preview != nil || run.workflow.SOPCheckpoint != nil || e.ScheduleJobID != "" ||
			e.SharedScheduleID != "" || e.BotOriginID != "" || e.EvolutionReplayID != "" || e.Purpose != "" || len(e.EvolutionCanaryIDs) != 0 {
			return nil, errors.New("PostgreSQL reverse run references an unsupported workspace or execution dependency")
		}
		run.ParentRunID, run.IssueID, run.TaskID = e.ParentRunID, e.IssueID, e.TaskID
		runs[run.RunID] = &run
	}
	if err := rows.Err(); err != nil {
		return nil, postgresMigrationStageError("stream PostgreSQL reverse run roster", err)
	}
	return runs, nil
}

func validatePostgresReverseIssueDispatch(staged postgresMigrationBatchRecord, ledger issueDispatchMigrationLedger) error {
	if len(ledger.Attempts) < staged.Counts.IssueDispatchAttempts {
		return errors.New("PostgreSQL reverse source lost original Issue dispatch attempts from the forward batch")
	}
	if err := validateIssueDispatchMigrationLedger(staged.ProjectID, ledger); err != nil {
		return err
	}
	for _, attempt := range ledger.Attempts {
		var task domain.Task
		if err := json.Unmarshal(attempt.Reservation, &task); err != nil || task.ScheduleJobID != "" || task.DispatchMode == "scheduled" || task.TriggerOrigin == "timer" {
			return errors.New("PostgreSQL reverse Issue dispatch reservation has an unsupported schedule dependency")
		}
	}
	return nil
}

func verifyPostgresReverseTasks(ctx context.Context, tx *sql.Tx, projectID string, runs map[string]*postgresReverseRun, ledger issueDispatchMigrationLedger) error {
	for _, attempt := range ledger.Attempts {
		if run := runs[attempt.RunID]; run != nil && (run.ParentRunID != "" || run.TaskID != attempt.TaskID ||
			run.IssueID != attempt.IssueID || run.WorkflowID != attempt.WorkflowID || run.execution.ProjectID != projectID) {
			return errors.New("PostgreSQL reverse Issue dispatch attempt does not identify its original committed Run")
		}
	}
	managedTasks := make(map[string]issueDispatchMigrationTask, len(ledger.Tasks))
	for _, task := range ledger.Tasks {
		managedTasks[task.ID] = task
	}
	rows, err := tx.QueryContext(ctx, `SELECT t.id, COALESCE(t.issue_id,''), COALESCE(t.run_id,''), COALESCE(t.status,''), t.payload,
		i.id IS NOT NULL FROM mantis_execution.tasks t LEFT JOIN mantis_execution.issues i ON i.id = t.issue_id`)
	if err != nil {
		return postgresMigrationStageError("read PostgreSQL reverse Task links", err)
	}
	defer rows.Close()
	seen := make(map[string]bool)
	for rows.Next() {
		var id, issueID, runID, status string
		var payload []byte
		var issueExists bool
		if err := rows.Scan(&id, &issueID, &runID, &status, &payload, &issueExists); err != nil {
			return postgresMigrationStageError("decode PostgreSQL reverse Task links", err)
		}
		var task domain.Task
		_, managed := managedTasks[id]
		if id == "" || issueID == "" || !issueExists || json.Unmarshal(payload, &task) != nil ||
			task.ID != id || task.RunID != runID || task.IssueID != issueID || task.Status != status ||
			task.ScheduleJobID != "" || task.DispatchMode == "scheduled" ||
			!validPostgresReverseTaskRun(projectID, task, runs[runID], managed) {
			return errors.New("PostgreSQL reverse Task lacks an exact settled Issue, Run, workflow and state link")
		}
		seen[id] = true
	}
	if err := rows.Err(); err != nil {
		return postgresMigrationStageError("stream PostgreSQL reverse Task links", err)
	}
	rows.Close()
	for _, run := range runs {
		if run.TaskID != "" && !seen[run.TaskID] {
			return errors.New("PostgreSQL reverse run references a missing Task")
		}
		if task, managed := managedTasks[run.TaskID]; managed && task.RunID != run.RootRunID {
			return errors.New("PostgreSQL reverse Issue dispatch Task has an unexpected original Run")
		}
	}
	var unlinkedLatest, missingCurrent bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mantis_execution.issues i
		WHERE COALESCE(i.payload->>'latestTaskId','') <> '' AND NOT EXISTS (SELECT 1 FROM mantis_execution.tasks t
			WHERE t.id = i.payload->>'latestTaskId' AND t.issue_id = i.id)),
		EXISTS (SELECT 1 FROM mantis_execution.issue_dispatch_attempts a JOIN mantis_execution.issues i ON i.id = a.issue_id
			WHERE NOT EXISTS (SELECT 1 FROM mantis_execution.tasks t WHERE t.id = a.task_id AND t.issue_id = a.issue_id))`).
		Scan(&unlinkedLatest, &missingCurrent)
	if err != nil {
		return postgresMigrationStageError("verify PostgreSQL reverse Issue latest Task anchors", err)
	}
	if unlinkedLatest {
		return errors.New("PostgreSQL reverse Issue references an unavailable latest Task")
	}
	if missingCurrent {
		return errors.New("PostgreSQL reverse Issue dispatch ledger is missing the current Task for a live Issue")
	}
	return nil
}

// Ledger validation already checks that the latest attempt matches the Task.
// Keep the original settled Run requirement for every generationless Task.
func validPostgresReverseTaskRun(projectID string, task domain.Task, run *postgresReverseRun, managed bool) bool {
	if managed && task.TriggerOrigin == "timer" {
		return false
	}
	if task.RunID == "" {
		return managed && (task.Status == issuestore.TaskStatusDispatchAbandoned || task.Status == "failed")
	}
	return run != nil && run.ParentRunID == "" && run.TaskID == task.ID && run.IssueID == task.IssueID &&
		task.Status == issuestore.TaskStatusFromRun(run.Status) && task.WorkflowID == run.WorkflowID &&
		(!managed || run.execution.ProjectID == projectID)
}

func readPostgresReverseDispatches(ctx context.Context, tx *sql.Tx, projectID string, runs map[string]*postgresReverseRun) ([]PostgresReverseKey, error) {
	rows, err := tx.QueryContext(ctx, `SELECT dispatch_key, fingerprint, run_id, created_at IS NOT NULL
		FROM mantis_execution.run_dispatch_keys WHERE project_id = $1 ORDER BY dispatch_key COLLATE "C"`, projectID)
	if err != nil {
		return nil, postgresMigrationStageError("read PostgreSQL reverse dispatch identities", err)
	}
	defer rows.Close()
	keys := []PostgresReverseKey{}
	known := make(map[string]bool)
	for rows.Next() {
		var entry PostgresReverseKey
		var key, fingerprint string
		var dated bool
		if err := rows.Scan(&key, &fingerprint, &entry.RunID, &dated); err != nil {
			return nil, postgresMigrationStageError("decode PostgreSQL reverse dispatch identities", err)
		}
		if !dated || !mysqlDispatchAuditKey.MatchString(key) ||
			entry.RunID == "" && fingerprint != "" ||
			entry.RunID != "" && (!mysqlDispatchAuditFingerprint.MatchString(fingerprint) || known[entry.RunID] ||
				strings.TrimSpace(entry.RunID) != entry.RunID) {
			return nil, errors.New("PostgreSQL reverse dispatch has an ambiguous key, fingerprint or run identity")
		}
		sum := sha256.Sum256([]byte(key))
		entry.KeySHA256 = hex.EncodeToString(sum[:])
		switch {
		case entry.RunID == "":
			entry.Disposition = "sealed"
		case runs[entry.RunID] == nil:
			known[entry.RunID] = true
			entry.Disposition = "deleted"
		case runs[entry.RunID].ParentRunID != "":
			return nil, errors.New("PostgreSQL reverse child has an independent dispatch")
		default:
			known[entry.RunID] = true
			entry.Disposition = "present"
		}
		keys = append(keys, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, postgresMigrationStageError("stream PostgreSQL reverse dispatch identities", err)
	}
	return keys, nil
}

func verifyPostgresReverseFamilies(ctx context.Context, tx *sql.Tx, runs map[string]*postgresReverseRun) error {
	visiting := make(map[string]bool)
	var rootOf func(*postgresReverseRun, int) (string, error)
	rootOf = func(run *postgresReverseRun, depth int) (string, error) {
		if run.RootRunID != "" {
			return run.RootRunID, nil
		}
		if depth > 64 || visiting[run.RunID] {
			return "", errors.New("PostgreSQL reverse run family is cyclic or exceeds the supported depth")
		}
		e := run.execution
		if run.ParentRunID == "" {
			if e.ParentNodeID != "" || e.WorkspaceRunID != "" && e.WorkspaceRunID != run.RunID {
				return "", errors.New("PostgreSQL reverse root references a foreign workspace or parent node")
			}
			run.RootRunID = run.RunID
			return run.RootRunID, nil
		}
		parent := runs[run.ParentRunID]
		if parent == nil || !reverseWorkflowHasSOP(parent.workflow, e.ParentNodeID) {
			return "", errors.New("PostgreSQL reverse child lacks the original parent LOOP node")
		}
		visiting[run.RunID] = true
		root, err := rootOf(parent, depth+1)
		delete(visiting, run.RunID)
		if err != nil {
			return "", err
		}
		parentWorkspace := parent.execution.WorkspaceRunID
		if parentWorkspace == "" {
			parentWorkspace = parent.RunID
		}
		if e.WorkspaceRunID != "" && e.WorkspaceRunID != parentWorkspace ||
			e.ExecutionRunnerID != "" && e.ExecutionRunnerID != runs[root].execution.ExecutionRunnerID ||
			e.TaskID != "" && e.TaskID != runs[root].TaskID || e.IssueID != "" && e.IssueID != runs[root].IssueID {
			return "", errors.New("PostgreSQL reverse child disagrees with its original workspace or Runner")
		}
		run.RootRunID = root
		return root, nil
	}
	for _, run := range runs {
		if _, err := rootOf(run, 0); err != nil {
			return err
		}
		if err := verifyPostgresReverseRunAnchors(ctx, tx, run); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT run_id, node_id, payload, COALESCE(payload->>'childRunId','')
		FROM mantis_execution.run_nodes`)
	if err != nil {
		return postgresMigrationStageError("read PostgreSQL reverse child references", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, nodeID, childID string
		var packed []byte
		if err := rows.Scan(&id, &nodeID, &packed, &childID); err != nil {
			return postgresMigrationStageError("decode PostgreSQL reverse child references", err)
		}
		var node domain.NodeRun
		if runs[id] == nil || nodeID == "" || json.Unmarshal(packed, &node) != nil || node.NodeID != nodeID ||
			(node.Approval != nil && node.Approval.UserID < 0) {
			return errors.New("PostgreSQL reverse has an orphaned or malformed node decision")
		}
		if childID != "" {
			child := runs[childID]
			if child == nil || child.ParentRunID != id || child.execution.ParentNodeID != nodeID {
				return errors.New("PostgreSQL reverse node has an unresolved current child receipt")
			}
		}
	}
	if err := rows.Err(); err != nil {
		return postgresMigrationStageError("stream PostgreSQL reverse child references", err)
	}
	return nil
}

func reverseWorkflowHasSOP(workflow domain.WorkflowDefinition, nodeID string) bool {
	if nodeID == "" {
		return false
	}
	count := 0
	for _, node := range workflow.Nodes {
		if node.Type == "sop" && node.ID == nodeID {
			count++
		}
	}
	return count == 1
}

func verifyPostgresReverseRunAnchors(ctx context.Context, tx *sql.Tx, run *postgresReverseRun) error {
	e, w := run.execution, run.workflow
	var account, workflow, cleanup bool
	err := tx.QueryRowContext(ctx, `SELECT $1::bigint = 0 OR EXISTS (SELECT 1 FROM mantis_execution.users WHERE id = $1 AND COALESCE(login_name,'') <> ''),
		EXISTS (SELECT 1 FROM mantis_execution.workflows WHERE id = $2 AND COALESCE(version,0) = $3 AND COALESCE(revision,0) = $4)
		OR EXISTS (SELECT 1 FROM mantis_execution.generic_templates WHERE id = $2 AND payload->'Workflow'->'version' = to_jsonb($3::bigint)
			AND payload->'Workflow'->'revision' = to_jsonb($4::bigint))
		OR EXISTS (SELECT 1 FROM mantis_execution.definition_revisions WHERE kind = 'workflow' AND entity_id = $2
			AND COALESCE(version,0) = $3 AND COALESCE(revision,0) = $4),
		EXISTS (SELECT 1 FROM mantis_execution.runner_tasks WHERE runner_id = $5 AND status = $6
			AND payload->>'runId' = $7 AND payload->>'action' = $8)`, e.ResponsibleUserID, run.WorkflowID, w.Version, w.Revision,
		e.ExecutionRunnerID, domain.RunnerTaskSuccess, run.RunID, domain.RunnerTaskActionCleanupRun).Scan(&account, &workflow, &cleanup)
	if err != nil {
		return postgresMigrationStageError("verify PostgreSQL reverse run anchors", err)
	}
	if !account || !workflow {
		return errors.New("PostgreSQL reverse run lacks its account or frozen workflow revision anchor")
	}
	if run.physical && !run.cleaned || e.ExecutionRunnerID != "" && (run.ParentRunID == "" || run.physical) && (!run.cleaned || !cleanup) {
		return errors.New("PostgreSQL reverse run lacks proven workspace cleanup")
	}
	return nil
}
