// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

type mysqlMigrationDispatchReceipt struct {
	entry     MySQLDispatchAuditKey
	createdAt time.Time
}

type mysqlUnkeyedMigrationRoot struct {
	id       string
	original MySQLDispatchAuditRun
	snapshot mysqlMigrationRunSnapshot
}

type mysqlFrozenMigrationProject struct {
	project               MySQLMigrationProjectEvidence
	dispatches            []mysqlMigrationDispatchReceipt
	unkeyed               []mysqlUnkeyedMigrationRoot
	workflows             map[string]MySQLMigrationWorkflowEvidence
	snapshots             map[string]MySQLMigrationDispatchSnapshot
	order                 []string
	tx                    *sql.Tx
	family                *mysqlMigrationFamilyPlan
	issueDispatch         issueDispatchMigrationLedger
	dispatchTasksByRoot   map[string]issueDispatchMigrationTask
	dispatchLedgerPresent bool
}

func withMySQLFrozenMigrationProject(ctx context.Context, source mysqlMigrationSnapshotConnection, projectID string, consume func(*mysqlFrozenMigrationProject) error) error {
	tx, err := beginMySQLMigrationSnapshot(ctx, source, projectID)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stage, err := readMySQLFrozenMigrationProject(ctx, tx, projectID)
	if err != nil {
		return err
	}
	if err := consume(stage); err != nil {
		return fmt.Errorf("consume MySQL frozen project: %w", err)
	}
	tables := mysqlSettledMigrationTables
	if stage.dispatchLedgerPresent {
		tables = append(slices.Clone(tables), "issue_dispatch_attempts", "tasks")
	}
	return commitMySQLMigrationSnapshot(ctx, tx, tables)
}

func readMySQLFrozenMigrationProject(ctx context.Context, tx *sql.Tx, projectID string) (*mysqlFrozenMigrationProject, error) {
	project, err := readMySQLMigrationProject(ctx, tx, projectID)
	if err != nil {
		return nil, err
	}
	issueDispatch, dispatchLedgerPresent, err := readMySQLIssueDispatchMigrationLedger(ctx, tx, projectID)
	if err != nil {
		return nil, err
	}
	keys, err := readMySQLMigrationDispatchKeys(ctx, tx, projectID, true)
	if err != nil {
		return nil, err
	}
	unkeyed, err := checkMySQLFrozenProjectClosure(ctx, tx, projectID, keys)
	if err != nil {
		return nil, err
	}
	receipts, err := readMySQLFrozenProjectReceipts(ctx, tx, projectID, keys)
	if err != nil {
		return nil, err
	}
	snapshots, err := readMySQLMigrationDispatchSnapshots(ctx, tx, projectID, keys)
	if err != nil {
		return nil, err
	}
	scopes := mysqlDispatchWorkflowScopes(snapshots)
	for i := range unkeyed {
		unkeyed[i].snapshot, err = readMySQLMigrationRunSnapshot(ctx, tx, projectID, unkeyed[i].id, unkeyed[i].original.WorkflowID)
		if err != nil {
			return nil, err
		}
		scopes = append(scopes, unkeyed[i].snapshot.scope)
	}
	family, err := readMySQLMigrationFamilyPlan(ctx, tx, keys, unkeyed)
	if err != nil {
		return nil, err
	}
	dispatchTasksByRoot := make(map[string]issueDispatchMigrationTask, len(issueDispatch.Tasks))
	for _, task := range issueDispatch.Tasks {
		if task.RunID == "" {
			continue
		}
		member := family.members[task.RunID]
		if member == nil || member.parent != "" || dispatchTasksByRoot[task.RunID].ID != "" {
			return nil, errors.New("MySQL Issue dispatch Task lacks a unique original project Run")
		}
		dispatchTasksByRoot[task.RunID] = task
	}
	if err := checkMySQLMigrationQuiescence(ctx, tx, projectID, true); err != nil {
		return nil, err
	}
	workflows, err := readMySQLMigrationWorkflows(ctx, tx, projectID, project.WorkflowReferences, scopes)
	if err != nil {
		return nil, err
	}
	stage := &mysqlFrozenMigrationProject{project: project, dispatches: receipts, unkeyed: unkeyed, tx: tx, family: family,
		issueDispatch: issueDispatch, dispatchLedgerPresent: dispatchLedgerPresent, dispatchTasksByRoot: dispatchTasksByRoot,
		workflows: make(map[string]MySQLMigrationWorkflowEvidence, len(workflows)), snapshots: make(map[string]MySQLMigrationDispatchSnapshot, len(snapshots))}
	for _, snapshot := range snapshots {
		stage.snapshots[snapshot.RunID] = snapshot
	}
	for _, workflow := range workflows {
		stage.workflows[workflow.ID] = workflow
		stage.order = append(stage.order, workflow.ID)
	}
	return stage, nil
}

func (stage *mysqlFrozenMigrationProject) dispatchTaskForRun(runID string) issueDispatchMigrationTask {
	return stage.dispatchTasksByRoot[stage.family.roots[runID]]
}

func (stage *mysqlFrozenMigrationProject) readRoot(ctx context.Context, receipt mysqlMigrationDispatchReceipt) (*MySQLSettledMigrationRoot, error) {
	key := receipt.entry
	snapshot, foundSnapshot := stage.snapshots[key.RunID]
	workflow, foundWorkflow := stage.workflows[snapshot.WorkflowID]
	if key.Run == nil || !foundSnapshot || !foundWorkflow || snapshot.Key != key.Key || snapshot.WorkflowID != key.Run.WorkflowID {
		return nil, errors.New("frozen project dispatch is missing its original root anchor")
	}
	root := &MySQLSettledMigrationRoot{Project: stage.project, Dispatch: key, DispatchCreatedAt: receipt.createdAt,
		FrozenWorkflow: snapshot, Workflow: workflow, tx: stage.tx, sourceRunID: key.RunID, sourceProjectID: stage.project.ID,
		originalRun: *key.Run, sourceGraphDigest: snapshot.Definition.SHA256, family: stage.family.member(key.RunID), issueDispatchTask: stage.dispatchTaskForRun(key.RunID)}
	if err := readMySQLMigrationRootBody(ctx, stage.tx, root); err != nil {
		return nil, err
	}
	return root, nil
}

func (stage *mysqlFrozenMigrationProject) readUnkeyedRoot(ctx context.Context, unkeyed mysqlUnkeyedMigrationRoot) (*MySQLSettledMigrationRoot, error) {
	workflow, found := stage.workflows[unkeyed.snapshot.scope.workflowID]
	if !found || workflow.ID != unkeyed.original.WorkflowID {
		return nil, errors.New("unkeyed MySQL run has no original workflow anchor")
	}
	root := &MySQLSettledMigrationRoot{Project: stage.project, Workflow: workflow, tx: stage.tx, sourceRunID: unkeyed.id,
		sourceProjectID: stage.project.ID, originalRun: unkeyed.original, sourceGraphDigest: unkeyed.snapshot.definition.SHA256,
		family: stage.family.member(unkeyed.id), issueDispatchTask: stage.dispatchTaskForRun(unkeyed.id)}
	if err := readMySQLMigrationRootBody(ctx, stage.tx, root); err != nil {
		return nil, err
	}
	return root, nil
}

func readMySQLFrozenProjectReceipts(ctx context.Context, tx *sql.Tx, projectID string, audit []MySQLDispatchAuditKey) ([]mysqlMigrationDispatchReceipt, error) {
	rows, err := tx.QueryContext(ctx, `SELECT project_id, dispatch_key, fingerprint, run_id, created_at
		FROM run_dispatch_keys WHERE project_id = ? ORDER BY CAST(dispatch_key AS BINARY)`, projectID)
	if err != nil {
		return nil, fmt.Errorf("read original MySQL project dispatch receipts: %w", err)
	}
	defer rows.Close()
	receipts := make([]mysqlMigrationDispatchReceipt, 0, len(audit))
	for rows.Next() {
		var selected, key, fingerprint, runID string
		var createdAt time.Time
		if err := rows.Scan(&selected, &key, &fingerprint, &runID, &createdAt); err != nil {
			return nil, fmt.Errorf("read original MySQL project dispatch receipt: %w", err)
		}
		i := len(receipts)
		if i >= len(audit) || selected != projectID || key != audit[i].Key || fingerprint != audit[i].Fingerprint || runID != audit[i].RunID || createdAt.IsZero() {
			return nil, errors.New("original MySQL project dispatch identity or timestamp conflicts with its audit")
		}
		receipts = append(receipts, mysqlMigrationDispatchReceipt{entry: audit[i], createdAt: createdAt})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read original MySQL project dispatch receipts: %w", err)
	}
	if len(receipts) != len(audit) {
		return nil, errors.New("MySQL project dispatch receipts do not match the scoped registry")
	}
	return receipts, nil
}

func checkMySQLFrozenProjectClosure(ctx context.Context, tx *sql.Tx, projectID string, keys []MySQLDispatchAuditKey) ([]mysqlUnkeyedMigrationRoot, error) {
	unkeyed, err := readMySQLFrozenProjectRunScope(ctx, tx, projectID, keys)
	if err != nil {
		return nil, err
	}
	// A legitimate deletion leaves a dispatch receipt behind after removing its
	// run graph and artifacts. Retained terminal Runner tasks are a separate
	// store, and the dispatch audit has already rejected outstanding work.
	var orphan bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM run_dispatch_keys AS d
		WHERE d.project_id = ? AND d.run_id <> '' AND NOT EXISTS (SELECT 1 FROM runs WHERE id = d.run_id)
		AND (EXISTS (SELECT 1 FROM run_nodes WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_events WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_telemetry WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_logs WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_artifacts WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_artifact_blobs WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_artifact_blob_chunks WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_evals WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_previews WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_workspace_checkpoints WHERE run_id = d.run_id)
			OR EXISTS (SELECT 1 FROM run_workspace_checkpoint_chunks WHERE run_id = d.run_id)))`, projectID).Scan(&orphan)
	if err != nil {
		return nil, fmt.Errorf("check MySQL frozen project deleted receipt closure: %w", err)
	}
	if orphan {
		return nil, errors.New("MySQL frozen project has a deleted dispatch with orphan run records")
	}
	return unkeyed, nil
}

func readMySQLFrozenProjectRunScope(ctx context.Context, tx *sql.Tx, projectID string, keys []MySQLDispatchAuditKey) ([]mysqlUnkeyedMigrationRoot, error) {
	// Cover every run whose authoritative direct, quota, or linked-issue scope
	// touches the project. A detached row with no such scope is never assigned
	// by account ownership alone.
	// Search the whole dispatch registry by original run ID. A receipt in
	// another project or with a collating alias cannot become "unkeyed" here.
	rows, err := tx.QueryContext(ctx, `SELECT r.id, COALESCE(r.quota_project_id, ''),
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.projectId')), 'null'), ''),
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.issueId')), 'null'), ''), COALESCE(i.id, ''),
		COALESCE(i.project_id, ''), COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.projectId')), 'null'), ''),
		COALESCE(d.project_id, ''), COALESCE(d.dispatch_key, ''), COALESCE(d.run_id, ''),
		COALESCE(r.workflow_id, ''), COALESCE(r.status, ''), JSON_EXTRACT(r.execution_context, '$.responsibleUserId'), u.id IS NOT NULL
		FROM runs AS r LEFT JOIN issues AS i ON i.id = NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.issueId')), 'null')
		LEFT JOIN run_dispatch_keys AS d ON d.run_id = r.id AND d.run_id <> ''
		LEFT JOIN users AS u ON u.id = CAST(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.responsibleUserId')) AS SIGNED)
		WHERE r.quota_project_id = ? OR JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.projectId')) = ?
			OR i.project_id = ? OR JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.projectId')) = ?
		ORDER BY CAST(r.id AS BINARY)`, projectID, projectID, projectID, projectID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL frozen project run scope: %w", err)
	}
	defer rows.Close()
	keyed := make(map[string]string, len(keys))
	for _, key := range keys {
		if key.Run != nil {
			keyed[key.RunID] = key.Key
		}
	}
	seen := make(map[string]bool, len(keys))
	unkeyed := make([]mysqlUnkeyedMigrationRoot, 0)
	for rows.Next() {
		var runID, quota, direct, issueRef, issueID, issueProject, packedIssueProject string
		var registryProject, registryKey, registryRun string
		var original MySQLDispatchAuditRun
		var actor []byte
		var actorExists bool
		if err := rows.Scan(&runID, &quota, &direct, &issueRef, &issueID, &issueProject, &packedIssueProject,
			&registryProject, &registryKey, &registryRun, &original.WorkflowID, &original.Status, &actor, &actorExists); err != nil {
			return nil, fmt.Errorf("read MySQL frozen project run scope: %w", err)
		}
		if !sameMySQLFrozenProjectScope(projectID, quota, direct, issueRef, issueID, issueProject, packedIssueProject) {
			return nil, errors.New("MySQL frozen project has conflicting direct, quota, or linked-issue run scope")
		}
		if runID == "" || strings.TrimSpace(runID) != runID || seen[runID] {
			return nil, errors.New("MySQL frozen project scope contains an invalid or ambiguous original run ID")
		}
		seen[runID] = true
		if expected := keyed[runID]; expected != "" || registryRun != "" {
			if expected == "" || expected != registryKey || registryRun != runID || registryProject != projectID {
				return nil, errors.New("MySQL frozen project run has a conflicting dispatch registry association")
			}
			continue
		}
		if direct == "" && issueRef == "" {
			return nil, errors.New("unkeyed MySQL run has quota-only project scope unsupported by normal run access")
		}
		// The ordinary run reader derives project access independently of
		// the stored principal. A missing, null, or numeric zero principal
		// remains ownerless. The raw execution context is staged unchanged.
		if (len(actor) != 0 && json.Unmarshal(actor, &original.ResponsibleUserID) != nil) || original.ResponsibleUserID < 0 {
			return nil, errors.New("unkeyed MySQL run has a malformed original responsible account identity")
		}
		if original.ResponsibleUserID > 0 && !actorExists {
			return nil, errors.New("unkeyed MySQL run lacks its original responsible account identity")
		}
		unkeyed = append(unkeyed, mysqlUnkeyedMigrationRoot{id: runID, original: original})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read MySQL frozen project run scope: %w", err)
	}
	for id := range keyed {
		if !seen[id] {
			return nil, errors.New("MySQL frozen project dispatch run is missing from its exact scope")
		}
	}
	return unkeyed, nil
}

func sameMySQLFrozenProjectScope(projectID, quota, direct, issueRef, issueID, issueProject, packedIssueProject string) bool {
	if (quota != "" && quota != projectID) || (direct != "" && direct != projectID) ||
		(issueProject != "" && issueProject != projectID) || (packedIssueProject != "" && packedIssueProject != projectID) {
		return false
	}
	if issueRef != "" && (issueRef != issueID || issueProject == "" && packedIssueProject == "") {
		return false
	}
	return quota == projectID || direct == projectID || issueProject == projectID || packedIssueProject == projectID
}
