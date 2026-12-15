// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	"agentflow/internal/domain"
)

const migrationFamilyReferenceBatch = 512

type mysqlMigrationFamilyMember struct {
	parent, parentNode, workspace, runner, layout string
	host, root, sandbox                           string
	cleaned, legacyGroup                          bool
	sopNodes                                      map[string]bool
	currentChildren                               map[string]string
}

type mysqlMigrationFamilyPlan struct {
	members  map[string]*mysqlMigrationFamilyMember
	roots    map[string]string
	children map[string][]mysqlUnkeyedMigrationRoot
	ids      []string
}

func (plan *mysqlMigrationFamilyPlan) member(id string) *mysqlMigrationFamilyMember {
	member := plan.members[id]
	if member != nil && (member.parent != "" || len(plan.children[id]) != 0) {
		return member
	}
	return nil
}

func readMySQLMigrationFamilyPlan(ctx context.Context, tx *sql.Tx, keys []MySQLDispatchAuditKey, unkeyed []mysqlUnkeyedMigrationRoot) (*mysqlMigrationFamilyPlan, error) {
	plan := &mysqlMigrationFamilyPlan{
		members: make(map[string]*mysqlMigrationFamilyMember), children: make(map[string][]mysqlUnkeyedMigrationRoot),
	}
	for _, key := range keys {
		if key.RunID != "" {
			plan.ids = append(plan.ids, key.RunID)
		}
		if key.Run != nil {
			plan.members[key.RunID] = nil
		}
	}
	originals := make(map[string]mysqlUnkeyedMigrationRoot, len(unkeyed))
	for _, run := range unkeyed {
		plan.ids = append(plan.ids, run.id)
		plan.members[run.id] = nil
		originals[run.id] = run
	}
	slices.Sort(plan.ids)
	for _, id := range plan.ids {
		if _, present := plan.members[id]; !present {
			continue // Retain deleted IDs for inbound reference checks.
		}
		member, err := readMySQLMigrationFamilyMember(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		plan.members[id] = member
		if member.parent != "" {
			run, unkeyed := originals[id]
			if !unkeyed {
				return nil, errors.New("MySQL child run has an independent dispatch association")
			}
			plan.children[member.parent] = append(plan.children[member.parent], run)
		}
	}
	roots, err := plan.validateEdges()
	if err != nil {
		return nil, err
	}
	plan.roots = roots
	for _, id := range plan.ids {
		if root := roots[id]; root != "" && (root != id || len(plan.children[id]) != 0) {
			if err := checkMySQLMigrationFamilyWorkspace(ctx, tx, id, root, plan.members[id], plan.members[root]); err != nil {
				return nil, err
			}
		}
	}
	for ids := range slices.Chunk(plan.ids, migrationFamilyReferenceBatch) {
		if err := plan.checkSourceInbound(ctx, tx, ids); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

func readMySQLMigrationFamilyMember(ctx context.Context, tx *sql.Tx, id string) (*mysqlMigrationFamilyMember, error) {
	var member mysqlMigrationFamilyMember
	var physicalID, kind string
	var quotaParent sql.NullString
	var executionJSON, snapshotJSON []byte
	err := tx.QueryRowContext(ctx, `SELECT id, COALESCE(kind, ''), quota_parent_run_id, execution_context, snapshot,
		COALESCE(workspace_host, ''), COALESCE(workspace_root, ''), COALESCE(sandbox_id, ''), workspace_cleaned_at IS NOT NULL
		FROM runs WHERE id = ?`, id).Scan(&physicalID, &kind, &quotaParent, &executionJSON, &snapshotJSON,
		&member.host, &member.root, &member.sandbox, &member.cleaned)
	if err != nil {
		return nil, fmt.Errorf("read MySQL run family identity: %w", err)
	}
	var execution domain.TelemetryContext
	var snapshot struct {
		CollaborationMode string
		GroupSOPHandoff   *domain.GroupSOPHandoff
		Nodes             []domain.WorkflowNode
	}
	if physicalID != id || json.Unmarshal(executionJSON, &execution) != nil || json.Unmarshal(snapshotJSON, &snapshot) != nil {
		return nil, errors.New("MySQL run family has inconsistent original identity")
	}
	// A physical NULL permits ordinary SQL readers to fall back to the JSON
	// parent. A stored empty string can mask a detached child and is not equivalent.
	if quotaParent.Valid && quotaParent.String != execution.ParentRunID {
		return nil, errors.New("MySQL run family has conflicting physical and JSON parent identity")
	}
	member.parent, member.parentNode, member.workspace = execution.ParentRunID, execution.ParentNodeID, execution.WorkspaceRunID
	member.runner, member.layout = execution.ExecutionRunnerID, execution.RunnerWorkspaceLayout
	member.legacyGroup = kind == domain.RunKindWorkspace || snapshot.CollaborationMode == "group" || snapshot.GroupSOPHandoff != nil
	member.sopNodes = make(map[string]bool)
	for _, node := range snapshot.Nodes {
		if node.Type == "sop" {
			if member.sopNodes[node.ID] || node.ID == "" {
				return nil, errors.New("MySQL frozen family has ambiguous LOOP nodes")
			}
			member.sopNodes[node.ID] = true
		}
	}
	member.currentChildren, err = readMySQLMigrationCurrentChildren(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	return &member, nil
}

func readMySQLMigrationCurrentChildren(ctx context.Context, tx *sql.Tx, id string) (map[string]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, node_id, JSON_EXTRACT(payload, '$.childRunId') FROM run_nodes
		WHERE run_id = ? AND COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.childRunId')), 'null'), '') <> ''`, id)
	if err != nil {
		return nil, fmt.Errorf("read MySQL current child LOOP references: %w", err)
	}
	defer rows.Close()
	current := make(map[string]string)
	for rows.Next() {
		var parent, node, child string
		var packed []byte
		if err := rows.Scan(&parent, &node, &packed); err != nil {
			return nil, err
		}
		if json.Unmarshal(packed, &child) != nil || parent != id || node == "" || child == "" || current[node] != "" {
			return nil, errors.New("MySQL run family has an invalid current child reference")
		}
		current[node] = child
	}
	return current, rows.Err()
}

func (plan *mysqlMigrationFamilyPlan) validateEdges() (map[string]string, error) {
	roots := make(map[string]string, len(plan.members))
	visiting := make(map[string]bool)
	var rootOf func(string) (string, error)
	rootOf = func(id string) (string, error) {
		if root := roots[id]; root != "" {
			return root, nil
		}
		if visiting[id] {
			return "", errors.New("MySQL run family contains cyclic ancestry")
		}
		member := plan.members[id]
		if member == nil {
			return "", errors.New("MySQL run family has a missing or cross-project parent")
		}
		root := id
		if member.parent != "" {
			visiting[id] = true
			var err error
			root, err = rootOf(member.parent)
			delete(visiting, id)
			if err != nil {
				return "", err
			}
			parent := plan.members[member.parent]
			if !parent.sopNodes[member.parentNode] {
				return "", errors.New("MySQL child run names an unknown original parent LOOP node")
			}
			parentWorkspace := parent.workspace
			if parentWorkspace == "" {
				parentWorkspace = member.parent
			}
			if member.workspace != "" && member.workspace != parentWorkspace {
				return "", errors.New("MySQL child run disagrees with its original parent workspace")
			}
		} else if member.parentNode != "" {
			return "", errors.New("MySQL root has a child node identity without a parent run")
		}
		roots[id] = root
		return root, nil
	}
	for _, id := range plan.ids {
		member := plan.members[id]
		if member == nil {
			continue
		}
		if _, err := rootOf(id); err != nil {
			return nil, err
		}
		for node, childID := range member.currentChildren {
			child := plan.members[childID]
			if child == nil || child.parent != id || child.parentNode != node || !member.sopNodes[node] {
				return nil, errors.New("MySQL current child reference disagrees with original parent, node, or project")
			}
		}
	}
	return roots, nil
}

func (plan *mysqlMigrationFamilyPlan) checkSourceInbound(ctx context.Context, tx *sql.Tx, ids []string) error {
	in := strings.Repeat("?,", len(ids)-1) + "?"
	batch := make(map[string]bool, len(ids))
	args := make([]any, 0, 3*len(ids))
	for _, id := range ids {
		batch[id] = true
		args = append(args, id)
	}
	runArgs := append(args, args...)
	runArgs = append(runArgs, args...)
	rows, err := tx.QueryContext(ctx, `SELECT r.id, COALESCE(r.quota_parent_run_id, ''),
		COALESCE(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.parentRunId')), ''),
		COALESCE(JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.workspaceRunId')), '')
		FROM runs AS r WHERE r.quota_parent_run_id IN (`+in+`)
		OR JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.parentRunId')) IN (`+in+`)
		OR JSON_UNQUOTE(JSON_EXTRACT(r.execution_context, '$.workspaceRunId')) IN (`+in+`)`, runArgs...)
	if err != nil {
		return fmt.Errorf("check MySQL inbound run family scope: %w", err)
	}
	for rows.Next() {
		var from, quotaParent, parent, workspace string
		if err := rows.Scan(&from, &quotaParent, &parent, &workspace); err != nil {
			rows.Close()
			return err
		}
		member := plan.members[from]
		parentMatch := batch[parent] || batch[quotaParent]
		workspaceMatch := batch[workspace]
		if member == nil || !parentMatch && !workspaceMatch ||
			parentMatch && (plan.members[member.parent] == nil || member.parent != parent) ||
			workspaceMatch && (plan.members[workspace] == nil || member.workspace != workspace) {
			rows.Close()
			return errors.New("MySQL run family has an external or inexact inbound parent or workspace reference")
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	return plan.checkSourceInboundNodes(ctx, tx, in, args, batch)
}

func (plan *mysqlMigrationFamilyPlan) checkSourceInboundNodes(ctx context.Context, tx *sql.Tx, in string, args []any, batch map[string]bool) error {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, node_id, JSON_UNQUOTE(JSON_EXTRACT(payload, '$.childRunId'))
		FROM run_nodes WHERE JSON_UNQUOTE(JSON_EXTRACT(payload, '$.childRunId')) IN (`+in+`)`, args...)
	if err != nil {
		return fmt.Errorf("check MySQL inbound child LOOP references: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var from, node, child string
		if err := rows.Scan(&from, &node, &child); err != nil {
			return err
		}
		member := plan.members[from]
		if !batch[child] || plan.members[child] == nil || member == nil || member.currentChildren[node] != child {
			return errors.New("MySQL run family has an external or inexact inbound child reference")
		}
	}
	return rows.Err()
}

func checkMySQLMigrationFamilyWorkspace(ctx context.Context, tx *sql.Tx, id, rootID string, member, owner *mysqlMigrationFamilyMember) error {
	if member.legacyGroup || member.host != "" || member.root != "" || member.sandbox != "" {
		return errors.New("MySQL run family retains an unsupported group or physical workspace binding")
	}
	if id == rootID && member.workspace != "" || id != rootID && member.workspace != "" && member.workspace != rootID {
		return errors.New("MySQL run family references a workspace outside its original root")
	}
	if !safeMySQLMigrationRunnerPathID(id) || !safeMySQLMigrationRunnerPathID(rootID) {
		return errors.New("MySQL run family has an ambiguous Runner workspace path")
	}
	shared := id != rootID && member.layout == domain.RunnerWorkspaceLayoutShared
	if shared && (member.workspace != rootID || owner.layout != member.layout || owner.runner != member.runner) {
		return errors.New("MySQL child has an unproven shared Runner workspace")
	}
	workspaceRoot := id
	if shared {
		workspaceRoot = rootID
	}
	cleaned, err := readMySQLMigrationFamilyCleanup(ctx, tx, id, workspaceRoot, member.runner)
	if err != nil {
		return err
	}
	if member.runner != "" && !shared && (!member.cleaned || !cleaned) {
		return errors.New("MySQL run family lacks an exact Runner workspace cleanup receipt")
	}
	return nil
}

func safeMySQLMigrationRunnerPathID(id string) bool {
	return id != "" && id != "." && id != ".." && strings.IndexFunc(id, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.')
	}) < 0
}

func readMySQLMigrationFamilyCleanup(ctx context.Context, tx *sql.Tx, id, workspaceRoot, runner string) (bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, COALESCE(runner_id, ''), COALESCE(status, ''),
		COALESCE(lease_owner, '') <> '' OR lease_until IS NOT NULL,
		JSON_UNQUOTE(JSON_EXTRACT(payload, '$.runId')),
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.action')), 'null'), ''),
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.workspace')), 'null'), '') FROM runner_tasks
		WHERE JSON_UNQUOTE(JSON_EXTRACT(payload, '$.runId')) = ?`, id)
	if err != nil {
		return false, fmt.Errorf("read MySQL run family Runner workspace evidence: %w", err)
	}
	defer rows.Close()
	var cleaned bool
	for rows.Next() {
		var taskID, physicalRunner, status, taskRunID, action, workspace string
		var leased bool
		if err := rows.Scan(&taskID, &physicalRunner, &status, &leased, &taskRunID, &action, &workspace); err != nil {
			return false, err
		}
		if taskRunID != id || runner == "" || runner != physicalRunner {
			return false, errors.New("MySQL run family has conflicting Runner task identity")
		}
		if leased {
			return false, errors.New("MySQL run family retains a Runner task lease")
		}
		if status != domain.RunnerTaskSuccess && status != domain.RunnerTaskFailed && status != domain.RunnerTaskCanceled {
			return false, errors.New("MySQL run family retains unsettled Runner work")
		}
		if action == domain.RunnerTaskActionCleanupRun {
			if taskID != "rt-cleanup-"+id || status != domain.RunnerTaskSuccess || workspace != "runs/"+id {
				return false, errors.New("MySQL run family has an inexact Runner workspace cleanup receipt")
			}
			cleaned = true
			continue
		}
		if path.Clean(workspace) != workspace || !strings.HasPrefix(workspace, "runs/"+workspaceRoot+"/") ||
			strings.Contains(workspace, "\\") {
			return false, errors.New("MySQL run family has work outside its verified Runner workspace")
		}
	}
	return cleaned, rows.Err()
}
