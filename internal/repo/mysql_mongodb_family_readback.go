// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

type MySQLMongoNativeFamilyReadback struct {
	Kind                     string `json:"kind"`
	Version                  int    `json:"version"`
	ProjectID                string `json:"projectId"`
	VerifiedStageSHA256      string `json:"verifiedStageSha256"`
	CandidateIdentitySHA256  string `json:"candidateIdentitySha256"`
	RunReadbackSHA256        string `json:"runReadbackSha256"`
	Runs                     int    `json:"runs"`
	Dispatches               int    `json:"dispatches"`
	NativeCurrentChildren    int    `json:"nativeCurrentChildren"`
	NativeHistoricalChildren int    `json:"nativeHistoricalChildren"`
	RuntimeWriterAuthorized  bool   `json:"runtimeWriterAuthorized"`
}

type mysqlFamilyRunIdentity struct {
	id     string
	parent sql.NullString
}

type mysqlFamilyChildAttempt struct {
	Child, Parent, Node, Project, Workflow, Workspace string
	Attempt, ParentAttempt                            int
	CreatedAt                                         time.Time
	Current                                           bool
}

// VerifyMySQLMongoNativeFamilyReadback checks the ordinary MySQL repository
// against the authenticated v6 stage without opening an API or Worker store.
func VerifyMySQLMongoNativeFamilyReadback(ctx context.Context, candidate *sql.DB, intent executionstorage.MongoMySQLReverseCandidateIntent,
	stageSHA256 string,
) (MySQLMongoNativeFamilyReadback, error) {
	var receipt MySQLMongoNativeFamilyReadback
	err := executionstorage.WithVerifiedMongoMySQLNativeFamilyStage(ctx, candidate, intent, stageSHA256,
		func(tx *sql.Tx, stage executionstorage.MongoMySQLReverseCandidateReceipt) error {
			var err error
			receipt, err = readMySQLMongoNativeFamily(ctx, tx, stage, stageSHA256)
			return err
		})
	if err != nil {
		return MySQLMongoNativeFamilyReadback{}, err
	}
	return receipt, nil
}

// MySQLNativeFamilyHandoffReadback checks ordinary repository reads on the
// same locked candidate transaction that records or verifies a handoff.
func MySQLNativeFamilyHandoffReadback(stageSHA256 string) executionstorage.MongoMySQLNativeFamilyHandoffReadback {
	return func(ctx context.Context, tx *sql.Tx, stage executionstorage.MongoMySQLReverseCandidateReceipt) (string, error) {
		receipt, err := readMySQLMongoNativeFamily(ctx, tx, stage, stageSHA256)
		return receipt.RunReadbackSHA256, err
	}
}

func readMySQLMongoNativeFamily(ctx context.Context, tx *sql.Tx, stage executionstorage.MongoMySQLReverseCandidateReceipt,
	stageSHA256 string,
) (MySQLMongoNativeFamilyReadback, error) {
	var zero MySQLMongoNativeFamilyReadback
	project := stage.Source.ProjectID
	const maxRuns, maxDispatches = 4096, 8192
	if stage.Counts["runs"] > maxRuns || stage.Counts["run_dispatch_keys"] > maxDispatches {
		return zero, errors.New("MongoDB native family MySQL readback exceeds its Run or dispatch bounds")
	}
	ids, err := readMySQLFamilyRunIdentities(ctx, tx)
	if err != nil || len(ids) != stage.Counts["runs"] {
		return zero, errors.New("MongoDB native family MySQL readback has an inexact Run roster")
	}
	attempts, err := readMySQLFamilyChildAttempts(ctx, tx)
	if err != nil || len(attempts) == 0 || len(attempts) != stage.Counts[executionstorage.MongoMySQLNativeFamilyAttemptsTable] {
		return zero, errors.New("MongoDB native family MySQL readback has an inexact child attempt roster")
	}
	db, err := mysqlExecutionGorm(tx)
	if err != nil {
		return zero, err
	}
	store := newStore(db.WithContext(ctx)).RunsRepo
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	if err := writer.Encode([]string{"mongodb-mysql-native-family-readback-v1", stageSHA256, stage.CandidateIdentitySHA256}); err != nil {
		return zero, err
	}
	runs := make(map[string]domain.Run, len(ids))
	children := make(map[string][]string)
	for _, item := range ids {
		run, err := store.RunWithNodes(item.id)
		scope := run.ExecutionContext
		if err != nil || run.ID != item.id || scope.ProjectID != project && scope.ProjectID != "" ||
			!domain.TerminalRunStatus(run.Status) || run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() ||
			item.parent.Valid && item.parent.String != scope.ParentRunID {
			return zero, errors.New("MongoDB native family MySQL ordinary Run read differs from its settled physical lineage")
		}
		if scope.ParentRunID != "" {
			children[scope.ParentRunID] = append(children[scope.ParentRunID], run.ID)
		}
		runs[run.ID] = run
		if err := writer.Encode([]any{item.parent, run.ID, run.WorkflowID, run.Status, scope, run.Nodes}); err != nil {
			return zero, err
		}
	}
	for _, item := range ids {
		run := runs[item.id]
		if parent := run.ExecutionContext.ParentRunID; parent != "" && runs[parent].ID == "" {
			return zero, errors.New("MongoDB native family MySQL ordinary Run read contains a dangling parent")
		}
		dispatchChildren, err := store.DispatchChildRunIDs(run.ID)
		slices.Sort(dispatchChildren)
		if err != nil || !slices.Equal(dispatchChildren, children[run.ID]) {
			return zero, errors.New("MongoDB native family MySQL ordinary lookup differs from its current and historical child roster")
		}
		for nodeID, node := range run.Nodes {
			if node != nil && node.ChildRunID != "" {
				link := runs[node.ChildRunID].ExecutionContext
				if link.ParentRunID != run.ID || link.ParentNodeID != nodeID {
					return zero, errors.New("MongoDB native family MySQL ordinary node read contains an unrelated current child")
				}
			}
		}
	}

	dispatches, err := readMySQLFamilyDispatches(ctx, tx, store, project, runs, writer)
	if err != nil || len(dispatches) == 0 {
		return zero, errors.New("MongoDB native family MySQL ordinary dispatch replay differs from its verified rows")
	}
	if err := checkMySQLFamilyAttemptAttachment(store, project, ids, runs, attempts, dispatches); err != nil {
		return zero, err
	}
	result := MySQLMongoNativeFamilyReadback{Kind: "mongodb-mysql-native-family-readback", Version: 1, ProjectID: project,
		VerifiedStageSHA256: stageSHA256, CandidateIdentitySHA256: stage.CandidateIdentitySHA256,
		Runs: len(ids), Dispatches: stage.Counts["run_dispatch_keys"]}
	for _, attempt := range attempts {
		if attempt.Current {
			result.NativeCurrentChildren++
		} else {
			result.NativeHistoricalChildren++
		}
		if err := writer.Encode(attempt); err != nil {
			return zero, err
		}
	}
	result.RunReadbackSHA256 = hex.EncodeToString(digest.Sum(nil))
	return result, nil
}

func readMySQLFamilyRunIdentities(ctx context.Context, tx *sql.Tx) ([]mysqlFamilyRunIdentity, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, quota_parent_run_id FROM runs ORDER BY CAST(id AS BINARY)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []mysqlFamilyRunIdentity
	for rows.Next() {
		var item mysqlFamilyRunIdentity
		if err := rows.Scan(&item.id, &item.parent); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func readMySQLFamilyChildAttempts(ctx context.Context, tx *sql.Tx) ([]mysqlFamilyChildAttempt, error) {
	rows, err := tx.QueryContext(ctx, `SELECT child_run_id, parent_run_id, parent_node_id, project_id, workflow_id, workspace_run_id,
		attempt, parent_attempt, created_at, current_attachment FROM `+executionstorage.MongoMySQLNativeFamilyAttemptsTable+` ORDER BY CAST(child_run_id AS BINARY)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []mysqlFamilyChildAttempt
	for rows.Next() {
		var item mysqlFamilyChildAttempt
		if err := rows.Scan(&item.Child, &item.Parent, &item.Node, &item.Project, &item.Workflow, &item.Workspace,
			&item.Attempt, &item.ParentAttempt, &item.CreatedAt, &item.Current); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func readMySQLFamilyDispatches(ctx context.Context, tx *sql.Tx, store *RunsRepo, project string,
	runs map[string]domain.Run, writer *json.Encoder,
) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT project_id, dispatch_key, fingerprint, run_id, created_at FROM run_dispatch_keys
		ORDER BY CAST(project_id AS BINARY), CAST(dispatch_key AS BINARY)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var commands []runDispatchRow
	for rows.Next() {
		var command runDispatchRow
		if err := rows.Scan(&command.ProjectID, &command.DispatchKey, &command.Fingerprint, &command.RunID, &command.CreatedAt); err != nil {
			return nil, err
		}
		commands = append(commands, command)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	keyed := make(map[string]bool)
	for _, command := range commands {
		if command.ProjectID != project || command.DispatchKey == "" || command.CreatedAt.IsZero() {
			return nil, errors.New("unexpected family dispatch project or key")
		}
		run, err := store.RunForDispatch(project, command.DispatchKey, command.Fingerprint)
		switch {
		case command.RunID == "" && errors.Is(err, runstore.ErrRunDispatchSealed):
		case command.RunID != "" && runs[command.RunID].ID == "" && errors.Is(err, runstore.ErrRunDispatchDeleted):
		case err == nil && run.ID == command.RunID && run.ID != "" && run.ExecutionContext.ParentRunID == "" && !keyed[run.ID]:
			keyed[run.ID] = true
		default:
			return nil, errors.New("unexpected family dispatch replay")
		}
		if err := writer.Encode(command); err != nil {
			return nil, err
		}
	}
	return keyed, nil
}

func checkMySQLFamilyAttemptAttachment(store *RunsRepo, project string, ids []mysqlFamilyRunIdentity, runs map[string]domain.Run,
	attempts []mysqlFamilyChildAttempt, keyed map[string]bool,
) error {
	byChild := make(map[string]mysqlFamilyChildAttempt, len(attempts))
	for _, attempt := range attempts {
		byChild[attempt.Child] = attempt
	}
	workspaces := make(map[string]bool)
	for _, attempt := range attempts {
		child, parent, root := runs[attempt.Child], runs[attempt.Parent], runs[attempt.Workspace]
		scope, rootScope := child.ExecutionContext, root.ExecutionContext
		node := parent.Nodes[attempt.Node]
		position, present := slices.BinarySearchFunc(ids, attempt.Child, func(item mysqlFamilyRunIdentity, id string) int {
			return strings.Compare(item.id, id)
		})
		if child.ID == "" || parent.ID == "" || root.ID == "" || node == nil || attempt.Project != project ||
			!present || !ids[position].parent.Valid || ids[position].parent.String != attempt.Parent ||
			scope.ProjectID != project || scope.RunID != child.ID || scope.ParentRunID != parent.ID || scope.ParentNodeID != attempt.Node ||
			child.WorkflowID != attempt.Workflow || !child.CreatedAt.Equal(attempt.CreatedAt) || scope.WorkspaceRunID != root.ID ||
			rootScope.ProjectID != project || rootScope.ParentRunID != "" || !keyed[root.ID] || keyed[child.ID] ||
			!rootScope.ExecutionPinned || !scope.ExecutionPinned || rootScope.ExecutionMode != domain.ExecutionModeRunner || scope.ExecutionMode != rootScope.ExecutionMode ||
			rootScope.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared || scope.RunnerWorkspaceLayout != rootScope.RunnerWorkspaceLayout ||
			scope.ExecutionRunnerID != rootScope.ExecutionRunnerID || root.WorkspaceCleanedAt.IsZero() ||
			attempt.Attempt <= 0 || attempt.ParentAttempt != node.Attempt || attempt.Attempt > node.Attempt || attempt.Current != (node.ChildRunID == child.ID) {
			return errors.New("MongoDB native family MySQL ordinary reads differ from the exact child attempt and workspace receipt")
		}
		if !mySQLNativeFamilyReachesWorkspace(child.ID, root.ID, byChild) {
			return errors.New("MongoDB native family MySQL readback cannot connect the child ancestry to its dispatch root")
		}
		if !slices.ContainsFunc(parent.WorkflowSnapshot.Nodes, func(definition domain.WorkflowNode) bool {
			return definition.ID == node.NodeID && definition.Type == "sop" && strings.TrimSpace(definition.SOPWorkflowID) == child.WorkflowID
		}) || (!attempt.Current && node.ChildRunID != "" && byChild[node.ChildRunID].Attempt <= attempt.Attempt) {
			return errors.New("MongoDB native family MySQL child readback has a wrong SOP definition or historical attempt order")
		}
		if !workspaces[root.ID] {
			found, err := store.HasWorkspaceSOPRuns(root.ID)
			if err != nil || !found {
				return errors.New("MongoDB native family MySQL ordinary workspace lookup lost its settled consumers")
			}
			workspaces[root.ID] = true
		}
		if err := store.RequireRunRestartable(child.ID); !errors.Is(err, runstore.ErrRunDispatchClosed) {
			return errors.New("MongoDB native family MySQL ordinary reads do not preserve the original dispatch restart fence")
		}
	}
	return nil
}

func mySQLNativeFamilyReachesWorkspace(childID, rootID string, receipts map[string]mysqlFamilyChildAttempt) bool {
	seen := make(map[string]bool)
	for id := childID; id != rootID; {
		attempt := receipts[id]
		if attempt.Parent == "" || attempt.Workspace != rootID || seen[id] {
			return false
		}
		seen[id] = true
		id = attempt.Parent
	}
	return true
}
