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
	"strings"

	"agentflow/internal/domain"
)

type MySQLMigrationRootRun struct {
	ID                 string         `json:"-"`
	Kind               sql.NullString `json:"-"`
	WorkflowID         string         `json:"-"`
	Status             string         `json:"-"`
	QuotaBucket        sql.NullString `json:"-"`
	QuotaProjectID     sql.NullString `json:"-"`
	QuotaParentRunID   sql.NullString `json:"-"`
	QuotaExempt        sql.NullBool   `json:"-"`
	AdmissionState     sql.NullString `json:"-"`
	QueueEnteredAt     sql.NullTime   `json:"-"`
	Revision           sql.NullInt64  `json:"-"`
	Input              sql.NullString `json:"-"`
	HumanContext       sql.NullString `json:"-"`
	CancelRequested    sql.NullBool   `json:"-"`
	PauseRequested     sql.NullBool   `json:"-"`
	SandboxID          sql.NullString `json:"-"`
	Repositories       []byte         `json:"-"`
	Repository         []byte         `json:"-"`
	Snapshot           []byte         `json:"-"`
	ExecutionContext   []byte         `json:"-"`
	Usage              []byte         `json:"-"`
	ToolCalls          sql.NullInt64  `json:"-"`
	TelemetrySequence  sql.NullInt64  `json:"-"`
	LogSequence        sql.NullInt64  `json:"-"`
	Generation         sql.NullInt64  `json:"-"`
	WorkspaceCleanedAt sql.NullTime   `json:"-"`
	CreatedAt          sql.NullTime   `json:"-"`
	UpdatedAt          sql.NullTime   `json:"-"`
}

type MySQLMigrationRootNode struct {
	RunID   string `json:"-"`
	NodeID  string `json:"-"`
	Status  string `json:"-"`
	Attempt int    `json:"-"`
	Payload []byte `json:"-"`
}

type MySQLMigrationRootEvent struct {
	RunID     string         `json:"-"`
	Sequence  int64          `json:"-"`
	ID        string         `json:"-"`
	NodeID    sql.NullString `json:"-"`
	Type      string         `json:"-"`
	Message   sql.NullString `json:"-"`
	Payload   []byte         `json:"-"`
	Timestamp sql.NullTime   `json:"-"`
}

type MySQLMigrationRootObservation struct {
	RunID    string `json:"-"`
	Sequence int64  `json:"-"`
	Payload  []byte `json:"-"`
}

func readMySQLMigrationRootRun(ctx context.Context, tx *sql.Tx, projectID, runID string, identity MySQLDispatchAuditRun, family *mysqlMigrationFamilyMember, issueTask issueDispatchMigrationTask) (MySQLMigrationRootRun, error) {
	var run MySQLMigrationRootRun
	err := tx.QueryRowContext(ctx, `SELECT id, kind, workflow_id, status, quota_bucket, quota_project_id, quota_parent_run_id,
		quota_exempt, admission_state, queue_entered_at, revision, input, human_context, cancel_requested, pause_requested,
		sandbox_id, repositories, repository, CAST(snapshot AS CHAR CHARACTER SET utf8mb4), execution_context, usage_json,
		tool_calls, telemetry_sequence, log_sequence, execution_generation, workspace_cleaned_at, created_at, updated_at
		FROM runs WHERE id = ?`, runID).Scan(&run.ID, &run.Kind, &run.WorkflowID, &run.Status, &run.QuotaBucket,
		&run.QuotaProjectID, &run.QuotaParentRunID, &run.QuotaExempt, &run.AdmissionState, &run.QueueEnteredAt, &run.Revision,
		&run.Input, &run.HumanContext, &run.CancelRequested, &run.PauseRequested, &run.SandboxID, &run.Repositories, &run.Repository,
		&run.Snapshot, &run.ExecutionContext, &run.Usage, &run.ToolCalls, &run.TelemetrySequence, &run.LogSequence, &run.Generation,
		&run.WorkspaceCleanedAt, &run.CreatedAt, &run.UpdatedAt)
	if err != nil {
		return run, fmt.Errorf("read original MySQL run header: %w", err)
	}
	if run.ID != runID || run.WorkflowID != identity.WorkflowID || run.Status != identity.Status || !domain.TerminalRunStatus(run.Status) ||
		strings.TrimSpace(run.Status) != run.Status || !run.CreatedAt.Valid || !run.UpdatedAt.Valid ||
		run.CreatedAt.Time.IsZero() || run.UpdatedAt.Time.IsZero() || run.Revision.Int64 < 0 ||
		run.QueueEnteredAt.Valid && run.QueueEnteredAt.Time.IsZero() || run.WorkspaceCleanedAt.Valid && run.WorkspaceCleanedAt.Time.IsZero() {
		return run, errors.New("MySQL run header has inconsistent identity, revision, or timestamps")
	}
	for _, field := range []struct{ name, value string }{
		{"runs.id", run.ID}, {"runs.kind", run.Kind.String}, {"runs.workflow_id", run.WorkflowID}, {"runs.status", run.Status},
		{"runs.quota_bucket", run.QuotaBucket.String}, {"runs.quota_project_id", run.QuotaProjectID.String},
		{"runs.admission_state", run.AdmissionState.String}, {"runs.quota_parent_run_id", run.QuotaParentRunID.String}, {"runs.input", run.Input.String},
		{"runs.human_context", run.HumanContext.String}, {"runs.sandbox_id", run.SandboxID.String},
	} {
		if err := checkMySQLMigrationText(field.name, field.value); err != nil {
			return run, err
		}
	}
	for _, field := range []struct {
		name     string
		value    []byte
		shape    byte
		required bool
	}{
		{"runs.snapshot", run.Snapshot, '{', true}, {"runs.execution_context", run.ExecutionContext, '{', true},
		{"runs.repositories", run.Repositories, '[', false}, {"runs.repository", run.Repository, '{', false},
		{"runs.usage_json", run.Usage, '{', false},
	} {
		if err := checkMySQLMigrationJSON(field.name, field.value, field.shape, field.required); err != nil {
			return run, err
		}
	}
	var execution domain.TelemetryContext
	var workflow domain.WorkflowDefinition
	if json.Unmarshal(run.ExecutionContext, &execution) != nil || json.Unmarshal(run.Snapshot, &workflow) != nil ||
		(execution.RunID != "" && execution.RunID != run.ID) || (execution.WorkflowID != "" && execution.WorkflowID != run.WorkflowID) ||
		(execution.ProjectID != "" && execution.ProjectID != projectID) || execution.ResponsibleUserID != identity.ResponsibleUserID ||
		workflow.ID != run.WorkflowID {
		return run, errors.New("MySQL run has conflicting original graph or execution identity")
	}
	if run.Kind.String == domain.RunKindWorkspace || family == nil && (run.QuotaParentRunID.String != "" || execution.ParentRunID != "" ||
		execution.ParentNodeID != "" || execution.WorkspaceRunID != "") {
		return run, errors.New("MySQL settled root has a parent or workspace dependency outside this stage")
	}
	if family != nil && (family.parent != execution.ParentRunID || family.parentNode != execution.ParentNodeID ||
		family.workspace != execution.WorkspaceRunID) {
		return run, errors.New("MySQL run family references disagree with the original run header")
	}
	if !matchesMySQLMigrationIssueDispatchTask(run.ID, execution, issueTask) {
		return run, errors.New("MySQL settled Run lacks its verified Issue dispatch Task")
	}
	if execution.ScheduleJobID != "" || execution.SharedScheduleID != "" || execution.BotOriginID != "" ||
		execution.Purpose != "" || execution.EvolutionReplayID != "" || len(execution.EvolutionCanaryIDs) != 0 || workflow.Preview != nil ||
		workflow.SOPCheckpoint != nil {
		return run, errors.New("MySQL settled root references an external execution dependency outside this stage")
	}
	if family == nil {
		if err := checkMySQLMigrationRootRunnerCleanup(ctx, tx, run, execution.ExecutionRunnerID); err != nil {
			return run, err
		}
	}
	return run, nil
}

func matchesMySQLMigrationIssueDispatchTask(runID string, execution domain.TelemetryContext, task issueDispatchMigrationTask) bool {
	if execution.TaskID == "" {
		// A linked root must carry the Task ID. Descendants can omit it.
		return task.ID == "" || task.RunID != runID
	}
	return execution.TaskID == task.ID && execution.IssueID == task.IssueID
}

func checkMySQLMigrationRootRunnerCleanup(ctx context.Context, tx *sql.Tx, run MySQLMigrationRootRun, runnerID string) error {
	if runnerID == "" {
		if run.SandboxID.String != "" && !run.WorkspaceCleanedAt.Valid {
			return errors.New("MySQL settled root still has a sandbox cleanup dependency")
		}
		return nil
	}
	if !run.WorkspaceCleanedAt.Valid {
		return errors.New("MySQL settled root lacks Runner workspace cleanup evidence")
	}
	var pending bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runners WHERE id = ?)
		AND NOT EXISTS (SELECT 1 FROM runner_tasks WHERE runner_id = ? AND status = ?
			AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.runId')) = ? AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.action')) = ?)`,
		runnerID, runnerID, domain.RunnerTaskSuccess, run.ID, domain.RunnerTaskActionCleanupRun).Scan(&pending)
	if err != nil {
		return fmt.Errorf("check MySQL Runner workspace cleanup evidence: %w", err)
	}
	if pending {
		return errors.New("MySQL settled root cleanup has no success receipt from its registered Runner")
	}
	return nil
}

func readMySQLMigrationRootRows(ctx context.Context, tx *sql.Tx, root *MySQLSettledMigrationRoot) error {
	digest := sha256.Sum256(root.Run.Snapshot)
	if hex.EncodeToString(digest[:]) != root.sourceGraphDigest {
		return errors.New("MySQL original run graph digest conflicts with its source evidence")
	}
	if _, err := readMySQLMigrationApprovals(ctx, tx, root.Run.ID); err != nil {
		return fmt.Errorf("validate MySQL settled root approval records: %w", err)
	}
	var err error
	var children map[string]string
	if root.family != nil {
		children = root.family.currentChildren
	}
	root.Nodes, err = readMySQLMigrationRootNodes(ctx, tx, root.Run.ID, children)
	if err != nil {
		return err
	}
	root.Events, err = readMySQLMigrationRootEvents(ctx, tx, root.Run.ID)
	if err != nil {
		return err
	}
	root.sourceLogSequence = root.Run.LogSequence
	root.LogCount, err = walkMySQLMigrationRootLogs(ctx, tx, root.sourceRunID, root.sourceProjectID, root.sourceLogSequence, nil)
	if err != nil {
		return err
	}
	root.Telemetry, err = readMySQLMigrationRootTelemetry(ctx, tx, root.Run.ID, root.Project.ID)
	if err != nil {
		return err
	}
	root.Artifacts, root.artifactProofs, err = readMySQLMigrationRootArtifacts(ctx, tx, root.Run.ID)
	return err
}

func readMySQLMigrationRootNodes(ctx context.Context, tx *sql.Tx, runID string, children map[string]string) ([]MySQLMigrationRootNode, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, node_id, status, attempt, payload FROM run_nodes
		WHERE run_id = ? ORDER BY CAST(node_id AS BINARY)`, runID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL settled root nodes: %w", err)
	}
	defer rows.Close()
	nodes := make([]MySQLMigrationRootNode, 0)
	for rows.Next() {
		var node MySQLMigrationRootNode
		if err := rows.Scan(&node.RunID, &node.NodeID, &node.Status, &node.Attempt, &node.Payload); err != nil {
			return nil, err
		}
		if err := checkMySQLMigrationJSON("run_nodes.payload", node.Payload, '{', true); err != nil {
			return nil, err
		}
		var packed domain.NodeRun
		if json.Unmarshal(node.Payload, &packed) != nil || node.RunID != runID || node.NodeID == "" || packed.NodeID != node.NodeID ||
			packed.Status != node.Status || node.Status == "" || packed.Attempt != node.Attempt || node.Attempt < 0 || packed.ChildRunID != children[node.NodeID] {
			return nil, errors.New("MySQL settled root node has conflicting identity, state, or child")
		}
		nodes = append(nodes, node)
	}
	return nodes, rows.Err()
}

func readMySQLMigrationRootEvents(ctx context.Context, tx *sql.Tx, runID string) ([]MySQLMigrationRootEvent, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, seq, event_id, node_id, type, message, payload, ts FROM run_events
		WHERE run_id = ? ORDER BY seq`, runID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL settled root events: %w", err)
	}
	defer rows.Close()
	events := make([]MySQLMigrationRootEvent, 0)
	for rows.Next() {
		var event MySQLMigrationRootEvent
		if err := rows.Scan(&event.RunID, &event.Sequence, &event.ID, &event.NodeID, &event.Type, &event.Message, &event.Payload, &event.Timestamp); err != nil {
			return nil, err
		}
		if event.RunID != runID || event.Sequence < 0 || event.ID == "" || event.Type == "" || event.Timestamp.Valid && event.Timestamp.Time.IsZero() {
			return nil, errors.New("MySQL settled root event has invalid physical identity")
		}
		for _, field := range []struct{ name, value string }{
			{"run_events.event_id", event.ID}, {"run_events.node_id", event.NodeID.String}, {"run_events.type", event.Type}, {"run_events.message", event.Message.String},
		} {
			if err := checkMySQLMigrationText(field.name, field.value); err != nil {
				return nil, err
			}
		}
		if err := checkMySQLMigrationJSON("run_events.payload", event.Payload, '{', false); err != nil {
			return nil, err
		}
		if len(event.Payload) != 0 && string(event.Payload) != "null" {
			var packed domain.RunEvent
			if json.Unmarshal(event.Payload, &packed) != nil || packed.ID != event.ID || packed.RunID != runID || packed.NodeID != event.NodeID.String ||
				packed.Type != event.Type || packed.Message != event.Message.String {
				return nil, errors.New("MySQL settled root event has conflicting physical and packed identity")
			}
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

func readMySQLMigrationRootTelemetry(ctx context.Context, tx *sql.Tx, runID, projectID string) ([]MySQLMigrationRootObservation, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, seq, payload FROM run_telemetry WHERE run_id = ? ORDER BY seq`, runID)
	if err != nil {
		return nil, fmt.Errorf("read MySQL settled root telemetry: %w", err)
	}
	defer rows.Close()
	observations := make([]MySQLMigrationRootObservation, 0)
	for rows.Next() {
		var claim MySQLMigrationRootObservation
		if err := rows.Scan(&claim.RunID, &claim.Sequence, &claim.Payload); err != nil {
			return nil, err
		}
		if err := checkMySQLMigrationJSON("run_telemetry.payload", claim.Payload, '{', true); err != nil {
			return nil, err
		}
		var payload domain.TelemetryEvent
		if json.Unmarshal(claim.Payload, &payload) != nil || claim.RunID != runID || claim.Sequence <= 0 || payload.ID == "" ||
			payload.RunID != runID || payload.Sequence != claim.Sequence || (payload.Context.RunID != "" && payload.Context.RunID != runID) ||
			(payload.Context.ProjectID != "" && payload.Context.ProjectID != projectID) {
			return nil, errors.New("MySQL settled root telemetry has conflicting or out-of-scope identity")
		}
		observations = append(observations, claim)
	}
	return observations, rows.Err()
}
