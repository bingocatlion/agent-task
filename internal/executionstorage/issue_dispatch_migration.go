// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	mysql "github.com/go-sql-driver/mysql"
)

type issueDispatchMigrationLedger struct {
	Attempts []issueDispatchMigrationAttempt
	Tasks    []issueDispatchMigrationTask
}

func (l issueDispatchMigrationLedger) empty() bool {
	return len(l.Attempts) == 0 && len(l.Tasks) == 0
}

type issueDispatchMigrationAttempt struct {
	TaskID, IssueID, ProjectID, WorkflowID, State, RunID, Reason, FinishedAt string
	Generation, IssueSequence, ActorID                                       int64
	Reservation                                                              json.RawMessage
}

type issueDispatchMigrationTask struct {
	ID, IssueID, RunID, Status string
	Payload                    json.RawMessage
	CreatedAt, UpdatedAt       time.Time
}

var errDispatchLedgerMigrationUnsupported = errors.New("migration route does not preserve the Issue dispatch reservation ledger")

// The two result sets use binary primary key ordering for a portable digest.
// Read through the caller's pinned snapshot so plan, freeze, and cutover all
// see the reservation, Task, and associated Run from the same instant.
func readMySQLIssueDispatchMigrationLedger(ctx context.Context, tx *sql.Tx, projectID string) (issueDispatchMigrationLedger, bool, error) {
	var ledger issueDispatchMigrationLedger
	// Legacy MySQL tables and the UTF-8 ledger may use different collations.
	// Cast identity joins to binary so aliases never stand in for an exact ID.
	rows, err := tx.QueryContext(ctx, `SELECT a.task_id,a.generation,a.issue_id,a.issue_sequence,a.project_id,a.workflow_id,
		a.state,a.run_id,a.actor_id,a.reason,a.finished_at,a.reservation,COALESCE(i.id,''),`+mysqlIssueDispatchProjectColumns+`
		FROM issue_dispatch_attempts a LEFT JOIN issues i ON CAST(i.id AS BINARY) = CAST(a.issue_id AS BINARY)
		WHERE a.project_id = ? OR `+mysqlIssueDispatchScopedIssue+` ORDER BY CAST(a.task_id AS BINARY),a.generation`,
		projectID, projectID, projectID)
	if isMissingMySQLMigrationTable(err) {
		if err := checkLegacyIssueDispatchMigrationSchema(ctx, tx); err != nil {
			return ledger, false, err
		}
		return ledger, false, nil
	}
	if err != nil {
		return ledger, false, fmt.Errorf("open MySQL Issue dispatch ledger snapshot: %w", err)
	}
	liveTasks := make(map[string]bool)
	for rows.Next() {
		var a issueDispatchMigrationAttempt
		var issueID, storedProject, payloadProject string
		if err := rows.Scan(&a.TaskID, &a.Generation, &a.IssueID, &a.IssueSequence, &a.ProjectID, &a.WorkflowID, &a.State, &a.RunID,
			&a.ActorID, &a.Reason, &a.FinishedAt, &a.Reservation, &issueID, &storedProject, &payloadProject); err != nil {
			rows.Close()
			return ledger, false, fmt.Errorf("read MySQL Issue dispatch ledger: %w", err)
		}
		if a.ProjectID != projectID || issueID != "" && (issueID != a.IssueID || !exactIssueDispatchProject(projectID, storedProject, payloadProject)) {
			rows.Close()
			return ledger, false, errors.New("MySQL Issue dispatch attempt has conflicting project scope")
		}
		ledger.Attempts = append(ledger.Attempts, a)
		if issueID != "" {
			liveTasks[a.TaskID] = true
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ledger, false, fmt.Errorf("read MySQL Issue dispatch ledger rows: %w", err)
	}
	tasks, err := readMySQLIssueDispatchMigrationTasks(ctx, tx, projectID)
	if err != nil {
		return ledger, false, err
	}
	ledger.Tasks = tasks
	for _, task := range tasks {
		delete(liveTasks, task.ID)
	}
	if len(liveTasks) != 0 {
		return ledger, false, errors.New("MySQL Issue dispatch ledger is missing the current Task for a live Issue")
	}
	return ledger, true, validateIssueDispatchMigrationLedger(projectID, ledger)
}

const mysqlIssueDispatchProjectColumns = `COALESCE(i.project_id,''),
	COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.projectId')), 'null'), '')`
const mysqlIssueDispatchScopedIssue = `CAST(i.project_id AS BINARY) = CAST(? AS BINARY)
	OR CAST(JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.projectId')) AS BINARY) = CAST(? AS BINARY)`

func exactIssueDispatchProject(projectID, stored, payload string) bool {
	if stored == "" {
		return payload == projectID
	}
	return stored == projectID && (payload == "" || payload == projectID)
}

func readMySQLIssueDispatchMigrationTasks(ctx context.Context, tx *sql.Tx, projectID string) ([]issueDispatchMigrationTask, error) {
	// Include suspicious rows even if their attempt is missing. An ordinary
	// queued Task without a Run is still in flight and cannot be copied.
	rows, err := tx.QueryContext(ctx, `SELECT t.id,t.issue_id,t.run_id,t.status,t.payload,t.created_at,t.updated_at,
		COALESCE(i.id,''),`+mysqlIssueDispatchProjectColumns+`,COALESCE(r.id,''),COALESCE(r.workflow_id,''),r.execution_context
		FROM tasks t LEFT JOIN issues i ON CAST(i.id AS BINARY) = CAST(t.issue_id AS BINARY)
		LEFT JOIN runs r ON CAST(r.id AS BINARY) = CAST(t.run_id AS BINARY)
		WHERE EXISTS (SELECT 1 FROM issue_dispatch_attempts a WHERE CAST(a.task_id AS BINARY) = CAST(t.id AS BINARY) AND a.project_id = ?)
		OR ((`+mysqlIssueDispatchScopedIssue+`) AND (t.status = 'abandoned'
			OR (t.status = 'queued' AND COALESCE(t.run_id,'') = '')
			OR JSON_EXTRACT(t.payload,'$.dispatchGeneration') IS NOT NULL))
		ORDER BY CAST(t.id AS BINARY)`, projectID, projectID, projectID)
	if err != nil {
		return nil, fmt.Errorf("open MySQL Issue dispatch Task snapshot: %w", err)
	}
	defer rows.Close()
	var tasks []issueDispatchMigrationTask
	for rows.Next() {
		var t issueDispatchMigrationTask
		var issueID, storedProject, payloadProject, runID, workflowID string
		var runContext []byte
		if err := rows.Scan(&t.ID, &t.IssueID, &t.RunID, &t.Status, &t.Payload, &t.CreatedAt, &t.UpdatedAt,
			&issueID, &storedProject, &payloadProject, &runID, &workflowID, &runContext); err != nil {
			return nil, fmt.Errorf("read MySQL Issue dispatch Task: %w", err)
		}
		if issueID != t.IssueID || issueID == "" || !exactIssueDispatchProject(projectID, storedProject, payloadProject) {
			return nil, errors.New("MySQL Issue dispatch Task has conflicting project scope")
		}
		if t.RunID != "" {
			task, err := checkedIssueDispatchMigrationTask(t.Payload, t.ID, t.IssueID, t.RunID, t.Status)
			var execution domain.TelemetryContext
			if err != nil || json.Unmarshal(runContext, &execution) != nil || runID != t.RunID ||
				workflowID != task.WorkflowID || execution.IssueID != t.IssueID || execution.TaskID != t.ID ||
				execution.ProjectID != projectID || execution.ParentRunID != "" {
				return nil, errors.New("MySQL Issue dispatch Task does not identify its original committed Run")
			}
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read MySQL Issue dispatch Task rows: %w", err)
	}
	return tasks, nil
}

func isMissingMySQLMigrationTable(err error) bool {
	var missing *mysql.MySQLError
	return errors.As(err, &missing) && missing.Number == 1146
}

func checkLegacyIssueDispatchMigrationSchema(ctx context.Context, tx *sql.Tx) error {
	var current bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mantis_execution_schema_history
		WHERE filename = '057_mantis_issue_dispatch_attempts.sql' OR version >= 3)`).Scan(&current)
	if isMissingMySQLMigrationTable(err) {
		return nil // Pre-ledger sources also predate the audited SQL plan.
	}
	if err != nil {
		return fmt.Errorf("check MySQL release history for Issue dispatch ledger: %w", err)
	}
	if current {
		return errors.New("audited MySQL Issue dispatch reservation ledger is missing")
	}
	return nil
}

func validateIssueDispatchMigrationLedger(projectID string, ledger issueDispatchMigrationLedger) error {
	latest := make(map[string]issueDispatchMigrationAttempt, len(ledger.Tasks))
	sequences := make(map[string]map[int64]bool)
	historicalCreated := make(map[string]time.Time, len(ledger.Tasks))
	for _, a := range ledger.Attempts {
		reserved, err := checkedIssueDispatchMigrationTask(a.Reservation, a.TaskID, a.IssueID, "", "queued")
		if err != nil || reserved.WorkflowID != a.WorkflowID || reserved.DispatchGeneration != a.Generation ||
			a.TaskID == "" || a.IssueID == "" || a.ProjectID != projectID || a.WorkflowID == "" ||
			a.Generation < 0 || a.IssueSequence < 0 || (a.Generation == 0) != (a.IssueSequence == 0) {
			return errors.New("invalid Issue dispatch migration reservation")
		}
		if err := validateIssueDispatchMigrationAttemptState(a); err != nil {
			return err
		}
		if previous, ok := latest[a.TaskID]; ok {
			if previous.Generation >= a.Generation || a.Generation-previous.Generation != 1 ||
				previous.IssueID != a.IssueID || previous.WorkflowID != a.WorkflowID ||
				previous.IssueSequence >= a.IssueSequence || (previous.State != "released" && previous.State != "abandoned") ||
				!reserved.CreatedAt.Equal(historicalCreated[a.TaskID]) {
				return errors.New("Issue dispatch migration attempts have conflicting generations or identities")
			}
		} else if a.Generation > 1 {
			return errors.New("Issue dispatch migration is missing an earlier attempt")
		}
		latest[a.TaskID], historicalCreated[a.TaskID] = a, reserved.CreatedAt
		if a.IssueSequence != 0 {
			if sequences[a.IssueID] == nil {
				sequences[a.IssueID] = make(map[int64]bool)
			}
			if sequences[a.IssueID][a.IssueSequence] {
				return errors.New("Issue dispatch migration sequence is duplicated")
			}
			sequences[a.IssueID][a.IssueSequence] = true
		}
	}
	seen := make(map[string]bool, len(ledger.Tasks))
	for _, t := range ledger.Tasks {
		a, exists := latest[t.ID]
		payload, err := checkedIssueDispatchMigrationTask(t.Payload, t.ID, t.IssueID, t.RunID, t.Status)
		if !exists || seen[t.ID] || err != nil || t.IssueID != a.IssueID || payload.WorkflowID != a.WorkflowID ||
			payload.DispatchGeneration != a.Generation || !payload.CreatedAt.Equal(historicalCreated[t.ID]) ||
			t.CreatedAt.IsZero() || t.UpdatedAt.IsZero() || t.UpdatedAt.Before(t.CreatedAt) ||
			t.RunID != a.RunID || !validIssueDispatchMigrationTaskStatus(t.Status, a.State) {
			return errors.New("Issue dispatch migration Task does not match its recorded attempt")
		}
		seen[t.ID] = true
	}
	return nil
}

// A reverse stage can extend the ledger, but must carry every entry from
// the frozen original MySQL snapshot with the exact same outcome and payload.
func checkOriginalIssueDispatchAttempts(original, current issueDispatchMigrationLedger) error {
	type key struct {
		task       string
		generation int64
	}
	byKey := make(map[key]issueDispatchMigrationAttempt, len(current.Attempts))
	for _, attempt := range current.Attempts {
		identity := key{attempt.TaskID, attempt.Generation}
		if _, found := byKey[identity]; found {
			return errors.New("PostgreSQL reverse source duplicated an Issue dispatch attempt")
		}
		byKey[identity] = attempt
	}
	digest := func(attempt issueDispatchMigrationAttempt) (string, error) {
		return digestIssueDispatchMigrationLedger(issueDispatchMigrationLedger{Attempts: []issueDispatchMigrationAttempt{attempt}})
	}
	for _, attempt := range original.Attempts {
		replacement, found := byKey[key{attempt.TaskID, attempt.Generation}]
		if !found {
			return errors.New("PostgreSQL reverse source omitted an original MySQL Issue dispatch attempt")
		}
		before, err := digest(attempt)
		if err != nil {
			return err
		}
		after, err := digest(replacement)
		if err != nil {
			return err
		}
		if before != after {
			return errors.New("PostgreSQL reverse source changed an original MySQL Issue dispatch attempt")
		}
	}
	return nil
}

func checkedIssueDispatchMigrationTask(raw json.RawMessage, id, issueID, runID, status string) (domain.Task, error) {
	var t domain.Task
	if err := checkMySQLMigrationJSON("Issue dispatch Task", raw, '{', true); err != nil {
		return t, err
	}
	if err := json.Unmarshal(raw, &t); err != nil || t.ID != id || t.IssueID != issueID || t.RunID != runID || t.Status != status || t.CreatedAt.IsZero() {
		return t, errors.New("Issue dispatch Task payload disagrees with relational columns")
	}
	return t, nil
}

func validateIssueDispatchMigrationAttemptState(a issueDispatchMigrationAttempt) error {
	if a.State == "reserved" {
		return errors.New("Issue dispatch migration requires every source reservation to settle or be abandoned")
	}
	finished, err := time.Parse(time.RFC3339Nano, a.FinishedAt)
	if err != nil || finished.IsZero() || a.Generation == 0 && a.State != "abandoned" {
		return errors.New("Issue dispatch migration is missing an exact attempt outcome")
	}
	if err := checkMySQLMigrationText("Issue dispatch reason", a.Reason); err != nil {
		return err
	}
	switch {
	case a.State == "started" && a.RunID != "" && a.ActorID == 0 && a.Reason == "":
		return nil
	case (a.State == "failed" || a.State == "released") && a.RunID == "" && a.ActorID == 0 && a.Reason == "":
		return nil
	case a.State == "abandoned" && a.RunID == "" && a.ActorID > 0 && a.Reason != "":
		return nil
	default:
		return errors.New("Issue dispatch migration has an inconsistent attempt outcome")
	}
}

func validIssueDispatchMigrationTaskStatus(status, state string) bool {
	switch state {
	case "started":
		return status == "completed" || status == "failed" || status == "cancelled"
	case "failed":
		return status == "failed"
	case "released", "abandoned":
		return status == issuestore.TaskStatusDispatchAbandoned
	default:
		return false
	}
}

// Preserve v1 digests exactly for pre-ledger projects. JSON is normalized
// semantically across the two SQL stores without converting integers to floats.
func writeIssueDispatchMigrationDigest(records *json.Encoder, ledger issueDispatchMigrationLedger) error {
	for _, a := range ledger.Attempts {
		payload, err := issueDispatchMigrationJSON(a.Reservation)
		if err != nil {
			return err
		}
		if err := records.Encode([]any{"issue-dispatch-attempt", a.TaskID, a.Generation, a.IssueID, a.IssueSequence, a.ProjectID, a.WorkflowID,
			a.State, a.RunID, a.ActorID, a.Reason, a.FinishedAt, payload}); err != nil {
			return err
		}
	}
	for _, t := range ledger.Tasks {
		payload, err := issueDispatchMigrationJSON(t.Payload)
		if err != nil {
			return err
		}
		if err := records.Encode([]any{"issue-dispatch-task", t.ID, t.IssueID, t.RunID, t.Status, t.CreatedAt.UTC(), t.UpdatedAt.UTC(), payload}); err != nil {
			return err
		}
	}
	return nil
}

func issueDispatchMigrationJSON(raw json.RawMessage) (any, error) {
	decoded, err := decodeMySQLReverseCell("j", (*[]byte)(&raw))
	if err != nil {
		return nil, err
	}
	if err := normalizeReversePortableJSON("Issue dispatch payload", &decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}
