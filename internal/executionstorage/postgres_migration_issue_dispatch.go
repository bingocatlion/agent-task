// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
)

// Include malformed managed Tasks and scope conflicts as evidence. Current
// Tasks for these attempts are identified by ID even when their Issue link
// has been changed. Ordinary generationless history is outside this codec.
const postgresIssueDispatchScope = `WITH scoped_issues AS (
		SELECT id FROM mantis_execution.issues WHERE project_id = $1 OR payload->>'projectId' = $1
	), scoped_tasks AS (
		SELECT id, status, payload FROM mantis_execution.tasks
		WHERE issue_id IN (SELECT id FROM scoped_issues) OR payload->>'issueId' IN (SELECT id FROM scoped_issues)
	), scoped_attempts AS (
		SELECT a.* FROM mantis_execution.issue_dispatch_attempts a
		WHERE a.project_id = $1 OR a.issue_id IN (SELECT id FROM scoped_issues) OR a.task_id IN (SELECT id FROM scoped_tasks)
	), managed_tasks AS (
		SELECT id FROM scoped_tasks WHERE status = 'abandoned' OR payload->>'status' = 'abandoned'
		OR COALESCE(payload->'dispatchGeneration', 'null'::jsonb) NOT IN ('0'::jsonb, 'null'::jsonb)
		UNION SELECT task_id FROM scoped_attempts
	) `

func readPostgresIssueDispatchMigrationLedger(ctx context.Context, target *sql.Tx, projectID string) (issueDispatchMigrationLedger, error) {
	var ledger issueDispatchMigrationLedger
	rows, err := target.QueryContext(ctx, postgresIssueDispatchScope+`SELECT task_id, generation, issue_id, issue_sequence,
		project_id, workflow_id, state, run_id, actor_id, reason, finished_at, reservation
		FROM scoped_attempts ORDER BY task_id COLLATE "C", generation`, projectID)
	if err != nil {
		return ledger, postgresMigrationStageError("read PostgreSQL Issue dispatch attempts", err)
	}
	defer rows.Close()
	for rows.Next() {
		var entry issueDispatchMigrationAttempt
		if err := rows.Scan(&entry.TaskID, &entry.Generation, &entry.IssueID, &entry.IssueSequence, &entry.ProjectID,
			&entry.WorkflowID, &entry.State, &entry.RunID, &entry.ActorID, &entry.Reason, &entry.FinishedAt, &entry.Reservation); err != nil {
			return ledger, postgresMigrationStageError("decode PostgreSQL Issue dispatch attempt", err)
		}
		ledger.Attempts = append(ledger.Attempts, entry)
	}
	if err := rows.Err(); err != nil {
		return ledger, postgresMigrationStageError("stream PostgreSQL Issue dispatch attempts", err)
	}
	rows, err = target.QueryContext(ctx, postgresIssueDispatchScope+`SELECT id, issue_id, run_id, status, payload, created_at, updated_at
		FROM mantis_execution.tasks WHERE id IN (SELECT id FROM managed_tasks) ORDER BY id COLLATE "C"`, projectID)
	if err != nil {
		return ledger, postgresMigrationStageError("read PostgreSQL Issue dispatch Tasks", err)
	}
	defer rows.Close()
	for rows.Next() {
		var task issueDispatchMigrationTask
		if err := rows.Scan(&task.ID, &task.IssueID, &task.RunID, &task.Status, &task.Payload, &task.CreatedAt, &task.UpdatedAt); err != nil {
			return ledger, postgresMigrationStageError("decode PostgreSQL Issue dispatch Task", err)
		}
		ledger.Tasks = append(ledger.Tasks, task)
	}
	if err := rows.Err(); err != nil {
		return ledger, postgresMigrationStageError("stream PostgreSQL Issue dispatch Tasks", err)
	}
	return ledger, nil
}

func postgresIssueDispatchMigrationExists(ctx context.Context, target *sql.Tx, projectID string) (bool, error) {
	var exists bool
	err := target.QueryRowContext(ctx, postgresIssueDispatchScope+`SELECT EXISTS (SELECT 1 FROM scoped_attempts)
		OR EXISTS (SELECT 1 FROM managed_tasks)`, projectID).Scan(&exists)
	if err != nil {
		return false, postgresMigrationStageError("check PostgreSQL project Issue dispatch history", err)
	}
	return exists, nil
}

func checkPostgresIssueDispatchMigrationCollisions(ctx context.Context, target *sql.Tx, project *mysqlFrozenMigrationProject) error {
	collision, err := postgresIssueDispatchMigrationExists(ctx, target, project.project.ID)
	if err != nil {
		return err
	}
	if collision {
		return errors.New("PostgreSQL stage already contains Issue dispatch history for the frozen project")
	}
	ids := make(map[string]struct{})
	for _, entry := range project.issueDispatch.Attempts {
		ids[entry.TaskID] = struct{}{}
	}
	for batch := range slices.Chunk(slices.Sorted(maps.Keys(ids)), migrationFamilyReferenceBatch) {
		encoded, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		err = target.QueryRowContext(ctx, `WITH selected AS (SELECT jsonb_array_elements_text($1::jsonb) AS id)
			SELECT EXISTS (SELECT 1 FROM mantis_execution.tasks WHERE id IN (SELECT id FROM selected))
			OR EXISTS (SELECT 1 FROM mantis_execution.issue_dispatch_attempts WHERE task_id IN (SELECT id FROM selected))`,
			string(encoded)).Scan(&collision)
		if err != nil {
			return postgresMigrationStageError("check PostgreSQL Issue dispatch Task ID collisions", err)
		}
		if collision {
			return errors.New("PostgreSQL stage already contains a source Issue dispatch Task ID")
		}
	}
	return nil
}

func stagePostgresIssueDispatchMigrationLedger(ctx context.Context, target *sql.Tx, project *mysqlFrozenMigrationProject) error {
	ledger := project.issueDispatch
	for _, task := range ledger.Tasks {
		if _, err := target.ExecContext(ctx, `INSERT INTO mantis_execution.tasks (id, issue_id, run_id, status, payload, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)`, task.ID, task.IssueID, task.RunID, task.Status,
			string(task.Payload), task.CreatedAt.UTC(), task.UpdatedAt.UTC()); err != nil {
			return postgresMigrationStageError("insert original PostgreSQL Issue dispatch Task", err)
		}
	}
	for _, attempt := range ledger.Attempts {
		if _, err := target.ExecContext(ctx, `INSERT INTO mantis_execution.issue_dispatch_attempts
			(task_id, generation, issue_id, issue_sequence, project_id, workflow_id, state, run_id, actor_id, reason, finished_at, reservation)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb)`, attempt.TaskID, attempt.Generation,
			attempt.IssueID, attempt.IssueSequence, attempt.ProjectID, attempt.WorkflowID, attempt.State, attempt.RunID,
			attempt.ActorID, attempt.Reason, attempt.FinishedAt, string(attempt.Reservation)); err != nil {
			return postgresMigrationStageError("insert original PostgreSQL Issue dispatch attempt", err)
		}
	}
	actual, err := readPostgresIssueDispatchMigrationLedger(ctx, target, project.project.ID)
	if err != nil {
		return err
	}
	actualDigest, err := digestIssueDispatchMigrationLedger(actual)
	if err != nil {
		return err
	}
	admittedDigest, err := digestIssueDispatchMigrationLedger(ledger)
	if err != nil {
		return err
	}
	if actualDigest != admittedDigest {
		return errors.New("PostgreSQL Issue dispatch readback differs from the original MySQL ledger")
	}
	return nil
}

func digestIssueDispatchMigrationLedger(ledger issueDispatchMigrationLedger) (string, error) {
	digest := sha256.New()
	if err := writeIssueDispatchMigrationDigest(json.NewEncoder(digest), ledger); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func verifyPostgresIssueDispatchMigrationAnchors(ctx context.Context, target *sql.Tx, project *mysqlFrozenMigrationProject) error {
	issueIDs := make(map[string]struct{})
	actors := make(map[int64]bool)
	for _, attempt := range project.issueDispatch.Attempts {
		issueIDs[attempt.IssueID] = struct{}{}
		if attempt.ActorID > 0 {
			// Retired actors can be absent in both stores. Existing accounts
			// must preserve the identity behind the stored audit actor ID.
			actors[attempt.ActorID] = false
		}
	}
	for _, issueID := range slices.Sorted(maps.Keys(issueIDs)) {
		if err := verifyPostgresIssueDispatchMigrationAnchor(ctx, target, project, issueID); err != nil {
			return err
		}
	}
	return verifyPostgresMigrationAccounts(ctx, target, project.tx, actors)
}

func verifyPostgresIssueDispatchMigrationAnchor(ctx context.Context, target *sql.Tx, project *mysqlFrozenMigrationProject, issueID string) error {
	var id string
	var projectID, title, status, kind, source, workflowID, externalID, payload sql.NullString
	var number, assignee sql.NullInt64
	var createdAt, updatedAt sql.NullTime
	err := project.tx.QueryRowContext(ctx, `SELECT id, project_id, number, title, status, kind, source, workflow_id,
		assignee_user_id, external_id, payload, created_at, updated_at FROM issues WHERE id = ?`, issueID).
		Scan(&id, &projectID, &number, &title, &status, &kind, &source, &workflowID, &assignee, &externalID, &payload, &createdAt, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return checkPostgresMigrationMatch(ctx, target, "deleted Issue dispatch anchor", `SELECT NOT EXISTS (
			SELECT 1 FROM mantis_execution.issues WHERE id = $1)`, issueID)
	}
	if err != nil || id != issueID {
		return errors.New("could not read exact MySQL Issue dispatch anchor")
	}
	return checkPostgresMigrationMatch(ctx, target, "Issue dispatch anchor", `SELECT EXISTS (
		SELECT 1 FROM mantis_execution.issues WHERE id = $1 AND project_id IS NOT DISTINCT FROM $2::text
		AND number IS NOT DISTINCT FROM $3::bigint AND title IS NOT DISTINCT FROM $4::text AND status IS NOT DISTINCT FROM $5::text
		AND kind IS NOT DISTINCT FROM $6::text AND source IS NOT DISTINCT FROM $7::text AND workflow_id IS NOT DISTINCT FROM $8::text
		AND assignee_user_id IS NOT DISTINCT FROM $9::bigint AND external_id IS NOT DISTINCT FROM $10::text
		AND payload IS NOT DISTINCT FROM $11::jsonb AND created_at IS NOT DISTINCT FROM $12::timestamptz
		AND updated_at IS NOT DISTINCT FROM $13::timestamptz)`, issueID, projectID, number, title, status, kind, source,
		workflowID, assignee, externalID, payload, mysqlMigrationPlanTime(createdAt), mysqlMigrationPlanTime(updatedAt))
}
