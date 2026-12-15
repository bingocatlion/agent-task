// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
)

type reverseFixtureIssueDispatchHistory struct {
	attempts []reverseFixtureIssueDispatchAttempt
	tasks    []reverseFixtureIssueDispatchTask
}

type reverseFixtureIssueDispatchAttempt struct {
	task, issue, project, workflow, state, run, reason, finished, reservation string
	generation, sequence, actor                                               int64
}

type reverseFixtureIssueDispatchTask struct {
	id, issue, run, status, payload string
	created, updated                time.Time
}

func readReverseFixtureIssueDispatchHistory(t *testing.T, db *sql.DB, schema string) reverseFixtureIssueDispatchHistory {
	t.Helper()
	ctx := t.Context()
	var result reverseFixtureIssueDispatchHistory
	attempts, err := db.QueryContext(ctx, `SELECT task_id, generation, issue_id, issue_sequence, project_id, workflow_id, state,
		run_id, actor_id, reason, finished_at, reservation FROM `+schema+`issue_dispatch_attempts ORDER BY task_id, generation`)
	if err != nil {
		t.Fatalf("read physical Issue dispatch ledger: %v", err)
	}
	defer attempts.Close()
	for attempts.Next() {
		var row reverseFixtureIssueDispatchAttempt
		var reservation []byte
		if err := attempts.Scan(&row.task, &row.generation, &row.issue, &row.sequence, &row.project, &row.workflow,
			&row.state, &row.run, &row.actor, &row.reason, &row.finished, &reservation); err != nil {
			t.Fatalf("read physical Issue dispatch attempt: %v", err)
		}
		row.reservation = reverseFixtureIssueDispatchJSON(t, reservation)
		result.attempts = append(result.attempts, row)
	}
	if err := attempts.Err(); err != nil {
		t.Fatalf("read complete Issue dispatch ledger: %v", err)
	}
	tasks, err := db.QueryContext(ctx, `SELECT id, issue_id, run_id, status, payload, created_at, updated_at FROM `+schema+`tasks ORDER BY id`)
	if err != nil {
		t.Fatalf("read physical Issue dispatch Tasks: %v", err)
	}
	defer tasks.Close()
	for tasks.Next() {
		var row reverseFixtureIssueDispatchTask
		var payload []byte
		if err := tasks.Scan(&row.id, &row.issue, &row.run, &row.status, &payload, &row.created, &row.updated); err != nil {
			t.Fatalf("read physical Issue dispatch Task: %v", err)
		}
		row.payload, row.created, row.updated = reverseFixtureIssueDispatchJSON(t, payload), row.created.UTC(), row.updated.UTC()
		result.tasks = append(result.tasks, row)
	}
	if err := tasks.Err(); err != nil {
		t.Fatalf("read complete Issue dispatch Tasks: %v", err)
	}
	return result
}

func reverseFixtureIssueDispatchJSON(t *testing.T, payload []byte) string {
	t.Helper()
	var object map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&object); err != nil {
		t.Fatal("invalid Issue dispatch fixture JSON")
	}
	canonical, err := json.Marshal(object)
	if err != nil {
		t.Fatal("Issue dispatch fixture JSON could not be re-encoded")
	}
	return string(canonical)
}

func assertReverseFixtureIssueDispatchHistory(t *testing.T, source, candidate reverseFixtureIssueDispatchHistory,
	postgresAbandonment issuestore.DispatchReservationAbandonReceipt,
) {
	t.Helper()
	if len(source.attempts) != 5 || len(source.tasks) != 3 || !slices.Equal(source.attempts, candidate.attempts) ||
		!slices.Equal(source.tasks, candidate.tasks) {
		t.Fatalf("candidate did not preserve exact native Issue dispatch Attempts and Tasks: expected %d/%d, observed %d/%d",
			len(source.attempts), len(source.tasks), len(candidate.attempts), len(candidate.tasks))
	}
	var oldAbandonment, newAbandonment, started, retired, linkedTask bool
	for _, attempt := range candidate.attempts {
		switch attempt.task {
		case postgresAbandonment.TaskID:
			oldAbandonment = oldAbandonment || attempt.generation == 1 && attempt.state == "abandoned" && attempt.actor == 41 &&
				attempt.finished == batchIssueDispatchFinishedAt && attempt.reason == batchIssueDispatchReason &&
				bytes.Contains([]byte(attempt.reservation), []byte(`"legacyNumber":9007199254740993`))
			newAbandonment = newAbandonment || attempt.generation == postgresAbandonment.Generation && attempt.state == "abandoned" &&
				attempt.issue == postgresAbandonment.IssueID && attempt.sequence == 2 && attempt.actor == postgresAbandonment.ActorID &&
				attempt.reason == postgresAbandonment.Reason && attempt.finished == postgresAbandonment.AbandonedAt.Format(time.RFC3339Nano)
		case "batch-fixture-linked-task":
			started = started || attempt.generation == 2 && attempt.sequence == 2 && attempt.state == "started" && attempt.run == "batch-fixture-root"
		case "batch-fixture-retired-task":
			retired = attempt.generation == 0 && attempt.state == "abandoned" && attempt.issue == "batch-fixture-retired-issue"
		}
	}
	for _, task := range candidate.tasks {
		if task.id == "batch-fixture-retired-task" {
			t.Fatal("candidate recreated a Task for a retired Issue dispatch attempt")
		}
		linkedTask = linkedTask || task.id == "batch-fixture-linked-task" && task.issue == "batch-fixture-issue" &&
			task.run == "batch-fixture-root" && task.status == "completed" &&
			bytes.Contains([]byte(task.payload), []byte(`"legacyNumber":9007199254740993`))
	}
	if !oldAbandonment || !newAbandonment || !started || !retired || !linkedTask {
		t.Fatal("candidate lost an original or PostgreSQL-originated dispatch receipt or its Task association")
	}
}

func assertReverseIssueDispatchReceiptPrivacy(t *testing.T, output []byte) {
	t.Helper()
	for _, text := range []string{batchIssueDispatchReason, batchPostgresIssueDispatchReason, "historical deletion", "legacyNumber"} {
		if bytes.Contains(output, []byte(text)) {
			t.Fatal("reverse migration receipt exposed a private Issue dispatch field")
		}
	}
}

func assertReverseRuntimeIssueDispatch(t *testing.T, dsn string, postgresAbandonment issuestore.DispatchReservationAbandonReceipt) {
	t.Helper()
	ctx := t.Context()
	store, err := repo.OpenMySQLExecution(ctx, dsn)
	if err != nil {
		t.Fatal("open the authorized candidate runtime repository for Issue dispatch recovery")
	}
	defer store.Close()
	recovery, ok := repo.NewSQLIssueDispatchReservationRecovery(store.ProjectsRepo, store.IssuesRepo, store.RunsRepo)
	if !ok {
		t.Fatal("candidate runtime lacks Issue dispatch recovery")
	}
	linked, err := recovery.RecoverIssueDispatchReservation(ctx, issuestore.DispatchReservationRecoveryRequest{
		ProjectID: postgresAbandonment.ProjectID, IssueID: "batch-fixture-issue", TaskID: "batch-fixture-linked-task", ActorID: postgresAbandonment.ActorID,
	})
	if err != nil || linked.DispatchGeneration != 2 || linked.RunID != "batch-fixture-root" || linked.Status != "completed" {
		t.Fatalf("candidate runtime did not recover the original started Task: %v", err)
	}
	abandoner := recovery.(issuestore.DispatchReservationAbandoner)
	request := issuestore.DispatchReservationAbandonRequest{
		DispatchReservationRecoveryRequest: issuestore.DispatchReservationRecoveryRequest{
			ProjectID: postgresAbandonment.ProjectID, IssueID: postgresAbandonment.IssueID, TaskID: postgresAbandonment.TaskID, ActorID: postgresAbandonment.ActorID,
		},
		ExpectedGeneration: 1, Reason: batchIssueDispatchReason,
	}
	original, err := abandoner.AbandonIssueDispatchReservation(ctx, request)
	if err != nil || original.Generation != 1 || original.AbandonedAt.Format(time.RFC3339Nano) != batchIssueDispatchFinishedAt {
		t.Fatalf("candidate runtime did not replay the original MySQL abandonment: %v", err)
	}
	request.ExpectedGeneration, request.Reason = postgresAbandonment.Generation, postgresAbandonment.Reason
	replayed, err := abandoner.AbandonIssueDispatchReservation(ctx, request)
	if err != nil || replayed != postgresAbandonment {
		t.Fatalf("candidate runtime did not replay the exact PostgreSQL abandonment: %v", err)
	}
	current, found := store.Task(postgresAbandonment.TaskID)
	if !found || !issuestore.IsAbandonedDispatch(current) {
		t.Fatal("candidate runtime could not read the migrated abandoned Task")
	}
	next, created, err := store.ReserveIssueDispatchAttempt(ctx, domain.Task{
		ID: current.ID, IssueID: current.IssueID, WorkflowID: current.WorkflowID, Status: "queued",
	}, postgresAbandonment.ProjectID)
	if err != nil || !created || next.ID != current.ID || next.DispatchGeneration != postgresAbandonment.Generation+1 ||
		!next.CreatedAt.Equal(current.CreatedAt) {
		t.Fatalf("candidate runtime could not continue the migrated Issue dispatch generation: %v", err)
	}
}
