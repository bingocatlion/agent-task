// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	mongoDispatchOriginalTask  = "task-primary-9c24e69d939e36b8000aeb89"
	mongoDispatchRecoveryTask  = "task-primary-de295b59ef2200f087491ff2"
	mongoDispatchRecoveryIssue = "sql-issue-awaiting-recovery"
	mongoDispatchOriginalRun   = "sql-ordinary-issue-run"
	mongoDispatchFinishedAt    = "2026-10-03T09:18:07.654912345Z"
)

func TestMySQLMongoIssueDispatchHandoff(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_ISSUE_DISPATCH") == "" {
		t.Skip("requires dedicated MySQL and MongoDB fixtures and the native execution CLI")
	}
	f := prepareMySQLMongoHandoffFixture(t, "issue-dispatch")
	ctx := t.Context()
	if _, err := executionstorage.PlanMySQLMongoProjectExport(ctx, f.sourceReader, myMongoFixtureProject); err == nil ||
		!strings.Contains(err.Error(), "does not preserve the Issue dispatch reservation ledger") {
		t.Fatalf("a v1 route accepted a v2 ledger: %v", err)
	}
	ledger := f.admin.Collection("execution_issue_dispatch_attempts")
	lookup := bson.D{{Key: "_id.task_id", Value: mongoDispatchRecoveryTask}, {Key: "_id.generation", Value: int64(1)}}
	setFinished := func(value string) {
		t.Helper()
		result, err := ledger.UpdateOne(ctx, lookup, bson.D{{Key: "$set", Value: bson.D{{Key: "finished_at", Value: value}}}})
		if err != nil || result.ModifiedCount != 1 {
			t.Fatalf("change only the attempt finish timestamp: %v", err)
		}
	}
	setFinished("2026-10-03T09:18:07.654912346Z")
	if _, err := f.client.run(ctx, migrationMongoVerifyAction, f.intent.Stage, mongoMigrationInvalidFixtureSecret); err == nil {
		t.Fatal("the independent verifier accepted a one-nanosecond audit discrepancy")
	}
	f.narrowStager(t)
	const authorize = string(executionmongo.AuthorizeMySQLMongoHandoff)
	f.rejectDecision(t, authorize, f.client.source, "native candidate data differs")
	setFinished(mongoDispatchFinishedAt)
	decision, raw, err := f.decision(t, authorize, f.client.source, f.intent)
	if err != nil || !decision.RuntimeWriterAuthorized {
		t.Fatalf("the exact original issue dispatch candidate was not authorized: %v", err)
	}
	f.assertSourceFrozen(t)
	runtimeURI := f.installRuntime(t)
	authorizationSHA := fmt.Sprintf("%x", sha256.Sum256(raw))
	f.runWorker(t, runtimeURI, authorizationSHA)
	runtimeDB, _ := mongoMigrationFixtureClient(t, runtimeURI, f.intent.Candidate.Database)
	stores, _, err := executionmongo.OpenExecutionStores(ctx, runtimeDB, nil, executionmongo.MySQLMongoRuntimeIntent{
		JournalDatabase: f.intent.Candidate.JournalDatabase, CandidateIdentitySHA256: f.intent.Candidate.IdentitySHA256,
		AuthorizationSHA256: authorizationSHA,
	})
	if err != nil {
		t.Fatal(err)
	}
	api, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	completed, found, err := api.IssueDispatchTask(ctx, mongoDispatchOriginalTask)
	if err != nil || !found || completed.ProjectID != myMongoFixtureProject || completed.Task.Status != "completed" ||
		completed.Task.RunID != mongoDispatchOriginalRun || completed.Task.DispatchGeneration != 2 {
		t.Fatalf("runtime lost the completed Task or its generation: %+v %v", completed, err)
	}
	original, err := stores.Runs.RunHeader(mongoDispatchOriginalRun)
	if err != nil || original.ExecutionContext.TaskID != mongoDispatchOriginalTask || original.Status != "succeeded" {
		t.Fatalf("the original unkeyed Run lost its Task binding: %v", err)
	}
	retired, found, err := api.IssueDispatchTask(ctx, mongoDispatchRecoveryTask)
	if err != nil || !found || !issuestore.IsAbandonedDispatch(retired.Task) || retired.Task.DispatchGeneration != 1 || retired.Task.RunID != "" {
		t.Fatalf("the original settled recovery Task is missing: %+v %v", retired, err)
	}
	if _, err := runtimeDB.Collection(ledger.Name()).UpdateOne(ctx, lookup, bson.D{{Key: "$set", Value: bson.D{{Key: "state", Value: "started"}}}}); err == nil {
		t.Fatal("the authorized runtime can overwrite historical SQL attempts")
	}
}

func seedMySQLMongoIssueDispatch(t *testing.T, source *sql.DB, target *mongo.Database) {
	t.Helper()
	my := func(query string, args ...any) { t.Helper(); mysqlExecFixture(t, source, query, args...) }
	issueCreated := time.Date(2026, 10, 3, 8, 8, 7, 654000000, time.UTC)
	for _, issue := range []domain.Issue{
		{ID: myMongoFixtureIssue, ProjectID: myMongoFixtureProject, Number: 1, Title: "Previously completed SQL dispatch", Status: "todo",
			WorkflowID: myMongoFixtureWorkflow, LatestTaskID: mongoDispatchOriginalTask},
		{ID: mongoDispatchRecoveryIssue, ProjectID: myMongoFixtureProject, Number: 2, Title: "Continue the original Task", Status: "todo",
			WorkflowID: myMongoFixtureWorkflow, AssigneeUserID: myMongoFixtureUser},
	} {
		issue.CreatedAt, issue.UpdatedAt = issueCreated, issueCreated
		body, err := json.Marshal(issue)
		if err != nil {
			t.Fatal(err)
		}
		my(`INSERT INTO issues (id,project_id,number,title,status,workflow_id,assignee_user_id,payload,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)
			ON DUPLICATE KEY UPDATE number=VALUES(number),title=VALUES(title),status=VALUES(status),workflow_id=VALUES(workflow_id),
			assignee_user_id=VALUES(assignee_user_id),payload=VALUES(payload),created_at=VALUES(created_at),updated_at=VALUES(updated_at)`,
			issue.ID, issue.ProjectID, issue.Number, issue.Title, issue.Status, issue.WorkflowID, issue.AssigneeUserID, body, issue.CreatedAt, issue.UpdatedAt)
		if _, err := target.Collection("execution_issues").UpdateByID(t.Context(), issue.ID, bson.D{{Key: "$set", Value: bson.D{
			{Key: "project_id", Value: issue.ProjectID}, {Key: "number", Value: issue.Number},
			{Key: "assignee_user_id", Value: issue.AssigneeUserID}, {Key: "payload", Value: body},
		}}}, options.UpdateOne().SetUpsert(true)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := target.Collection("execution_issue_counters").InsertOne(t.Context(), bson.D{
		{Key: "_id", Value: myMongoFixtureProject}, {Key: "value", Value: 2},
	}); err != nil {
		t.Fatal(err)
	}
	my(`INSERT INTO runs (id,workflow_id,status,admission_state,revision,snapshot,execution_context,log_sequence,telemetry_sequence,created_at,updated_at)
		SELECT ?,workflow_id,status,admission_state,revision,snapshot,JSON_SET(execution_context,'$.taskId',?),0,0,created_at,updated_at
		FROM runs WHERE id = ?`, mongoDispatchOriginalRun, mongoDispatchOriginalTask, myMongoFixtureRun)
	my(`INSERT INTO run_nodes (run_id,node_id,status,attempt,payload) SELECT ?,node_id,status,attempt,payload FROM run_nodes WHERE run_id = ?`,
		mongoDispatchOriginalRun, myMongoFixtureRun)
	const created = "2026-10-03T09:08:07.654322161Z"
	payload := func(task, issue, run, status string, generation int64) []byte {
		t.Helper()
		body, err := json.Marshal(map[string]any{"id": task, "issueId": issue, "runId": run, "status": status, "dispatchMode": "primary",
			"workflowId": myMongoFixtureWorkflow, "dispatchGeneration": generation, "createdAt": created, "updatedAt": created,
			"dispatchReservedAt": created, "legacyProofNumber": int64(9007199254740993)})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for _, row := range []struct {
		task, issue, state, run, reason string
		generation, sequence, actorID   int64
	}{
		{mongoDispatchOriginalTask, myMongoFixtureIssue, "released", "", "", 1, 1, 0},
		{mongoDispatchOriginalTask, myMongoFixtureIssue, "started", mongoDispatchOriginalRun, "", 2, 2, 0},
		{mongoDispatchRecoveryTask, mongoDispatchRecoveryIssue, "abandoned", "", "recoverable attempt", 1, 1, myMongoFixtureUser},
		{"sql-retired-task", "sql-retired-issue", "abandoned", "", "historical deletion", 0, 0, myMongoFixtureUser},
	} {
		my(`INSERT INTO issue_dispatch_attempts (task_id,generation,issue_id,issue_sequence,project_id,workflow_id,state,run_id,actor_id,
			reason,finished_at,reservation) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`, row.task, row.generation, row.issue, row.sequence,
			myMongoFixtureProject, myMongoFixtureWorkflow, row.state, row.run, row.actorID, row.reason, mongoDispatchFinishedAt,
			payload(row.task, row.issue, "", "queued", row.generation))
	}
	for _, row := range []struct {
		task, issue, run, state string
		generation              int64
	}{
		{mongoDispatchOriginalTask, myMongoFixtureIssue, mongoDispatchOriginalRun, "completed", 2},
		{mongoDispatchRecoveryTask, mongoDispatchRecoveryIssue, "", "abandoned", 1},
	} {
		my(`INSERT INTO tasks (id,issue_id,run_id,status,payload,created_at,updated_at)
			VALUES (?,?,?,?,?,'2026-10-03 09:08:07.654','2026-10-03 09:18:07.655')`, row.task, row.issue, row.run, row.state,
			payload(row.task, row.issue, row.run, row.state, row.generation))
	}
}
