// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const (
	scyllaDispatchOriginalTask  = "task-primary-scylla-original"
	scyllaDispatchRecoveryTask  = "task-primary-scylla-recovery"
	scyllaDispatchRecoveryIssue = "mysql-scylla-recovery-issue"
	scyllaDispatchDeletedTask   = "task-primary-scylla-deleted"
	scyllaDispatchDeletedIssue  = "mysql-scylla-deleted-issue"
	scyllaDispatchOriginalRun   = "sql-scylla-unkeyed-issue-run"
	scyllaDispatchCreated       = "2026-10-03T09:08:07.654322161Z"
	scyllaDispatchFinished      = "2026-10-03T09:18:07.654912345Z"
)

func TestMySQLScyllaIssueDispatchHandoff(t *testing.T) {
	if os.Getenv(scyllaMigrationFixturePrefix+"ISSUE_DISPATCH") == "" {
		t.Skip("requires fresh loopback MySQL and TLS ScyllaDB fixtures and the native execution CLI")
	}
	f := prepareMySQLScyllaHandoff(t, func(f mysqlScyllaHandoffFixture) {
		seedMySQLScyllaIssueDispatch(t, f)
	})
	ctx := t.Context()
	if _, err := executionstorage.PlanMySQLMongoProjectExport(ctx, f.sourceReader, myScyllaFixtureProject); err == nil ||
		!strings.Contains(err.Error(), "does not preserve the Issue dispatch reservation ledger") {
		t.Fatalf("the v1 export accepted the v2 ledger: %v", err)
	}
	receipt, stageBytes, err := f.cli.receipt(ctx, migrationScyllaVerifyAction, f.intent.Stage, scyllaMigrationInvalidFixtureSecret)
	if err != nil || receipt.Version != executionstorage.MySQLMongoIssueDispatchExportVersion ||
		receipt.OriginalRunID != myScyllaFixtureRun || receipt.NativeIssueDispatchSHA256 == "" ||
		receipt.Counts.RootRuns != 2 || receipt.Counts.PresentDispatches != 1 || receipt.Counts.SealedDispatches != 1 ||
		receipt.Counts.DeletedDispatches != 1 || receipt.Counts.IssueDispatchAttempts != 4 || receipt.Counts.IssueDispatchTasks != 2 ||
		receipt.Counts.Logs != 2 || receipt.Counts.Telemetry != 2 || receipt.TargetWriteAuthorized {
		t.Fatalf("unexpected v2 stage receipt: %+v %v", receipt, err)
	}
	f.cli.assertExactReplay(t, f.intent.Stage, stageBytes)
	f.rejectWorker(t, f.intent.RuntimeRole, "fixture-unprovisioned", strings.Repeat("a", 64), "", "", "lacks an authorized handoff")

	ledger := f.table("mysql_issue_dispatch_imports")
	attemptID := fmt.Sprintf("%d:%s:1", len(scyllaDispatchRecoveryTask), scyllaDispatchRecoveryTask)
	attempt := f.assertIssueDispatchArchive(t, ledger, attemptID)
	tampered := bytes.Replace(attempt, []byte(scyllaDispatchFinished), []byte("2026-10-03T09:18:07.654912346Z"), 1)
	if bytes.Equal(attempt, tampered) {
		t.Fatal("the archive is missing the exact nanosecond finish timestamp")
	}
	updateAttempt := func(payload []byte) {
		t.Helper()
		f.query(t, "UPDATE "+ledger+" SET payload=? WHERE issue_id=? AND kind=1 AND entry_id=?", payload, scyllaDispatchRecoveryIssue, attemptID)
	}
	updateAttempt(tampered)
	if _, _, err := f.cli.receipt(ctx, migrationScyllaVerifyAction, f.intent.Stage, scyllaMigrationInvalidFixtureSecret); err == nil ||
		!strings.Contains(err.Error(), "native Issue dispatch ledger differs") {
		t.Fatalf("the independent verifier accepted an altered attempt: %v", err)
	}

	stager := fmt.Sprintf("%q", f.candidate.Stager)
	f.query(t, "REVOKE MODIFY ON TABLE "+ledger+" FROM "+stager)
	f.sealStaging(t)
	const authorize = string(scylladb.AuthorizeMySQLScyllaHandoff)
	f.rejectDecision(t, authorize, f.cli.source, f.intent, "native Issue dispatch ledger differs")
	f.assertDecisionRows(t, 0)
	updateAttempt(attempt)

	decision, decisionBytes, err := f.decision(ctx, authorize, f.cli.source, f.intent)
	if err != nil || decision.Intent != f.intent || !decision.RuntimeWriterAuthorized {
		t.Fatalf("the original Issue dispatch candidate was not authorized: %+v %v", decision, err)
	}
	f.assertDecisionRows(t, 1)
	f.assertReplay(t, migrationScyllaHandoffVerify, decisionBytes)
	authorization := fmt.Sprintf("%x", sha256.Sum256(decisionBytes))
	password := f.provisionWorker(t)
	updateAttempt(tampered)
	f.rejectWorker(t, f.intent.RuntimeRole, password, authorization, "", "", "native Issue dispatch ledger differs")
	updateAttempt(attempt)
	f.runWorker(t, password, authorization)

	runtime, got, err := scylladb.OpenMySQLScyllaHandoffWorker(ctx, f.candidate, f.intent.RuntimeRole, password, f.intent.Stage.TargetIdentitySHA256, authorization)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	if got != decision {
		t.Fatal("runtime did not authenticate against the original terminal decision")
	}
	core, err := openScyllaRunStores(ctx, runtime, f.candidate.Administrator.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	f.assertIssueDispatchRuntimeReads(t, core)
	if err := runtime.QueryWithContext(ctx, "UPDATE "+ledger+" SET payload=? WHERE issue_id=? AND kind=1 AND entry_id=?",
		tampered, scyllaDispatchRecoveryIssue, attemptID).Exec(); err == nil || !strings.Contains(strings.ToLower(err.Error()), "permission") {
		t.Fatalf("the authorized Worker could not prove its SQL archive write denial: %v", err)
	}
	f.assertReplay(t, migrationScyllaHandoffVerify, decisionBytes)
	f.assertSourceFrozen(t)
}

func TestMySQLScyllaIssueDispatchReportHistory(t *testing.T) {
	if os.Getenv(scyllaMigrationFixturePrefix+"REPORT_HISTORY_V2") != "1" {
		t.Skip("requires fresh loopback MySQL and TLS ScyllaDB with the Issue dispatch catalog")
	}
	ctx := t.Context()
	f := prepareMySQLScyllaStage(t, true, func(f mysqlScyllaHandoffFixture) {
		seedMySQLScyllaIssueDispatch(t, f)
		seedMySQLScyllaReportHistory(t, f.sourceAdmin)
		seedScyllaHistoricalReportViewer(t, f)
		if os.Getenv(scyllaReportRunnerFixtureBinaryEnv) != "" {
			f.seedReverseRowsWorkflow(t, scyllaReportRunnerWorkflow())
			seedScyllaReportReverseInsightAttribution(t, f.sourceAdmin)
		}
		var payload []byte
		if err := f.sourceAdmin.QueryRowContext(ctx, "SELECT payload FROM issues WHERE id=?", myScyllaFixtureIssue).Scan(&payload); err != nil {
			t.Fatal(err)
		}
		f.query(t, "UPDATE "+f.table("issues")+" SET payload=? WHERE issue_id=? AND kind=0 AND entry_id=''", payload, myScyllaFixtureIssue)
	})
	receipt, stageBytes, err := f.cli.receipt(ctx, migrationScyllaVerifyAction, f.intent.Stage, scyllaMigrationInvalidFixtureSecret)
	counts := receipt.Counts
	if err != nil || receipt.Version != executionstorage.MySQLMongoIssueDispatchExportVersion || !receipt.ReportHistory || receipt.TargetWriteAuthorized ||
		receipt.NativeIssueDispatchSHA256 == "" || receipt.OriginalRunID != myScyllaFixtureRun ||
		counts.RootRuns != 2 || counts.IssueDispatchAttempts != 4 || counts.IssueDispatchTasks != 2 || counts.IssueRosterRows != 2 ||
		counts.MRHistoryRows != 1 || counts.MRRepositoryAnchors != 1 || counts.InsightHistoryRows != 1 {
		t.Fatalf("v2 offline receipt did not preserve both source histories: %+v %v", receipt, err)
	}
	f.cli.assertExactReplay(t, f.intent.Stage, stageBytes)
	f.cli.assertRuntimeBlocked(t)
	f.assertSourceFrozen(t)
	coverageBytes, err := f.cli.run(ctx, migrationScyllaVerifyAction, f.intent.Stage, f.cli.source, "-"+scyllaFrozenInsightFlag)
	var coverage scylladb.MySQLScyllaFrozenInsightVerification
	if err != nil || json.Unmarshal(coverageBytes, &coverage) != nil || coverage.Stage != receipt || coverage.TargetWriteAuthorized ||
		coverage.Coverage.SourceCount != 2 || coverage.Coverage.ExecutionCount != 1 || len(coverage.Coverage.SourceRosterSHA) != 64 ||
		bytes.Contains(coverageBytes, []byte(fixtureUnusedInsightSource)) {
		t.Fatalf("independent ScyllaDB Insight preflight did not bind the complete original roster: %v", err)
	}
	checkReport, stopReport := verifyScyllaHistoricalReportHTTP(t, f, coverageBytes)
	setUnusedRevocation := func(value any) {
		t.Helper()
		f.unfreezeSource(t)
		mysqlExecFixture(t, f.sourceAdmin, "UPDATE insight_sources SET revoked_at=? WHERE id=?", value, fixtureUnusedInsightSource)
		mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
	}
	setUnusedRevocation("2026-10-13 00:00:00.000")
	checkReport(true, false)
	setUnusedRevocation(nil)
	checkReport(true, true)

	ledger := f.table("mysql_issue_dispatch_imports")
	attemptID := fmt.Sprintf("%d:%s:1", len(scyllaDispatchRecoveryTask), scyllaDispatchRecoveryTask)
	attempt := f.assertIssueDispatchArchive(t, ledger, attemptID)
	tampered := bytes.Replace(attempt, []byte(scyllaDispatchFinished), []byte("2026-10-03T09:18:07.654912346Z"), 1)
	if bytes.Equal(attempt, tampered) {
		t.Fatal("the v2 archive lost the original nanosecond timestamp")
	}
	update := "UPDATE " + ledger + " SET payload=? WHERE issue_id=? AND kind=1 AND entry_id=?"
	f.query(t, update, tampered, scyllaDispatchRecoveryIssue, attemptID)
	checkReport(false, false)
	if _, raw, err := f.cli.receipt(ctx, migrationScyllaVerifyAction, f.intent.Stage, ""); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "native Issue dispatch ledger differs") {
		t.Fatalf("v2 historical report verifier accepted altered original dispatch evidence: %v", err)
	}
	f.query(t, update, attempt, scyllaDispatchRecoveryIssue, attemptID)
	checkReport(true, true)
	if restored, raw, err := f.cli.receipt(ctx, migrationScyllaVerifyAction, f.intent.Stage, ""); err != nil ||
		restored != receipt || !bytes.Equal(raw, stageBytes) {
		t.Fatalf("restoring the original v2 dispatch attempt did not restore report history verification: %v", err)
	}
	t.Log("SCYLLA_REPORT_HISTORY_V2 verified source-free report history and exact original Issue dispatch ledger")

	if _, err := scylladb.ApplyMySQLScyllaHandoff(ctx, f.candidate, f.cli.config["VERIFY_PASSWORD"],
		scylladb.AuthorizeMySQLScyllaHandoff, f.intent, nil); err == nil || !strings.Contains(err.Error(), "cannot authorize") {
		t.Fatalf("the report archive could authorize a ScyllaDB writer: %v", err)
	}
	f.query(t, "REVOKE MODIFY ON TABLE "+ledger+" FROM "+fmt.Sprintf("%q", f.candidate.Stager))
	f.sealStaging(t)
	approvalSHA, assertApprovalClosed := verifyScyllaReportCutoverPreflight(t, f, coverageBytes)
	checkEvidence := verifyScyllaFrozenInsightReplayEvidence(t, f, coverage, coverageBytes)
	setUnusedRevocation("2026-10-13 00:00:00.000")
	checkEvidence("roster differs from its approved coverage")
	setUnusedRevocation(nil)
	f.query(t, update, tampered, scyllaDispatchRecoveryIssue, attemptID)
	checkEvidence("native Issue dispatch ledger differs")
	f.query(t, update, attempt, scyllaDispatchRecoveryIssue, attemptID)
	checkEvidence("")
	if os.Getenv(scyllaMigrationFixturePrefix+"REPORT_HISTORY_AUTHORIZE") == "1" {
		stopReport()
		verifyScyllaReportHandoffAuthorization(t, f, coverageBytes, approvalSHA, assertApprovalClosed)
		return
	}
	const abort = string(scylladb.AbortMySQLScyllaHandoff)
	wrong := f.intent
	wrong.VerifiedStageSHA256 = strings.Repeat("a", 64)
	f.rejectDecision(t, abort, f.cli.source, wrong, "independently verified receipt SHA-256")
	f.assertDecisionRows(t, 1)
	decision, raw, err := f.decision(ctx, abort, f.cli.source, f.intent)
	if err != nil || decision.State != "aborted" || decision.Intent != f.intent || decision.RuntimeWriterAuthorized {
		t.Fatalf("could not record the guarded report archive abort: %+v %v", decision, err)
	}
	f.assertDecisionRows(t, 2)
	f.assertReplay(t, abort, raw)
	f.assertReplay(t, migrationScyllaHandoffVerify, raw)
	f.assertSourceFrozen(t)
	checkEvidence("requires an undecided offline candidate")
	assertApprovalClosed()
	f.unfreezeSource(t)
	mysqlExecFixture(t, f.sourceAdmin, "UPDATE projects SET name='source resumed after archive abort' WHERE id=?", f.intent.Stage.ProjectID)
	checkReport(false, false)
	f.assertReplay(t, migrationScyllaHandoffVerify, raw)
	f.rejectWorker(t, f.intent.RuntimeRole, "fixture-unprovisioned", fmt.Sprintf("%x", sha256.Sum256(raw)), "", "", "lacks an authorized handoff")
	t.Log("SCYLLA_REPORT_HISTORY_ABORT verified terminal offline abort, original writer resumption and candidate writer refusal")
	t.Log("SCYLLA_REPORT_HISTORY_HTTP verified frozen owner and viewer access, proof tampering and source fence expiry")
	t.Log("SCYLLA_FROZEN_INSIGHT_HTTP verified original source roster, historical usage, and independent MR availability")
	t.Log("SCYLLA_FROZEN_INSIGHT_REPLAY_EVIDENCE verified source lineage, exact fact digests, deterministic replay and refusal after drift or abort")
}

func seedMySQLScyllaIssueDispatch(t *testing.T, f mysqlScyllaHandoffFixture) {
	t.Helper()
	audit, err := scylladb.ApplyCatalogWithMySQLIssueDispatch(t.Context(), f.admin, f.candidate.Administrator.Keyspace)
	if err != nil || audit.Version != 26 || audit.TargetVersion != 26 || len(audit.Pending) != 0 {
		t.Fatalf("install the audited ScyllaDB Issue dispatch catalog: %+v %v", audit, err)
	}
	f.query(t, "GRANT MODIFY ON TABLE "+f.table("mysql_issue_dispatch_imports")+" TO "+fmt.Sprintf("%q", f.candidate.Stager))
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	mysql := func(query string, args ...any) {
		t.Helper()
		mysqlExecFixture(t, f.sourceAdmin, query, args...)
	}
	issueTime := time.Date(2026, 10, 3, 8, 8, 7, 654000000, time.UTC)
	for _, issue := range []domain.Issue{
		{ID: myScyllaFixtureIssue, ProjectID: myScyllaFixtureProject, Number: 1, Title: "Previously completed SQL dispatch",
			Status: "todo", WorkflowID: myScyllaFixtureWorkflow, AssigneeUserID: myScyllaFixtureUser, LatestTaskID: scyllaDispatchOriginalTask},
		{ID: scyllaDispatchRecoveryIssue, ProjectID: myScyllaFixtureProject, Number: 2, Title: "Resume the original Task",
			Status: "todo", WorkflowID: myScyllaFixtureWorkflow, AssigneeUserID: myScyllaFixtureUser},
	} {
		issue.CreatedAt, issue.UpdatedAt = issueTime, issueTime
		payload, err := json.Marshal(issue)
		if err != nil {
			t.Fatal(err)
		}
		mysql(`INSERT INTO issues (id,project_id,number,title,status,workflow_id,assignee_user_id,payload,created_at,updated_at)
			VALUES (?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE number=VALUES(number),title=VALUES(title),status=VALUES(status),
			workflow_id=VALUES(workflow_id),assignee_user_id=VALUES(assignee_user_id),payload=VALUES(payload),
			created_at=VALUES(created_at),updated_at=VALUES(updated_at)`,
			issue.ID, issue.ProjectID, issue.Number, issue.Title, issue.Status, issue.WorkflowID, issue.AssigneeUserID, payload, issue.CreatedAt, issue.UpdatedAt)
		f.query(t, "INSERT INTO "+f.table("issues")+
			" (issue_id,kind,entry_id,project_id,issue_number,revision,operation_id,created_ns,payload) VALUES (?,0,'',?,?,1,?,?,?)",
			issue.ID, issue.ProjectID, issue.Number, op, issue.CreatedAt.UnixNano(), payload)
		bucket := int(sha256.Sum256([]byte(issue.ID))[0]) % 8
		for _, scope := range []string{"all", "project:" + issue.ProjectID} {
			f.query(t, "INSERT INTO "+f.table("issue_index")+" (scope,bucket,issue_id) VALUES (?,?,?)", scope, bucket, issue.ID)
		}
	}
	f.query(t, "INSERT INTO "+f.table("issue_counters")+" (project_id,value,operation_id) VALUES (?,2,?)", "project:"+myScyllaFixtureProject, op)

	mysql(`INSERT INTO runs (id,workflow_id,status,admission_state,revision,snapshot,execution_context,log_sequence,telemetry_sequence,created_at,updated_at)
		SELECT ?,workflow_id,status,admission_state,revision,snapshot,JSON_SET(execution_context,'$.runId',?,'$.taskId',?),6,11,created_at,updated_at
		FROM runs WHERE id=?`, scyllaDispatchOriginalRun, scyllaDispatchOriginalRun, scyllaDispatchOriginalTask, myScyllaFixtureRun)
	mysql(`INSERT INTO run_nodes (run_id,node_id,status,attempt,payload) SELECT ?,node_id,status,attempt,payload FROM run_nodes WHERE run_id=?`,
		scyllaDispatchOriginalRun, myScyllaFixtureRun)
	mysql("INSERT INTO run_logs (run_id,seq,payload) VALUES (?,3,?)", scyllaDispatchOriginalRun,
		fmt.Sprintf(`{"id":"issue-log","sequence":3,"body":"unkeyed log body","context":{"runId":%q,"nodeId":"review"}}`, scyllaDispatchOriginalRun))
	mysql("INSERT INTO run_telemetry (run_id,seq,payload) VALUES (?,9,?)", scyllaDispatchOriginalRun,
		fmt.Sprintf(`{"id":"issue-telemetry","runId":%q,"sequence":9,"nodeId":"review","category":"verification","phase":"finish","name":"gate.approved","source":{"adapter":"runner"}}`, scyllaDispatchOriginalRun))

	taskPayload := func(taskID, issueID, runID, status string, generation int64) []byte {
		t.Helper()
		body, err := json.Marshal(map[string]any{"id": taskID, "issueId": issueID, "runId": runID, "status": status, "dispatchMode": "primary",
			"workflowId": myScyllaFixtureWorkflow, "dispatchGeneration": generation, "createdAt": scyllaDispatchCreated,
			"updatedAt": scyllaDispatchCreated, "dispatchReservedAt": scyllaDispatchCreated, "legacyProofNumber": int64(9007199254740993)})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for _, row := range []struct {
		task, issue, state, run, reason string
		generation, sequence, actor     int64
	}{
		{scyllaDispatchOriginalTask, myScyllaFixtureIssue, "released", "", "", 1, 1, 0},
		{scyllaDispatchOriginalTask, myScyllaFixtureIssue, "started", scyllaDispatchOriginalRun, "", 2, 2, 0},
		{scyllaDispatchRecoveryTask, scyllaDispatchRecoveryIssue, "abandoned", "", "recoverable attempt", 1, 1, myScyllaFixtureUser},
		{scyllaDispatchDeletedTask, scyllaDispatchDeletedIssue, "abandoned", "", "historical deletion", 0, 0, myScyllaFixtureUser},
	} {
		mysql(`INSERT INTO issue_dispatch_attempts (task_id,generation,issue_id,issue_sequence,project_id,workflow_id,state,run_id,actor_id,
			reason,finished_at,reservation) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`, row.task, row.generation, row.issue, row.sequence,
			myScyllaFixtureProject, myScyllaFixtureWorkflow, row.state, row.run, row.actor, row.reason, scyllaDispatchFinished,
			taskPayload(row.task, row.issue, "", "queued", row.generation))
	}
	for _, row := range []struct {
		task, issue, run, status string
		generation               int64
	}{
		{scyllaDispatchOriginalTask, myScyllaFixtureIssue, scyllaDispatchOriginalRun, "completed", 2},
		{scyllaDispatchRecoveryTask, scyllaDispatchRecoveryIssue, "", "abandoned", 1},
	} {
		mysql(`INSERT INTO tasks (id,issue_id,run_id,status,payload,created_at,updated_at)
			VALUES (?,?,?,?,?,'2026-10-03 09:08:07.654','2026-10-03 09:18:07.655')`, row.task, row.issue, row.run, row.status,
			taskPayload(row.task, row.issue, row.run, row.status, row.generation))
	}
}

func (f mysqlScyllaHandoffFixture) assertIssueDispatchArchive(t *testing.T, table, attemptID string) []byte {
	t.Helper()
	read := "SELECT payload FROM " + table + " WHERE issue_id=? AND kind=1 AND entry_id=?"
	var payload []byte
	if err := f.admin.QueryWithContext(t.Context(), read, scyllaDispatchRecoveryIssue, attemptID).Consistency(gocql.LocalQuorum).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var tuple []json.RawMessage
	var attempt executionstorage.MySQLIssueDispatchAttempt
	var exact []byte
	var reservation map[string]json.RawMessage
	if json.Unmarshal(payload, &tuple) != nil || len(tuple) != 2 || json.Unmarshal(tuple[0], &attempt) != nil ||
		json.Unmarshal(tuple[1], &exact) != nil || json.Unmarshal(exact, &reservation) != nil ||
		attempt.Generation != 1 || attempt.ActorID != myScyllaFixtureUser || attempt.State != "abandoned" ||
		attempt.Reason != "recoverable attempt" || attempt.FinishedAt != scyllaDispatchFinished ||
		string(reservation["legacyProofNumber"]) != "9007199254740993" {
		t.Fatalf("exact SQL attempt evidence was lost: %+v", attempt)
	}
	var deleted []byte
	deletedID := fmt.Sprintf("%d:%s:0", len(scyllaDispatchDeletedTask), scyllaDispatchDeletedTask)
	if err := f.admin.QueryWithContext(t.Context(), read, scyllaDispatchDeletedIssue, deletedID).Consistency(gocql.LocalQuorum).Scan(&deleted); err != nil ||
		!bytes.Contains(deleted, []byte("historical deletion")) {
		t.Fatalf("a deleted Issue lost its retained audit evidence: %v", err)
	}
	return payload
}

func (f mysqlScyllaHandoffFixture) assertIssueDispatchRuntimeReads(t *testing.T, core scyllaRunStores) {
	t.Helper()
	ctx := t.Context()
	issue, found := core.issues.Issue(myScyllaFixtureIssue)
	if !found || issue.LatestTaskID != scyllaDispatchOriginalTask || issue.AssigneeUserID != myScyllaFixtureUser ||
		issue.ProjectID != myScyllaFixtureProject || issue.Number != 1 {
		t.Fatalf("Issue head did not retain current Task or assignee: %+v", issue)
	}
	if _, found := core.issues.Issue(scyllaDispatchDeletedIssue); found {
		t.Fatal("the import recreated a deleted Issue from its historical attempt")
	}
	complete, found, err := core.issueDispatch.IssueDispatchTask(ctx, scyllaDispatchOriginalTask)
	if err != nil || !found || complete.ProjectID != myScyllaFixtureProject || complete.Task.IssueID != myScyllaFixtureIssue ||
		complete.Task.DispatchGeneration != 2 || complete.Task.CreatedAt.Format(time.RFC3339Nano) != scyllaDispatchCreated ||
		complete.Task.Status != "completed" || complete.Task.RunID != scyllaDispatchOriginalRun {
		t.Fatalf("runtime lost the completed Task and original generation: %+v %v", complete, err)
	}
	retired, found, err := core.issueDispatch.IssueDispatchTask(ctx, scyllaDispatchRecoveryTask)
	if err != nil || !found || !issuestore.IsAbandonedDispatch(retired.Task) || retired.Task.DispatchGeneration != 1 || retired.Task.RunID != "" {
		t.Fatalf("runtime lost the abandoned Task: %+v %v", retired, err)
	}
	all, err := core.issueDispatch.IssueDispatchTasks(ctx)
	if err != nil || len(all) != 2 {
		t.Fatalf("unexpected imported runtime Task list: %+v %v", all, err)
	}
	if _, found, err := core.issueDispatch.IssueDispatchTask(ctx, scyllaDispatchDeletedTask); err != nil || found {
		t.Fatalf("deleted Issue attempt leaked into current Task reads: %v", err)
	}
	issued, err := core.runs.RunHeader(scyllaDispatchOriginalRun)
	if err != nil || issued.ID != scyllaDispatchOriginalRun || issued.Status != "succeeded" ||
		issued.ExecutionContext.TaskID != scyllaDispatchOriginalTask || issued.ExecutionContext.IssueID != myScyllaFixtureIssue {
		t.Fatalf("the historical unkeyed root lost its Task binding: %+v %v", issued, err)
	}
	keyed, err := core.runs.RunForDispatch(myScyllaFixtureProject, "original-key", strings.Repeat("e", 64))
	if err != nil || keyed.ID != myScyllaFixtureRun {
		t.Fatalf("original keyed root is unavailable: %+v %v", keyed, err)
	}
	roots, err := core.runs.ListExecutionRunHeaders(ctx, []string{myScyllaFixtureProject}, 0)
	if err != nil || !slices.ContainsFunc(roots, func(run domain.Run) bool { return run.ID == issued.ID }) ||
		!slices.ContainsFunc(roots, func(run domain.Run) bool { return run.ID == keyed.ID }) {
		t.Fatalf("the runtime index lost one or more settled SQL Runs: %v", err)
	}
	runs, err := scylladb.OpenExecutionRunHTTPRepo(core.runs, core.artifacts, core.tasks)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		runID, body, telemetryID   string
		logCursor, telemetryCursor int64
	}{
		{myScyllaFixtureRun, "frozen log body", "original-telemetry", 31, 13},
		{scyllaDispatchOriginalRun, "unkeyed log body", "issue-telemetry", 6, 11},
	} {
		logs, err := runs.QueryRunLogs(want.runID, "review", 0, 0, false, false, 20)
		if err != nil || logs.Sequence != want.logCursor || len(logs.Logs) != 1 || logs.Logs[0].Sequence != 3 || logs.Logs[0].Body != want.body {
			t.Fatalf("historical log cursor or partition differs for %q: %+v %v", want.runID, logs, err)
		}
		telemetry, err := runs.QueryRunTelemetry(want.runID, "review", "runner", 0, 0, false, false, 20)
		if err != nil || telemetry.Sequence != want.telemetryCursor || len(telemetry.Events) != 1 ||
			telemetry.Events[0].Sequence != 9 || telemetry.Events[0].ID != want.telemetryID {
			t.Fatalf("historical telemetry cursor or partition differs for %q: %+v %v", want.runID, telemetry, err)
		}
	}
}
