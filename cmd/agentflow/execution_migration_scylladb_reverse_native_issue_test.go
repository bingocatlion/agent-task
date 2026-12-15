// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"
	"agentflow/migrations"

	"github.com/go-sql-driver/mysql"
	"github.com/gocql/gocql"
)

const scyllaReverseNativeIssueFixtureEnv = scyllaMigrationFixturePrefix + "REVERSE_NATIVE_ISSUE_DISPATCH"
const scyllaReverseNativeIssueReturnFixtureEnv = scyllaMigrationFixturePrefix + "REVERSE_NATIVE_ISSUE_RETURN"

type scyllaReverseNativeIssueProof struct {
	intent   issuestore.DispatchIntent
	reserved domain.Task
	settled  domain.Task
	run      domain.Run
	sequence int64
	wire     []scyllaReverseNativeIssueWire
}

type scyllaReverseNativeIssueWire struct {
	kind    int
	entry   string
	payload []byte
}

func TestMySQLScyllaReverseNativeIssueDispatch(t *testing.T) {
	if os.Getenv(scyllaReverseNativeIssueFixtureEnv) != "1" {
		t.Skip("requires fresh isolated MySQL source, authenticated TLS ScyllaDB, a separate MySQL candidate and a native mantis-execution binary")
	}
	returnMode := os.Getenv(scyllaReverseNativeIssueReturnFixtureEnv)
	if returnMode != "" && returnMode != "authorize" && returnMode != "abort" {
		t.Fatalf("set %s to authorize or abort for a fresh fixture", scyllaReverseNativeIssueReturnFixtureEnv)
	}
	dsn := os.Getenv(scyllaReverseCandidateFixtureDSN)
	if dsn == "" {
		t.Fatal("requires the isolated MySQL reverse candidate DSN")
	}
	ctx := t.Context()
	f := prepareMySQLScyllaHandoff(t, func(f mysqlScyllaHandoffFixture) {
		seedMySQLScyllaIssueDispatch(t, f)
		f.seedScyllaReverseNativeIssueWorkflow(t)
	})
	if os.Getenv(scyllaRecommissionRunnerFixtureBinaryEnv) != "" {
		f.recommissionRunnerSession = "afr_" + rand.Text() + rand.Text()
	}
	f.query(t, fmt.Sprintf("REVOKE MODIFY ON TABLE %s FROM %q", f.table("mysql_issue_dispatch_imports"), f.candidate.Stager))
	f.sealStaging(t)
	authorized, authRaw, err := f.decision(ctx, string(scylladb.AuthorizeMySQLScyllaHandoff), f.cli.source, f.intent)
	if err != nil || !authorized.RuntimeWriterAuthorized || authorized.Intent != f.intent {
		t.Fatalf("the exact v26 source was not authorized: %v", err)
	}
	auth := scyllaReverseReceiptDigest(authRaw)
	const format = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	option := fmt.Sprintf("-%s=%d", scyllaReverseFormatFlag, format)

	// The handoff Worker role is restricted to fixed execution. Use the
	// isolated fixture session for the normal Issue application repositories.
	keyspace := f.candidate.Administrator.Keyspace
	core, err := openScyllaRunStores(ctx, f.admin, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	f.assertIssueDispatchRuntimeReads(t, core)
	workflows, err := scylladb.OpenWorkflowsRepo(ctx, f.admin, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	workflow, ok := workflows.Workflow(myScyllaFixtureWorkflow)
	if !ok || len(workflow.Nodes) != 2 || workflow.Revision != 2 {
		t.Fatal("authorized source lost the frozen script and approval workflow")
	}
	draft := f.prepareNativeHandoffRun(t, core, workflow)
	resume := publishScyllaReverseNativeIssue(t, ctx, core, draft, scyllaDispatchRecoveryIssue,
		"native-resume-original-task", "primary", scyllaDispatchRecoveryTask, 2, 2)
	if resume.reserved.CreatedAt.Format(time.RFC3339Nano) != scyllaDispatchCreated || resume.reserved.DispatchReservedAt == nil {
		t.Fatal("the native continuation did not retain the retired Task identity and creation time")
	}
	if state, found := core.runs.RunState(resume.run.ID); !found || state.Status != "queued" {
		t.Fatal("unfinished negative case requires the actual native Run to be queued")
	}
	if report, raw, err := f.reverseSource(ctx, migrationScyllaReverseSeal, auth, "", option); err == nil || len(raw) != 0 || report.Kind != "" ||
		!strings.Contains(err.Error(), "projection before sealing") {
		t.Fatalf("v3 seal accepted a queued native Issue dispatch: %v", err)
	}
	f.assertDecisionRows(t, 1)

	password := f.provisionWorker(t)
	var rerun scyllaReverseNativeIssueProof
	f.runWorkerScenario(t, password, auth, func(*testing.T, scyllaRunStores) domain.Run {
		return resume.run
	}, func(ctx context.Context, stores scyllaRunStores, _ domain.Run) {
		f.finishScyllaReverseNativeIssue(t, ctx, stores, &resume)
		rerun = publishScyllaReverseNativeIssue(t, ctx, stores, draft, myScyllaFixtureIssue, "native-explicit-rerun", "rerun", "", 3, 0)
		f.finishScyllaReverseNativeIssue(t, ctx, stores, &rerun)
	})
	f.query(t, fmt.Sprintf("DROP ROLE %q", f.intent.RuntimeRole))
	f.waitForRetiredReverseRunner(t)

	sealed, raw, err := f.reverseSource(ctx, migrationScyllaReverseSeal, auth, "", option)
	if err != nil || sealed.Version != format || sealed.CatalogVersion != 26 || sealed.Handoff != f.intent {
		t.Fatalf("could not seal the settled native Issue history as v3: %+v %v", sealed, err)
	}
	f.assertDecisionRows(t, 2)
	fence := scyllaReverseReceiptDigest(raw)
	if _, verified, err := f.reverseSource(ctx, migrationScyllaReverseVerify, auth, fence); err != nil || !bytes.Equal(raw, verified) {
		t.Fatalf("independent source readback did not reproduce the v3 fence: %v", err)
	}
	plan, planRaw, err := f.reverseRowsPlan(ctx, auth, fence)
	runIDs := []string{resume.run.ID, rerun.run.ID}
	slices.Sort(runIDs)
	if err != nil || plan.Version != format || plan.Format != executionstorage.ScyllaMySQLReverseNativeIssueDigestFormat ||
		plan.CatalogVersion != 26 || plan.NativeSnapshotSHA256 != sealed.NativeSnapshotSHA256 ||
		!slices.Equal(plan.NewRunIDs, runIDs) || plan.MySQLRows["issue_dispatch_attempts"] != 6 || plan.MySQLRows["tasks"] != 3 ||
		plan.MySQLRows["runs"] != 4 || plan.MySQLRows["run_dispatch_keys"] != 3 ||
		plan.RequiredNativeRows["mantis_execution_mysql_issue_dispatch_imports"] != 6 {
		t.Fatalf("v3 plan lost native dispatches or original Issue history: %+v %v", plan, err)
	}
	if _, got, err := f.reverseRowsPlan(ctx, auth, fence); err != nil || !bytes.Equal(planRaw, got) {
		t.Fatalf("independent v3 plan did not reproduce the exact snapshot: %v", err)
	}
	f.testScyllaReverseNativeIssueCandidate(t, dsn, plan, option, returnMode, []scyllaReverseNativeIssueProof{resume, rerun})
	f.assertSourceFrozen(t)
}

func (f mysqlScyllaHandoffFixture) seedScyllaReverseNativeIssueWorkflow(t *testing.T) {
	t.Helper()
	workflow := reverseRowsWorkflow()
	workflow.ID, workflow.Version, workflow.Revision = myScyllaFixtureWorkflow, 2, 2
	body, err := json.Marshal(workflow)
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, f.sourceAdmin, "UPDATE workflows SET name=?,payload=? WHERE id=?", workflow.Name, body, workflow.ID)
	f.query(t, "UPDATE "+f.table("workflows")+" SET payload=? WHERE workflow_id=? AND generic=false AND revision_key=0", body, workflow.ID)
}

func publishScyllaReverseNativeIssue(t *testing.T, ctx context.Context, stores scyllaRunStores, draft domain.Run,
	issueID, key, mode, taskID string, sequence, generation int64,
) scyllaReverseNativeIssueProof {
	t.Helper()
	issue, digest, err := stores.issues.IssueDispatchSource(ctx, issueID, myScyllaFixtureProject)
	if err != nil {
		t.Fatal(err)
	}
	intent := issuestore.DispatchIntent{IssueID: issue.ID, ProjectID: issue.ProjectID, Key: key, Mode: mode,
		Fingerprint: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), ActorID: myScyllaFixtureUser}
	draft.ExecutionContext.IssueID, draft.ExecutionContext.IssueNumber = issue.ID, issue.Number
	draft.ExecutionContext.TaskID = intent.TaskID(draft.WorkflowID)
	if mode == "rerun" {
		taskID = draft.ExecutionContext.TaskID
		if len(taskID) != 75 {
			t.Fatal("fixture did not issue a long native Task ID")
		}
	}
	got, err := stores.issueDispatch.CreateIssueDispatchedRun(ctx, issuestore.DispatchCommand{DispatchIntent: intent, SourceDigest: digest}, draft)
	if err != nil || !got.Created || got.Task.ID != taskID || got.Task.DispatchGeneration != generation || got.Task.Status != "queued" ||
		got.Task.RunID == "" || got.Task.RunID != got.Run.ID || got.Run.ExecutionContext.TaskID != taskID {
		t.Fatalf("publish native %s using the exact Task identity: %+v %v", mode, got.Task, err)
	}
	return scyllaReverseNativeIssueProof{intent: intent, reserved: got.Task, run: got.Run, sequence: sequence}
}

func (f mysqlScyllaHandoffFixture) finishScyllaReverseNativeIssue(t *testing.T, ctx context.Context, stores scyllaRunStores,
	proof *scyllaReverseNativeIssueProof,
) {
	t.Helper()
	f.finishReverseRowsRun(t, ctx, stores, proof.run, false)
	var cursor scylladb.IssueDispatchRecoveryCursor
	recovery := f.table("issue_dispatch_recovery")
	waitScyllaReverseRows(t, ctx, "Issue dispatch reconciliation and recovery removal", func() bool {
		if err := stores.issueDispatch.ReconcileIssueDispatches(ctx, &cursor); err != nil {
			t.Fatal(err)
		}
		var pending string
		err := f.admin.QueryWithContext(ctx, "SELECT issue_id FROM "+recovery+" LIMIT 1").Consistency(gocql.LocalQuorum).Scan(&pending)
		if err != nil && !errors.Is(err, gocql.ErrNotFound) {
			t.Fatal(err)
		}
		return errors.Is(err, gocql.ErrNotFound)
	})
	run, found := stores.runs.RunState(proof.run.ID)
	if !found || run.Status != "succeeded" || run.AdmissionState != scylladb.FixedAdmissionReleased || run.WorkspaceCleanedAt.IsZero() {
		t.Fatal("native Worker did not settle the exact Run through workspace cleanup")
	}
	proof.run = run
	read, found, err := stores.issueDispatch.IssueDispatchTask(ctx, proof.reserved.ID)
	if err != nil || !found || read.ProjectID != proof.intent.ProjectID || read.Task.RunID != run.ID ||
		read.Task.Status != "completed" || read.Task.DispatchGeneration != proof.reserved.DispatchGeneration ||
		!read.Task.CreatedAt.Equal(proof.reserved.CreatedAt) || !read.Task.UpdatedAt.Equal(run.UpdatedAt) {
		t.Fatalf("native Task did not report its settled Run: %v", err)
	}
	proof.settled = read.Task
	replay, err := stores.issueDispatch.LookupIssueDispatch(ctx, proof.intent)
	if err != nil || replay.Created || replay.Run.ID != run.ID || replay.Run.Status != "succeeded" ||
		replay.Task.ID != proof.reserved.ID || replay.Task.Status != "queued" || replay.Task.DispatchGeneration != proof.reserved.DispatchGeneration {
		t.Fatalf("native keyed replay changed the original acknowledgement: %v", err)
	}
	issue, found := stores.issues.Issue(proof.intent.IssueID)
	if !found || issue.Status != "in_review" || issue.LatestTaskID != proof.reserved.ID {
		t.Fatal("native Issue did not reconcile to its completed Task")
	}
	// Issue history link, dispatch receipt, and independent publication proof.
	proof.wire = []scyllaReverseNativeIssueWire{{kind: 2, entry: run.ID}, {kind: 5, entry: proof.intent.Key}, {kind: 7, entry: run.ID}}
	for i := range proof.wire {
		row := &proof.wire[i]
		err := f.admin.QueryWithContext(ctx, "SELECT payload FROM "+f.table("issues")+" WHERE issue_id=? AND kind=? AND entry_id=?",
			proof.intent.IssueID, row.kind, row.entry).Consistency(gocql.LocalQuorum).Scan(&row.payload)
		if err != nil || len(row.payload) == 0 {
			t.Fatalf("native Issue wire evidence kind %d is missing: %v", row.kind, err)
		}
	}
}

func (f mysqlScyllaHandoffFixture) testScyllaReverseNativeIssueCandidate(t *testing.T, dsn string, plan scylladb.ScyllaMySQLReversePlan,
	option, returnMode string, proofs []scyllaReverseNativeIssueProof,
) {
	t.Helper()
	ctx := t.Context()
	var originalUUID string
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&originalUUID); err != nil {
		t.Fatal(err)
	}
	candidate := prepareScyllaReverseCandidateBootstrap(t, dsn, originalUUID)
	const writer = "'reverse_e2e_writer'@'%'"
	const reader = "'reverse_e2e_reader'@'%'"
	releaseSHA := f.installScyllaReverseNativeIssueCatalog(t, candidate, dsn, option)
	allowScyllaReverseCandidateStaging(t, candidate, true)
	cmd := func(action string, sourceFree bool, args ...string) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReverseCandidateCommand(ctx, candidate, plan, action, sourceFree, args...)
	}
	if raw, err := cmd(migrationScyllaReverseCandidateStage, false); err == nil || len(raw) != 0 {
		t.Fatal("legacy staging accepted the native Issue v3 plan")
	}
	staged, err := cmd(migrationScyllaReverseCandidateStage, false, option)
	var receipt executionstorage.ScyllaMySQLReverseCandidateReceipt
	if err != nil || json.Unmarshal(staged, &receipt) != nil || receipt.Version != 3 || receipt.Source.Format != 3 ||
		receipt.NativeIssueSQLReleaseSHA256 != releaseSHA || receipt.NativeSnapshotSHA256 != plan.NativeSnapshotSHA256 ||
		receipt.Source.NativeEvidenceSHA256 != plan.NativeEvidenceSHA256 || receipt.MySQLRows["issue_dispatch_attempts"] != 6 ||
		receipt.MySQLRows["tasks"] != 3 || receipt.MySQLRows["runs"] != 4 || !receipt.RequiresReconciliation {
		t.Fatalf("offline stage did not bind the complete v3 dispatch and catalog evidence: %+v %v", receipt, err)
	}
	if replay, err := cmd(migrationScyllaReverseCandidateStage, true, option); err != nil || !bytes.Equal(replay, staged) {
		t.Fatalf("exact v3 stage replay required source connections: %v", err)
	}
	candidate.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	candidate.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if checked, err := cmd(migrationScyllaReverseCandidateVerify, true, option); err != nil || !bytes.Equal(checked, staged) {
		t.Fatalf("source-free v3 verification did not reproduce the offline receipt: %v", err)
	}

	source := readReverseFixtureIssueDispatchHistory(t, f.sourceReader, "")
	target := readReverseFixtureIssueDispatchHistory(t, candidate.admin, "")
	assertScyllaReverseNativeIssueSQL(t, candidate, source, target, proofs)
	position := assertScyllaReverseNativeIssueArchive(t, candidate, plan, proofs)
	candidate.exec(t, fmt.Sprintf("UPDATE %s SET payload=CONCAT(payload,X'20') WHERE `position`=%d", scyllaReverseFixtureArchive, position))
	if raw, err := cmd(migrationScyllaReverseCandidateVerify, true, option); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "native evidence") {
		t.Fatalf("source-free v3 verification accepted altered native Issue receipt bytes: %v", err)
	}
	candidate.exec(t, fmt.Sprintf("UPDATE %s SET payload=LEFT(payload,OCTET_LENGTH(payload)-1) WHERE `position`=%d", scyllaReverseFixtureArchive, position))
	if checked, err := cmd(migrationScyllaReverseCandidateVerify, true, option); err != nil || !bytes.Equal(checked, staged) {
		t.Fatalf("restoring native Issue receipt bytes did not restore the exact candidate proof: %v", err)
	}
	conn := openReverseCandidateFixture(t, candidate.readerDSN)
	err = executionstorage.CheckMySQLReverseRuntimeStartup(ctx, conn, nil)
	conn.Close()
	if err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("v3 offline stage did not retain the candidate runtime fence: %v", err)
	}
	if returnMode == "" {
		return
	}
	intent, err := f.intent.ReverseCandidateIntentForFormat(candidate.binding, plan.Keyspace, plan.AuthorizationSHA256,
		plan.FenceSHA256, plan.SourceSHA256, plan.NativeEvidenceSHA256, plan.Version)
	if err != nil || intent.Source != receipt.Source {
		t.Fatalf("v3 return intent did not preserve the verified stage binding: %v", err)
	}
	stageSHA := scyllaReverseReceiptDigest(staged)
	preflight, err := cmd(migrationScyllaReconciliationPlan, true, option, "-"+scyllaReconcileVerifiedCandidateFlag+"="+stageSHA)
	var report scylladb.ScyllaMySQLReconciliationPlan
	if err != nil || json.Unmarshal(preflight, &report) != nil || report.Source != intent.Source || report.VerifiedStageSHA256 != stageSHA ||
		!slices.Equal(report.TerminalRunIDs, plan.NewRunIDs) || report.DormantRunners != 1 || report.RunnerSessionsToRetire != 1 ||
		report.TerminalRunnerTasks != 4 || report.RunnerEvents != 4 || report.RunnerEventPrecisionGaps != 4 ||
		report.NodeApprovals != 2 || report.NativeCleanupReceipts != 2 || report.ReleasedQueueTickets != 2 ||
		!slices.Contains(report.BlockedBy, "runner-history-materialization") {
		t.Fatalf("v3 preflight did not bind both settled Runs and their exact Runner history: %+v %v", report, err)
	}
	runs := []domain.Run{proofs[0].run, proofs[1].run}
	f.testScyllaRunnerHistoryCatalog(t, candidate, plan, staged, reader)
	f.testScyllaRunnerHistoryMaterialization(t, candidate, intent, plan, staged, writer, reader, false, runs...)
	f.testScyllaReverseReturn(t, candidate, intent, plan, staged, reader, returnMode, runs...)
}

func (f mysqlScyllaHandoffFixture) installScyllaReverseNativeIssueCatalog(t *testing.T, candidate reverseCandidateFixture, dsn, option string) string {
	t.Helper()
	ctx := t.Context()
	admin, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid guarded native Issue candidate fixture DSN")
	}
	apply := func() []byte {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		attempt, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		cmd := exec.CommandContext(attempt, f.cli.binary, "-db-driver=mysql", "-db-action="+migrationScyllaReverseCandidateInit,
			"-"+scyllaReverseCandidateUUIDFlag+"="+candidate.binding.ServerUUID, "-"+scyllaReverseCandidateDBFlag+"="+candidate.binding.Database, option)
		cmd.Dir = f.cli.workdir
		cmd.Env = []string{scyllaReverseMySQLCandidateAdminEnv + "=" + dsn}
		cli := *f.cli
		cli.secrets = append(slices.Clone(cli.secrets), dsn, admin.Passwd)
		raw, err := cli.output(cmd)
		if err != nil {
			t.Fatalf("initialize the guarded v3 candidate catalog: %v", err)
		}
		var primaryKey string
		if err := candidate.admin.QueryRowContext(ctx, `SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='run_artifacts' AND INDEX_NAME='PRIMARY'`).Scan(&primaryKey); err != nil || primaryKey != "run_id,id" {
			t.Fatalf("catalog 059 did not bind each artifact ID to its Run: %q %v", primaryKey, err)
		}
		return raw
	}
	raw := apply()
	var release struct {
		Kind          string `json:"kind"`
		Version       int    `json:"version"`
		ReleaseSHA256 string `json:"releaseSha256"`
	}
	wantSHA := scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaNativeIssueReverseRelease))
	if err := json.Unmarshal(raw, &release); err != nil || release.Kind != "scylladb-mysql-reverse-candidate-catalog" ||
		release.Version != 59 || release.ReleaseSHA256 != wantSHA {
		t.Fatalf("v3 candidate init did not report catalog 059: %v", err)
	}
	if replay := apply(); !bytes.Equal(replay, raw) {
		t.Fatal("v3 candidate init did not replay its exact 059 SQL receipt")
	}
	var filename, hash, state string
	var started, applied time.Time
	if err := candidate.admin.QueryRowContext(ctx, "SELECT filename,release_sha256,state,started_at,applied_at FROM execution_scylladb_return_issue_schema WHERE version=59").
		Scan(&filename, &hash, &state, &started, &applied); err != nil ||
		filename != "059_mantis_execution_mysql_scylla_return_issue_evidence.sql" || hash != release.ReleaseSHA256 ||
		state != "applied" || started.IsZero() || applied.Before(started) {
		t.Fatalf("candidate ledger did not attest the exact applied 059 SQL release: %v", err)
	}
	return hash
}

func assertScyllaReverseNativeIssueSQL(t *testing.T, candidate reverseCandidateFixture,
	source, target reverseFixtureIssueDispatchHistory, proofs []scyllaReverseNativeIssueProof,
) {
	t.Helper()
	if len(source.attempts) != 4 || len(source.tasks) != 2 || len(target.attempts) != 6 || len(target.tasks) != 3 {
		t.Fatalf("unexpected original and reverse MySQL Issue ledger counts: %d/%d and %d/%d",
			len(source.attempts), len(source.tasks), len(target.attempts), len(target.tasks))
	}
	for _, original := range source.attempts {
		if !slices.Contains(target.attempts, original) {
			t.Fatalf("candidate changed original MySQL attempt %s generation %d", original.task, original.generation)
		}
	}
	for _, original := range source.tasks {
		if original.id != scyllaDispatchRecoveryTask && !slices.Contains(target.tasks, original) {
			t.Fatalf("candidate changed original MySQL Task %s", original.id)
		}
	}
	for _, proof := range proofs {
		assertScyllaReverseNativeIssueSQLRow(t, candidate, source, target, proof)
	}
	var dispatchKeys, nativeKeys int
	err := candidate.admin.QueryRowContext(t.Context(), "SELECT COUNT(*),COUNT(CASE WHEN dispatch_key LIKE 'issue:%' OR run_id IN (?,?) THEN 1 END) FROM run_dispatch_keys",
		proofs[0].run.ID, proofs[1].run.ID).Scan(&dispatchKeys, &nativeKeys)
	if err != nil || dispatchKeys != 3 || nativeKeys != 0 {
		t.Fatalf("candidate changed public dispatch keys or exported private Issue keys: %d/%d %v", dispatchKeys, nativeKeys, err)
	}
	first, second := proofs[0].run, proofs[1].run
	repeated := 0
	for _, artifact := range first.Artifacts {
		if !slices.ContainsFunc(second.Artifacts, func(other domain.Artifact) bool { return other.ID == artifact.ID }) {
			continue
		}
		repeated++
		var rows, runs int
		err := candidate.admin.QueryRowContext(t.Context(), `SELECT COUNT(*),COUNT(DISTINCT run_id) FROM run_artifacts
			WHERE id=? AND run_id IN (?,?)`, artifact.ID, first.ID, second.ID).Scan(&rows, &runs)
		if err != nil || rows != 2 || runs != 2 {
			t.Fatalf("candidate did not retain the repeated native artifact ID in both Run scopes: %d/%d %v", rows, runs, err)
		}
	}
	if repeated == 0 {
		t.Fatal("the two settled source Runs did not produce a repeated native artifact ID")
	}
}

func assertScyllaReverseNativeIssueSQLRow(t *testing.T, candidate reverseCandidateFixture, source, target reverseFixtureIssueDispatchHistory,
	proof scyllaReverseNativeIssueProof,
) {
	t.Helper()
	task := proof.settled
	generation := max(int64(1), task.DispatchGeneration)
	a := slices.IndexFunc(target.attempts, func(row reverseFixtureIssueDispatchAttempt) bool {
		return row.task == task.ID && row.generation == generation
	})
	i := slices.IndexFunc(target.tasks, func(row reverseFixtureIssueDispatchTask) bool { return row.id == task.ID })
	if a < 0 || i < 0 {
		t.Fatalf("candidate lost an exact Task ID or generation for %s", proof.intent.Mode)
	}
	attempt, row := target.attempts[a], target.tasks[i]
	if attempt.issue != task.IssueID || attempt.run != task.RunID || attempt.state != "started" || attempt.sequence != proof.sequence ||
		attempt.project != proof.intent.ProjectID || attempt.workflow != task.WorkflowID || attempt.actor != 0 || attempt.reason != "" ||
		attempt.finished != proof.run.CreatedAt.UTC().Format(time.RFC3339Nano) {
		t.Fatalf("candidate changed native attempt identity, timestamp or Issue sequence for %s", proof.intent.Mode)
	}
	var reservation, settled domain.Task
	if err := json.Unmarshal([]byte(attempt.reservation), &reservation); err != nil || reservation.ID != task.ID ||
		reservation.IssueID != task.IssueID || reservation.WorkflowID != task.WorkflowID || reservation.RunID != "" || reservation.Status != "queued" ||
		reservation.DispatchGeneration != generation || reservation.DispatchMode != proof.intent.Mode || reservation.TriggerOrigin != "manual" ||
		reservation.DispatchReservedAt == nil || !reservation.DispatchReservedAt.Equal(proof.reserved.UpdatedAt) ||
		!reservation.CreatedAt.Equal(proof.reserved.CreatedAt) || !reservation.UpdatedAt.Equal(proof.reserved.UpdatedAt) {
		t.Fatalf("candidate changed the precise reservation projection for %s: %v", proof.intent.Mode, err)
	}
	wantCreated := task.CreatedAt.UTC().Truncate(time.Microsecond)
	if proof.intent.Mode == "primary" {
		prior := slices.IndexFunc(source.tasks, func(row reverseFixtureIssueDispatchTask) bool { return row.id == task.ID })
		if prior < 0 {
			t.Fatal("missing the original SQL row for the continued Task")
		}
		wantCreated = source.tasks[prior].created
	}
	if err := json.Unmarshal([]byte(row.payload), &settled); err != nil || settled.ID != task.ID || settled.IssueID != task.IssueID ||
		settled.RunID != task.RunID || settled.Status != task.Status || settled.DispatchGeneration != generation ||
		!settled.CreatedAt.Equal(task.CreatedAt) || !settled.UpdatedAt.Equal(task.UpdatedAt) ||
		row.issue != task.IssueID || row.run != task.RunID || row.status != "completed" ||
		!row.created.Equal(wantCreated) || !row.updated.Equal(task.UpdatedAt.Truncate(time.Microsecond)) {
		t.Fatalf("candidate changed the settled Task or its indexed timestamp for %s: %v", proof.intent.Mode, err)
	}
	var linked bool
	err := candidate.admin.QueryRowContext(t.Context(), "SELECT "+
		"EXISTS (SELECT 1 FROM issues WHERE id=? AND status='in_review' AND JSON_UNQUOTE(JSON_EXTRACT(payload,'$.latestTaskId'))=?) AND "+
		"EXISTS (SELECT 1 FROM runs WHERE id=? AND status='succeeded' AND admission_state='released' AND workspace_cleaned_at IS NOT NULL "+
		"AND JSON_UNQUOTE(JSON_EXTRACT(execution_context,'$.taskId'))=?)",
		task.IssueID, task.ID, task.RunID, task.ID).Scan(&linked)
	if err != nil || !linked {
		t.Fatalf("candidate lost settled Issue, Task and Run linkage for %s: %v", proof.intent.Mode, err)
	}
}

func assertScyllaReverseNativeIssueArchive(t *testing.T, candidate reverseCandidateFixture, plan scylladb.ScyllaMySQLReversePlan,
	proofs []scyllaReverseNativeIssueProof,
) int {
	t.Helper()
	rows, err := candidate.admin.QueryContext(t.Context(), "SELECT `position`,payload FROM "+scyllaReverseFixtureArchive+" ORDER BY `position`")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var archive []executionstorage.ScyllaMySQLNativeRow
	for rows.Next() {
		var position int
		var payload []byte
		var row executionstorage.ScyllaMySQLNativeRow
		if err := rows.Scan(&position, &payload); err != nil || position != len(archive) ||
			json.Unmarshal(payload, &row) != nil || len(row.Columns) != len(row.Cells) {
			t.Fatalf("could not read the complete native CQL archive: %v", err)
		}
		archive = append(archive, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	hash, err := executionstorage.HashScyllaMySQLNativeRows(archive)
	if err != nil || hash != plan.NativeEvidenceSHA256 {
		t.Fatalf("archived CQL evidence changed from the independently bound source: %v", err)
	}
	tamperPosition := -1
	for _, proof := range proofs {
		for _, wire := range proof.wire {
			position := slices.IndexFunc(archive, func(row executionstorage.ScyllaMySQLNativeRow) bool {
				if row.Table != "mantis_execution_issues" {
					return false
				}
				cell := func(name string) []byte {
					if i := slices.Index(row.Columns, fmt.Sprintf("%q", name)); i >= 0 {
						return row.Cells[i]
					}
					return nil
				}
				kind := cell("kind")
				return len(kind) == 4 && int(binary.BigEndian.Uint32(kind)) == wire.kind &&
					string(cell("issue_id")) == proof.intent.IssueID && string(cell("entry_id")) == wire.entry &&
					bytes.Equal(cell("payload"), wire.payload)
			})
			if position < 0 {
				t.Fatalf("candidate lost exact native Issue wire bytes for %s kind %d", proof.intent.Mode, wire.kind)
			}
			if wire.kind == 5 {
				tamperPosition = position
			}
		}
	}
	if tamperPosition < 0 {
		t.Fatal("missing an Issue receipt to exercise archive tamper refusal")
	}
	return tamperPosition
}
