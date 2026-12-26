// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/runtime"

	"github.com/gocql/gocql"
)

const scyllaReverseCheckpointTable = "mantis_execution_workspace_checkpoint_chunks"
const scyllaReverseRowsFixtureEnv = scyllaMigrationFixturePrefix + "REVERSE_ROWS"

func TestMySQLScyllaProjectReverseRows(t *testing.T) {
	mode := os.Getenv(scyllaReverseRowsFixtureEnv)
	if mode == "" {
		t.Skip("requires fresh loopback MySQL and authenticated TLS ScyllaDB")
	}
	switch mode {
	case "settled", "unsettled", "wrong-index", "reworked", "checkpoint-rework", "changed-prior-task", "shell-chain":
	default:
		t.Fatalf("unknown reverse rows scenario %q", mode)
	}
	reworked := mode == "reworked" || mode == "checkpoint-rework" || mode == "changed-prior-task"
	workflow := reverseRowsWorkflow()
	if os.Getenv(scyllaRuntimeRunnerFixtureEnv) != "" {
		workflow.Nodes[0].Script = "printf 'sql065-proof\\n'; printf 'sql065-proof' > report.bin"
	}
	if reworked {
		workflow.Nodes[1].RejectTo, workflow.Nodes[1].MaxReworks = "shell", 1
	}
	if mode == "shell-chain" {
		verify := workflow.Nodes[0]
		verify.ID, verify.Name = "verify", "Verify"
		workflow.Nodes = []domain.WorkflowNode{workflow.Nodes[0], {ID: "review-build", Name: "Review build", Type: "approval"}, verify, workflow.Nodes[1]}
		workflow.Edges = []domain.WorkflowEdge{
			{ID: "build-review", Source: "shell", Target: "review-build", When: "success"},
			{ID: "review-verify", Source: "review-build", Target: "verify", When: "success"},
			{ID: "verify-review", Source: "verify", Target: "review", When: "success"},
		}
	}
	f := prepareMySQLScyllaHandoff(t, func(f mysqlScyllaHandoffFixture) { f.seedReverseRowsWorkflow(t, workflow) })
	if mode == "checkpoint-rework" && os.Getenv(scyllaReturnFixtureModeEnv) == "recovery" {
		f.recoveryFixture = &sqlRecoveryFixture{root: t.TempDir()}
	}
	f.sealStaging(t)
	_, authorization, err := f.decision(t.Context(), string(scylladb.AuthorizeMySQLScyllaHandoff), f.cli.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	auth := scyllaReverseReceiptDigest(authorization)
	password := f.provisionWorker(t)
	settledEventTime := time.Now().UTC().Truncate(time.Microsecond).Add(time.Nanosecond)
	seed := func(t *testing.T, stores scyllaRunStores) domain.Run {
		proposed := f.prepareNativeHandoffRun(t, stores, workflow)
		if mode == "settled" || mode == "shell-chain" {
			proposed.Events = []domain.RunEvent{{ID: "native-settled-queued", Type: "run.queued", Timestamp: settledEventTime}}
		}
		seeded, created, err := stores.admission.Submit(t.Context(), proposed, runstore.Dispatch{ProjectID: f.intent.Stage.ProjectID,
			DispatchKey: "new-native-after-handoff", Fingerprint: strings.Repeat("e", 64)})
		if err != nil || !created {
			t.Fatalf("could not submit the native Run for the %s scenario: %v", mode, err)
		}
		return seeded
	}
	var settle func(context.Context, scyllaRunStores, domain.Run)
	var chainTasks []domain.RunnerTask
	if mode != "unsettled" {
		settle = func(ctx context.Context, stores scyllaRunStores, run domain.Run) {
			chainTasks = f.finishReverseRowsRun(t, ctx, stores, run, reworked)
		}
	}
	run := f.runWorkerScenario(t, password, auth, seed, settle)
	f.query(t, fmt.Sprintf("DROP ROLE %q", f.intent.RuntimeRole))
	f.waitForRetiredReverseRunner(t)
	if mode != "unsettled" {
		address, shard, month := f.reverseFixtureRecoveryIndex(t, run)
		if mode == "wrong-index" {
			f.query(t, "INSERT INTO "+f.table("run_index")+" (scope,shard,month,created_at_ns,command_id) VALUES ('recovery',?,?,?,?)",
				shard, month, run.CreatedAt.UnixNano()+1, address)
		}
	}
	if mode == "changed-prior-task" {
		taskID, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
		var version int64
		if err := f.admin.QueryWithContext(t.Context(), "SELECT task_version FROM "+f.table("runner_tasks")+" WHERE task_id=? AND cursor=0",
			taskID).Consistency(gocql.LocalQuorum).Scan(&version); err != nil {
			t.Fatal(err)
		}
		f.query(t, "UPDATE "+f.table("runner_tasks")+" SET task_version=? WHERE task_id=? AND cursor=0", version+1, taskID)
	}
	_, sealed, err := f.reverseSource(t.Context(), migrationScyllaReverseSeal, auth, "")
	if err != nil {
		t.Fatal(err)
	}
	fence := scyllaReverseReceiptDigest(sealed)
	plan, raw, err := f.reverseRowsPlan(t.Context(), auth, fence)
	if mode == "shell-chain" {
		dsn := os.Getenv(scyllaReverseCandidateFixtureDSN)
		if err != nil || dsn == "" || len(chainTasks) != 2 || !slices.Equal(plan.NewRunIDs, []string{run.ID}) ||
			plan.MySQLRows["run_logs"] != 3 || plan.MySQLRows["run_telemetry"] != 3 || plan.MySQLRows["run_artifacts"] != 6 ||
			plan.RequiredNativeRows["mantis_execution_runner_task_by_run"] != 3 || plan.ProjectedDateTimeCells["run_events.ts"] == 0 {
			t.Fatalf("incomplete Shell chain reverse plan: %+v %v", plan, err)
		}
		if _, replay, err := f.reverseRowsPlan(t.Context(), auth, fence); err != nil || !bytes.Equal(raw, replay) {
			t.Fatalf("replanning the same Shell chain did not reproduce the source digest: %v", err)
		}
		f.testScyllaReverseCandidate(t, dsn, plan, run, false, chainTasks...)
		t.Log("SCYLLA_SHELL_CHAIN_REVERSE verified original Run, two task IDs and approvals, sparse timelines, binary outputs and fenced MySQL readback")
		return
	}
	if mode != "settled" && mode != "reworked" && mode != "checkpoint-rework" {
		want := "fully settled"
		if mode == "wrong-index" {
			want = "detached or mismatched native Run index row"
		}
		if mode == "changed-prior-task" {
			want = "changed native Runner script receipt"
		}
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(err.Error(), want) || len(raw) != 0 || plan.Kind != "" {
			t.Fatalf("expected the sealed native source to be refused with %q: %v", want, err)
		}
		return
	}
	if mode == "reworked" || mode == "checkpoint-rework" {
		f.assertScyllaReverseReworkRows(t, run, plan, raw, err, auth, fence)
		if mode == "checkpoint-rework" && (plan.RequiredNativeRows[scyllaReverseCheckpointTable] != 6 || os.Getenv(scyllaReverseCandidateFixtureDSN) == "") {
			t.Fatal("two complete two-chunk archives and a dedicated candidate are required")
		}
		if dsn := os.Getenv(scyllaReverseCandidateFixtureDSN); dsn != "" {
			f.testScyllaReverseCandidate(t, dsn, plan, run, true)
		}
		return
	}
	var requiredPrecisionProjection int
	if run.CreatedAt.Nanosecond()%1000 != 0 {
		requiredPrecisionProjection = 1
	}
	if err != nil || plan.Kind != "scylladb-mysql-reverse-plan" || plan.ProjectID != myScyllaFixtureProject || plan.CatalogVersion != 25 ||
		plan.OriginalRunID != myScyllaFixtureRun || !slices.Equal(plan.NewRunIDs, []string{run.ID}) || !plan.RequiresReconciliation ||
		plan.AuthorizationSHA256 != auth || plan.FenceSHA256 != fence || plan.MySQLRows["runs"] != 2 || plan.MySQLRows["run_dispatch_keys"] != 4 ||
		plan.MySQLRows["run_logs"] != 2 || plan.MySQLRows["run_telemetry"] != 2 || plan.MySQLRows["run_artifacts"] != 4 ||
		plan.RequiredNativeRows["mantis_execution_runner_tasks"] != 6 || plan.ProjectedDateTimeCells["runs.created_at"] != requiredPrecisionProjection ||
		plan.RequiredMySQLTextWidths["runner_tasks.id"] != 71 || plan.RequiredMySQLTextWidths["run_artifacts.id"] != 92 ||
		plan.ObservedIdentityWidths["run_artifacts.id"] != 92 || plan.GeneratedIdentityWidths["run_artifacts.id"] != 92 ||
		plan.ObservedIdentityWidths["run_artifacts.blob_id"] != 80 || plan.GeneratedIdentityWidths["run_artifacts.blob_id"] != 80 ||
		plan.RequiredMySQLTextWidths["run_artifact_blobs.id"] != 80 || plan.RequiredMySQLTextWidths["run_artifact_blob_chunks.blob_id"] != 80 ||
		plan.RequiredMySQLTextWidths["run_events.event_id"] <= 64 || plan.GeneratedIdentityWidths["runs.id"] != 59 ||
		plan.ObservedIdentityWidths["runs.id"] != len(run.ID) || plan.ObservedIdentityWidths["run_logs.payload.id"] != 72 ||
		plan.RequiredMySQLDateTimeScale != 6 {
		t.Fatalf("ScyllaDB native history was not projected under its exact fence: %+v %v", plan, err)
	}
	if _, replay, err := f.reverseRowsPlan(t.Context(), auth, fence); err != nil || !bytes.Equal(raw, replay) {
		t.Fatalf("independent ScyllaDB reverse planning did not reproduce the evidence: %v", err)
	}
	if plan.ProjectedDateTimeCells["run_events.ts"] == 0 {
		t.Fatal("the ordinary settled Run did not exercise sub-microsecond SQL projection")
	}
	input, err := scylladb.ReadScyllaMySQLReverseRows(t.Context(), f.candidate, f.cli.config["VERIFY_PASSWORD"], f.sourceReader, f.intent,
		auth, fence, plan.SourceSHA256)
	if err != nil || input.Plan.SourceSHA256 != plan.SourceSHA256 {
		t.Fatalf("could not reproduce exact typed MySQL history and native evidence: %v", err)
	}
	originalEvents, logSeq, telemetrySeq := 0, int64(0), int64(0)
	var originalBinary, newBinary []byte
	var scriptArtifact, approvalArtifact bool
	for _, row := range input.MySQLRows {
		value := func(column string) any { return row.Values[slices.Index(row.Columns, column)] }
		switch row.Table {
		case "run_events":
			if value("run_id") != myScyllaFixtureRun {
				continue
			}
			originalEvents++
			switch value("seq") {
			case int64(0):
				if value("payload") != nil {
					t.Fatal("lost SQL NULL in frozen MySQL event")
				}
			case int64(2):
				raw, ok := value("payload").(json.RawMessage)
				if !ok || string(raw) != "null" {
					t.Fatal("lost JSON null in frozen MySQL event")
				}
			case int64(6):
				if value("event_id") != "approval" {
					t.Fatal("lost original sparse event coordinates")
				}
			default:
				t.Fatal("created an unproven original event during reverse export")
			}
		case "run_logs":
			if value("run_id") == run.ID {
				logSeq, _ = value("seq").(int64)
				var log domain.LogRecord
				task, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
				if err := json.Unmarshal(value("payload").(json.RawMessage), &log); err != nil || log.ID != task+"/3" || log.Body != "native retained stdout" || log.Timestamp.Nanosecond() != 456789123 {
					t.Fatalf("changed native stdout identity, payload or nanoseconds: %+v %v", log, err)
				}
			}
		case "run_telemetry":
			if value("run_id") == run.ID {
				telemetrySeq, _ = value("seq").(int64)
				var event domain.TelemetryEvent
				task, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
				if err := json.Unmarshal(value("payload").(json.RawMessage), &event); err != nil || event.ID != task+"/9" || event.Name != "reverse-fixture" || event.Timestamp.Nanosecond() != 456789124 {
					t.Fatalf("changed native observation identity, payload or nanoseconds: %+v %v", event, err)
				}
			}
		case "run_artifacts":
			if value("run_id") != run.ID {
				continue
			}
			id, _ := value("id").(string)
			blobID, _ := value("blob_id").(string)
			if id != "artifact-sc-"+blobID {
				t.Fatal("native artifact ID no longer binds its original blob identity")
			}
			switch value("path") {
			case "report.bin":
				scriptArtifact = blobID == reverseRowsBlobID(run.ID) && len(id) == 76
			case "decision.md":
				approvalArtifact = strings.HasPrefix(blobID, "native-approval-") && len(blobID) == 80 && len(id) == 92
			}
		case "run_artifact_blob_chunks":
			if value("run_id") == myScyllaFixtureRun {
				originalBinary = append(originalBinary, value("data").([]byte)...)
			} else if value("blob_id") == reverseRowsBlobID(run.ID) {
				newBinary = append(newBinary, value("data").([]byte)...)
			}
		}
	}
	if originalEvents != 3 || logSeq != 3 || telemetrySeq != 9 || len(originalBinary) != runstore.ArtifactChunkBytes+3 ||
		!bytes.Equal(newBinary, reverseRowsArtifact()) || !scriptArtifact || !approvalArtifact {
		t.Fatal("sparse cursor coordinates or binary content did not survive typed reverse export")
	}
	seenExactTime, seenExactEvent := false, false
	for _, row := range input.RequiredNative {
		if row.Table != "mantis_execution_run_commands" {
			continue
		}
		payload := row.Cells[slices.Index(row.Columns, `"run_payload"`)]
		var native domain.Run
		if json.Unmarshal(payload, &native) == nil && native.ID == run.ID {
			seenExactTime = native.CreatedAt.Equal(run.CreatedAt)
			seenExactEvent = slices.ContainsFunc(native.Events, func(event domain.RunEvent) bool {
				return event.ID == "native-settled-queued" && event.Timestamp.Equal(settledEventTime)
			})
		}
	}
	if !seenExactTime || !seenExactEvent {
		t.Fatal("exact original native nanoseconds were lost from the required evidence")
	}
	if result, err := scylladb.ReadScyllaMySQLReverseRows(t.Context(), f.candidate, f.cli.config["VERIFY_PASSWORD"], f.sourceReader, f.intent,
		auth, fence, strings.Repeat("a", 64)); err == nil || result.Plan.Kind != "" || len(result.MySQLRows)+len(result.RequiredNative) != 0 {
		t.Fatal("reverse history did not bind both sections to the exact source digest")
	}
	f.assertSourceFrozen(t)
	if dsn := os.Getenv(scyllaReverseCandidateFixtureDSN); dsn != "" {
		f.testScyllaReverseCandidate(t, dsn, plan, run, false)
	}
}

func reverseRowsWorkflow() domain.WorkflowDefinition {
	return domain.WorkflowDefinition{ID: "fixture-scylla-reverse-workflow", Name: "Reverse workflow", ProjectID: myScyllaFixtureProject,
		Version: 1, Revision: 1, Status: "published", SandboxSnapshot: domain.RunnerSandbox(domain.SandboxProfile{ID: "reverse-native", Driver: domain.SandboxDriverNative}),
		Nodes: []domain.WorkflowNode{
			{ID: "shell", Name: "Shell", Type: "script", Script: "printf 'hello\\n'", ArtifactOutputs: []domain.ArtifactContract{{Name: "report", Path: "report.bin", Required: true}}},
			{ID: "review", Name: "Review", Type: "approval"},
		}, Edges: []domain.WorkflowEdge{{ID: "then", Source: "shell", Target: "review", When: "success"}}}
}

func reverseRowsShellChain(workflow domain.WorkflowDefinition) bool {
	return workflow.ID == reverseRowsWorkflow().ID && len(workflow.Nodes) == 4
}

func (f mysqlScyllaHandoffFixture) assertScyllaShellChainReadback(t *testing.T, candidate reverseCandidateFixture, run domain.Run, tasks []domain.RunnerTask) {
	t.Helper()
	store, err := repo.OpenMySQLExecution(t.Context(), candidate.readerDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	actual, found := store.RunState(run.ID)
	if !found || actual.Status != "succeeded" || actual.AdmissionState != scylladb.FixedAdmissionReleased || actual.WorkspaceCleanedAt.IsZero() ||
		actual.ExecutionContext.IssueID != run.ExecutionContext.IssueID || actual.ExecutionContext.TaskID != run.ExecutionContext.TaskID || len(actual.Artifacts) != 4 {
		t.Fatalf("the original Run and its four artifacts did not survive MySQL readback: found=%t status=%s", found, actual.Status)
	}
	for _, gateID := range []string{"review-build", "review"} {
		gate := actual.Nodes[gateID]
		if gate == nil || gate.Approval == nil || gate.Approval.Attempt != 1 ||
			gate.Approval.UserID != myScyllaFixtureUser || gate.Approval.Login != myScyllaFixtureActor {
			t.Fatalf("lost the original approval for %s", gateID)
		}
	}
	clock := time.Date(2026, 12, 15, 1, 2, 3, 456789123, time.UTC)
	for i, expected := range tasks {
		actual, found := store.RunnerTask(expected.ID)
		coords := [][2]int64{{3, 9}, {2, 13}}[i]
		instant := clock.Add(time.Duration(3*i) * time.Nanosecond)
		events := store.RunnerTaskEvents(expected.ID)
		blobID := domain.RunnerOutputBlobID(expected.ID, "report.bin", 1)
		if !found || actual.ID != expected.ID || actual.NodeID != expected.NodeID || actual.RunID != run.ID || actual.Attempt != 1 || actual.Action != expected.Action ||
			actual.ExpectedWorkspaceIdentity != expected.ExpectedWorkspaceIdentity || actual.Outputs == nil || actual.Outputs.FileBlobs["report.bin"].ID != blobID ||
			len(events) != 2 || events[0].Seq != coords[0] || events[1].Seq != coords[1] || !events[0].Ts.Equal(instant) || !events[1].Ts.Equal(instant.Add(time.Nanosecond)) {
			t.Fatalf("lost the original Shell task, workspace or sparse events for %s", expected.NodeID)
		}
		artifact, ok := store.Artifact(run.ID, "artifact-sc-"+blobID)
		contents := [][]byte{reverseRowsArtifact(), []byte(reverseRowsReworkArtifact)}[i]
		if !ok || !bytes.Equal([]byte(artifact.Content), contents) {
			t.Fatalf("lost the exact binary for %s", expected.NodeID)
		}
		logs, logErr := store.QueryRunLogs(run.ID, expected.NodeID, 9*int64(i), 0, true, false, 10)
		telemetry, telemetryErr := store.QueryRunTelemetry(run.ID, expected.NodeID, "", 9*int64(i), 0, true, false, 10)
		if logErr != nil || telemetryErr != nil || logs.Sequence != 22 || telemetry.Sequence != 22 ||
			len(logs.Logs) != 1 || logs.Logs[0].ID != fmt.Sprintf("%s/%d", expected.ID, coords[0]) || logs.Logs[0].Context.Attempt != 1 ||
			len(telemetry.Events) != 1 || telemetry.Events[0].ID != fmt.Sprintf("%s/%d", expected.ID, coords[1]) || telemetry.Events[0].Context.Attempt != 1 {
			t.Fatalf("lost the stage or global timeline cursor for %s: %v %v", expected.NodeID, logErr, telemetryErr)
		}
	}
}

func (f mysqlScyllaHandoffFixture) seedReverseRowsWorkflow(t *testing.T, workflow domain.WorkflowDefinition) {
	t.Helper()
	body, err := json.Marshal(workflow)
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, f.sourceAdmin, "INSERT INTO workflows (id,name,version,revision,status,payload) VALUES (?,?,1,1,'published',?)", workflow.ID, workflow.Name, body)
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	f.query(t, "INSERT INTO "+f.table("workflows")+" (workflow_id,generic,revision_key,row_version,generation,revision,project_id,deleted,operation_id,updated_ns,payload) VALUES (?,false,0,1,1,1,?,false,?,?,?)",
		workflow.ID, workflow.ProjectID, op, time.Now().UnixNano(), body)
}

func reverseRowsArtifact() []byte {
	return append(bytes.Repeat([]byte{0x00, 0xff, 0xb3, 0x01}, runstore.ArtifactChunkBytes/4), 0x00, 0x97, 0xff)
}

func reverseRowsBlobID(runID string) string {
	task, _ := scylladb.FixedNativeScriptTaskID(runID, "shell", 1)
	return domain.RunnerOutputBlobID(task, "report.bin", 1)
}

func reverseRowsCheckpointFile(attempt int) []byte {
	// Incompressible fixture contents force the second SQL 060 chunk.
	body := make([]byte, (1<<20)+8192)
	_, _ = rand.New(rand.NewSource(int64(attempt))).Read(body)
	return body
}

func reverseRowsCheckpointBody(t *testing.T, attempt int) []byte {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, "result.bin")
	if err := os.WriteFile(path, reverseRowsCheckpointFile(attempt), 0600); err != nil {
		t.Fatal(err)
	}
	instant := time.Unix(1700000000+int64(attempt), 0).UTC()
	if err := os.Chtimes(path, instant, instant); err != nil {
		t.Fatal(err)
	}
	body, err := runtime.CreateWorkspaceCheckpointContext(t.Context(), root)
	if err != nil || len(body) <= 1<<20 || len(body) > 2<<20 {
		t.Fatalf("expected real two-chunk workspace archive: %v", err)
	}
	return body
}

func (f mysqlScyllaHandoffFixture) finishReverseRowsRun(t *testing.T, ctx context.Context, stores scyllaRunStores, run domain.Run, reworked bool) []domain.RunnerTask {
	t.Helper()
	runner := run.ExecutionContext.ExecutionRunnerID
	claim := func(wantAction string) domain.RunnerTask {
		var chosen domain.RunnerTask
		waitScyllaReverseRows(t, ctx, wantAction+" Runner task", func() bool {
			task, found, err := stores.tasks.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), time.Minute, true)
			if err != nil {
				t.Fatal(err)
			}
			if found && (task.RunID != run.ID || task.Action != wantAction) {
				t.Fatalf("claimed the wrong native Runner task %q", task.ID)
			}
			chosen = task
			return found
		})
		if err := stores.tasks.StartRunnerTask(chosen.ID, runner, chosen.Attempt, time.Now()); err != nil {
			t.Fatal(err)
		}
		return chosen
	}
	now := time.Date(2026, 12, 15, 1, 2, 3, 456789123, time.UTC)
	exit, identity := 0, strings.Repeat("b", 64)
	actor := scylladb.FixedNativeApprovalActor{UserID: myScyllaFixtureUser, Login: myScyllaFixtureActor}
	chain := reverseRowsShellChain(run.WorkflowSnapshot)
	terminalScript := func(node, gate string, attempt int, action string, wantEvents []domain.RunnerTaskEvent, contents []byte) domain.RunnerTask {
		t.Helper()
		task := claim(action)
		id, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", attempt)
		if task.NodeID != node || task.RunID != run.ID || !chain && task.ID != id || task.Attempt != 1 || attempt > 1 && (task.ExpectedWorkspaceIdentity != identity ||
			task.Invocation == nil || task.Invocation.HumanContext != reverseRowsReworkFeedback) {
			t.Fatalf("did not receive the exact Shell attempt %d: %+v", attempt, task)
		}
		if action == domain.RunnerTaskActionContinueScript && task.ExpectedWorkspaceIdentity != identity {
			t.Fatal("Shell chain continued with a different workspace identity")
		}
		if count, err := stores.tasks.AppendLeasedRunnerTaskEvents(task.ID, runner, task.Attempt, time.Now(), wantEvents); err != nil || count != len(wantEvents) {
			t.Fatalf("could not persist actual sparse Runner events: %d %v", count, err)
		}
		blobID := domain.RunnerOutputBlobID(task.ID, "report.bin", task.Attempt)
		blob, err := stores.artifacts.SaveArtifactBlob(ctx, run.ID, blobID, bytes.NewReader(contents))
		if err != nil {
			t.Fatal(err)
		}
		if err := stores.tasks.CompleteRunnerTask(task.ID, runner, task.Attempt, domain.RunnerTaskSuccess, &exit, "script outcome", "", nil,
			&domain.RunnerTaskOutputs{WorkspaceIdentity: identity, FileBlobs: map[string]domain.ArtifactBlob{"report.bin": blob}}, time.Now()); err != nil {
			t.Fatal(err)
		}
		waitScyllaReverseRows(t, ctx, "Worker to publish approval", func() bool {
			current, found := stores.runs.RunState(run.ID)
			return found && current.Status == "waiting" && current.Nodes[gate] != nil &&
				current.Nodes[gate].Status == "waiting_approval" && current.Nodes[gate].Attempt == attempt
		})
		if reworked && os.Getenv(scyllaReverseRowsFixtureEnv) == "checkpoint-rework" {
			bodies, err := scylladb.OpenCheckpointArchivesRepo(ctx, f.admin, f.candidate.Administrator.Keyspace)
			if err != nil {
				t.Fatal(err)
			}
			lease, err := stores.runs.BeginNativeWorkspaceCheckpoint(ctx, run.ID, scylladb.NativeWorkspaceCapture, stores.tasks)
			if err != nil {
				t.Fatal(err)
			}
			body := reverseRowsCheckpointBody(t, attempt)
			archive := scylladb.NativeWorkspaceCheckpointArchive{ID: lease.ID, Size: int64(len(body)), SHA256: scyllaReverseReceiptDigest(body)}
			if err := bodies.StageCheckpointArchive(ctx, run.ID, archive, bytes.NewReader(body)); err != nil {
				t.Fatal(err)
			}
			saved, err := stores.runs.FinishNativeWorkspaceCheckpoint(ctx, run.ID, lease, &archive, nil)
			if err != nil || saved.Status != "saved" || saved.Generation != int64(attempt) || saved.Archive == nil || *saved.Archive != archive {
				t.Fatalf("checkpoint attempt %d not bound to the saved archive: %v", attempt, err)
			}
		}
		return task
	}
	approve := func(node string, attempt int) {
		t.Helper()
		if _, err := stores.runs.ApproveFixedNativeRun(ctx, run.ID, myScyllaFixtureProject,
			domain.HumanDecision{NodeID: node, Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: attempt}, Context: "Review the native result", Reason: "Keep exact approval"},
			actor, stores.artifacts); err != nil {
			t.Fatal(err)
		}
	}
	firstGate := "review"
	if chain {
		firstGate = "review-build"
	}
	first := terminalScript("shell", firstGate, 1, "", []domain.RunnerTaskEvent{
		{Seq: 3, Type: "stdout", Data: "native retained stdout", Ts: now},
		{Seq: 9, Type: "observation", Data: `{"category":"fixture","name":"reverse-fixture"}`, Ts: now.Add(time.Nanosecond)},
	}, reverseRowsArtifact())
	gateAttempt, artifacts := 1, 2
	var chainTasks []domain.RunnerTask
	if chain {
		approve(firstGate, 1)
		second := terminalScript("verify", "review", 1, domain.RunnerTaskActionContinueScript, []domain.RunnerTaskEvent{
			{Seq: 2, Type: "stdout", Data: "verify retained stdout", Ts: now.Add(3 * time.Nanosecond)},
			{Seq: 13, Type: "observation", Data: `{"category":"fixture","name":"verify-fixture"}`, Ts: now.Add(4 * time.Nanosecond)},
		}, []byte(reverseRowsReworkArtifact))
		chainTasks = []domain.RunnerTask{first, second}
		artifacts = 4
	}
	if reworked {
		if _, err := stores.runs.RejectFixedNativeRun(ctx, run.ID, myScyllaFixtureProject,
			domain.RejectRequest{NodeID: "review", TargetID: "shell", Reason: reverseRowsReworkReason, Context: reverseRowsReworkContext,
				Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}},
			actor, stores.tasks, stores.artifacts); err != nil {
			t.Fatal(err)
		}
		terminalScript("shell", "review", 2, domain.RunnerTaskActionReworkScript, []domain.RunnerTaskEvent{
			{Seq: 2, Type: "stdout", Data: "reworked retained stdout", Ts: now.Add(3 * time.Nanosecond)},
			{Seq: 13, Type: "observation", Data: `{"category":"fixture","name":"reworked-fixture"}`, Ts: now.Add(4 * time.Nanosecond)},
		}, []byte(reverseRowsReworkArtifact))
		gateAttempt, artifacts = 2, 4
	}
	approve("review", gateAttempt)
	cleanup := claim(domain.RunnerTaskActionCleanupRun)
	outputs := &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}
	if cleanup.WorkspaceCleanupGeneration != 0 {
		outputs.WorkspaceCleanupWitness = strings.Repeat("c", 64)
		if f.recoveryFixture != nil {
			outputs.WorkspaceCleanupWitness = f.recoveryFixture.stage(t, cleanup)
		}
	}
	if reworked {
		if count, err := stores.tasks.AppendLeasedRunnerTaskEvents(cleanup.ID, runner, cleanup.Attempt, time.Now(), []domain.RunnerTaskEvent{
			{Seq: 7, Type: "system", Data: "native workspace cleanup", Ts: now.Add(7 * time.Nanosecond)},
		}); err != nil || count != 1 {
			t.Fatalf("could not preserve the cleanup-local Runner event: %d %v", count, err)
		}
	}
	if err := stores.tasks.CompleteRunnerTask(cleanup.ID, runner, cleanup.Attempt, domain.RunnerTaskSuccess, &exit, "", "", nil, outputs, time.Now()); err != nil {
		t.Fatal(err)
	}
	waitScyllaReverseRows(t, ctx, "Worker to confirm cleanup and release Runner admission", func() bool {
		current, found := stores.runs.RunState(run.ID)
		if !found || current.Status != "succeeded" || current.AdmissionState != scylladb.FixedAdmissionReleased ||
			current.WorkspaceCleanedAt.IsZero() || len(current.Artifacts) != artifacts {
			return false
		}
		// Publishing the terminal Run and acknowledging the queue receipt are
		// separate commits. Wait for the latter before stopping the Worker.
		var kind int
		statement := "SELECT kind FROM " + f.table("fixed_admission") + " WHERE runner_id=? AND kind=4 LIMIT 1"
		err := f.admin.QueryWithContext(ctx, statement, runner).Consistency(gocql.LocalQuorum).Scan(&kind)
		if err != nil && !errors.Is(err, gocql.ErrNotFound) {
			t.Fatal(err)
		}
		return errors.Is(err, gocql.ErrNotFound)
	})
	return chainTasks
}

const (
	reverseRowsReworkReason   = "revise the first native report"
	reverseRowsReworkContext  = "retain the original report and audit"
	reverseRowsReworkFeedback = reverseRowsReworkReason + "\n\n" + reverseRowsReworkContext
	reverseRowsReworkArtifact = "second report with distinct content\x00\xff"
)

func (f mysqlScyllaHandoffFixture) assertScyllaReverseReworkRows(t *testing.T, run domain.Run, plan scylladb.ScyllaMySQLReversePlan,
	raw []byte, err error, auth, fence string,
) {
	t.Helper()
	first, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
	second, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 2)
	if err != nil || plan.CatalogVersion != 25 || !slices.Equal(plan.NewRunIDs, []string{run.ID}) || !plan.RequiresReconciliation ||
		plan.AuthorizationSHA256 != auth || plan.FenceSHA256 != fence ||
		plan.MySQLRows["runs"] != 2 || plan.MySQLRows["run_logs"] != 3 || plan.MySQLRows["run_telemetry"] != 3 ||
		plan.MySQLRows["run_artifacts"] != 6 || plan.RequiredNativeRows["mantis_execution_runner_tasks"] != 13 ||
		plan.ObservedIdentityWidths["runner_tasks.id"] != len(second) || plan.GeneratedIdentityWidths["runner_tasks.id"] != len(second) {
		t.Fatalf("reworked Run did not project its exact settled history: %+v %v", plan, err)
	}
	if _, replay, err := f.reverseRowsPlan(t.Context(), auth, fence); err != nil || !bytes.Equal(raw, replay) {
		t.Fatalf("independent typed rework export changed the original receipt: %v", err)
	}
	input, err := scylladb.ReadScyllaMySQLReverseRows(t.Context(), f.candidate, f.cli.config["VERIFY_PASSWORD"], f.sourceReader,
		f.intent, auth, fence, plan.SourceSHA256)
	if err != nil {
		t.Fatal(err)
	}
	var nativeRun, projectedRun bool
	for _, row := range input.RequiredNative {
		if row.Table != "mantis_execution_run_commands" {
			continue
		}
		index := slices.Index(row.Columns, `"run_payload"`)
		if index < 0 {
			t.Fatal("missing Run graph in the native reverse archive")
		}
		raw := row.Cells[index]
		var archived domain.Run
		if json.Unmarshal(raw, &archived) == nil && archived.ID == run.ID {
			nativeRun = archived.CreatedAt.Equal(run.CreatedAt)
		}
	}
	secondBlob := domain.RunnerOutputBlobID(second, "report.bin", 1)
	var logIDs, telemetryIDs []string
	var artifacts, blobs, originalEvent, finalGate int
	for _, row := range input.MySQLRows {
		value := func(field string) any {
			i := slices.Index(row.Columns, field)
			if i < 0 {
				return nil
			}
			return row.Values[i]
		}
		if table := row.Table; table == "runs" && value("id") == run.ID {
			if value("log_sequence") != int64(22) || value("telemetry_sequence") != int64(22) {
				t.Fatal("reworked Run lost its cumulative high water mark")
			}
			projected, ok := value("created_at").(time.Time)
			projectedRun = ok && projected.Equal(run.CreatedAt.Truncate(time.Microsecond))
		}
		if value("run_id") != run.ID {
			continue
		}
		switch row.Table {
		case "run_logs":
			var log domain.LogRecord
			if err := json.Unmarshal(value("payload").(json.RawMessage), &log); err != nil {
				t.Fatal(err)
			}
			logIDs = append(logIDs, log.ID)
			if log.ID == first+"/3" && (log.Sequence != 3 || log.Context.Attempt != 1 || log.Timestamp.Nanosecond() != 456789123) ||
				log.ID == second+"/2" && (log.Sequence != 11 || log.Context.Attempt != 2 || log.Timestamp.Nanosecond() != 456789126) ||
				value("seq") != log.Sequence {
				t.Fatalf("lost sparse coordinates or nanosecond clock in reworked log: %+v", log)
			}
		case "run_telemetry":
			var event domain.TelemetryEvent
			if err := json.Unmarshal(value("payload").(json.RawMessage), &event); err != nil {
				t.Fatal(err)
			}
			telemetryIDs = append(telemetryIDs, event.ID)
			if event.ID == first+"/9" && (event.Sequence != 9 || event.Context.Attempt != 1 || event.Timestamp.Nanosecond() != 456789124) ||
				event.ID == second+"/13" && (event.Sequence != 22 || event.Context.Attempt != 2 || event.Timestamp.Nanosecond() != 456789127) ||
				value("seq") != event.Sequence {
				t.Fatalf("lost sparse coordinates or nanosecond clock in reworked telemetry: %+v", event)
			}
		case "run_events":
			if value("event_id") == "gate.rejected:"+first && value("node_id") == "review" &&
				value("message") == "打回到 shell："+reverseRowsReworkReason {
				originalEvent++
			}
		case "run_nodes":
			if value("node_id") == "review" {
				var node domain.NodeRun
				if err := json.Unmarshal(value("payload").(json.RawMessage), &node); err != nil {
					t.Fatal(err)
				}
				if node.Approval != nil && node.Approval.Attempt == 2 && node.Approval.UserID == myScyllaFixtureUser && node.Status == "succeeded" {
					finalGate++
				}
			}
		case "run_artifacts":
			id := value("blob_id").(string)
			attempt := value("attempt").(int64)
			if id == reverseRowsBlobID(run.ID) && attempt == 1 || strings.HasPrefix(id, "native-rework-") && attempt == 1 ||
				id == secondBlob && attempt == 2 || strings.HasPrefix(id, "native-approval-") && attempt == 2 {
				artifacts++
			}
		case "run_artifact_blob_chunks":
			id := value("blob_id").(string)
			body := string(value("data").([]byte))
			author := fmt.Sprintf("Rejected by %q (user %d)", myScyllaFixtureActor, myScyllaFixtureUser)
			if id == secondBlob && body == reverseRowsReworkArtifact ||
				strings.HasPrefix(id, "native-rework-") && strings.Contains(body, author) && strings.Contains(body, reverseRowsReworkFeedback) {
				blobs++
			}
		}
	}
	slices.Sort(logIDs)
	slices.Sort(telemetryIDs)
	wantLog, wantTelemetry := []string{first + "/3", second + "/2"}, []string{first + "/9", second + "/13"}
	slices.Sort(wantLog)
	slices.Sort(wantTelemetry)
	if !slices.Equal(logIDs, wantLog) || !slices.Equal(telemetryIDs, wantTelemetry) ||
		artifacts != 4 || blobs != 2 || originalEvent != 1 || finalGate != 1 {
		t.Fatalf("missing original/final task, audit, gate or attempt artifact from the typed rework history: %v %v %d %d %d %d",
			logIDs, telemetryIDs, artifacts, blobs, originalEvent, finalGate)
	}
	if !nativeRun || !projectedRun {
		t.Fatal("reworked Run lost its exact archived creation instant or its declared MySQL projection")
	}
	f.assertSourceFrozen(t)
}

func (f mysqlScyllaHandoffFixture) reverseFixtureRecoveryIndex(t *testing.T, run domain.Run) (string, int, int) {
	t.Helper()
	ctx := t.Context()
	id := strings.TrimPrefix(run.ID, "run-sc-")
	statement := "SELECT scope,shard,month,created_at_ns,command_id FROM " + f.table("run_index")
	rows := f.admin.QueryWithContext(ctx, statement).Consistency(gocql.LocalQuorum).Iter()
	var scope, address string
	var shard, month, recoveryShard, recoveryMonth, matches int
	var created int64
	for rows.Scan(&scope, &shard, &month, &created, &address) {
		if scope == "recovery" && address == id && created == run.CreatedAt.UnixNano() {
			matches++
			recoveryShard, recoveryMonth = shard, month
		}
	}
	if err := rows.Close(); err != nil || matches != 1 {
		t.Fatalf("settled native Run did not retain its original recovery coordinate: %d %v", matches, err)
	}
	statement = "SELECT month FROM " + f.table("run_index_buckets") + " WHERE scope=? AND shard=? AND month=?"
	if err := f.admin.QueryWithContext(ctx, statement, "fixed-submit:"+run.ExecutionContext.ExecutionRunnerID,
		recoveryShard%4, recoveryMonth).Consistency(gocql.LocalQuorum).Scan(&month); err != nil || month != recoveryMonth {
		t.Fatalf("settled native Run did not retain its exact fixed-submit bucket: %v", err)
	}
	return id, recoveryShard, recoveryMonth
}

func waitScyllaReverseRows(t *testing.T, ctx context.Context, name string, ready func() bool) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", name, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (f mysqlScyllaHandoffFixture) waitForRetiredReverseRunner(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	waitScyllaReverseRows(t, ctx, "retired Worker sessions to drain", func() bool {
		rows := f.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Iter()
		var user string
		found := false
		for rows.Scan(&user) {
			found = found || user == f.intent.RuntimeRole
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		return !found
	})
}

func (f mysqlScyllaHandoffFixture) reverseRowsPlan(ctx context.Context, auth, fence string, extraArgs ...string) (scylladb.ScyllaMySQLReversePlan, []byte, error) {
	var plan scylladb.ScyllaMySQLReversePlan
	attempt, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	args := append(mysqlScyllaFixtureArgs(migrationScyllaReversePlan, f.intent.Stage),
		"-"+scyllaVerifiedStageFlag+"="+f.intent.VerifiedStageSHA256, "-"+scyllaRuntimeRoleFlag+"="+f.intent.RuntimeRole,
		"-"+scyllaAuthorizationFlag+"="+auth, "-"+scyllaReverseFenceFlag+"="+fence)
	cmd := exec.CommandContext(attempt, f.cli.binary, append(args, extraArgs...)...)
	cmd.Dir, cmd.Env = f.cli.workdir, f.environment(f.cli.source)
	raw, err := cmd.Output()
	var exit *exec.ExitError
	body := string(raw)
	if errors.As(err, &exit) {
		body += string(exit.Stderr)
	}
	if reverseHandoffFixtureRedactor(f.cli.secrets).Replace(body) != body {
		return plan, nil, errors.New("ScyllaDB reverse plan exposed a fixture credential")
	}
	if err != nil {
		return plan, raw, fmt.Errorf("ScyllaDB reverse plan failed: %w: %s", err, body)
	}
	err = json.Unmarshal(raw, &plan)
	return plan, raw, err
}
