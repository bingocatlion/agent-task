// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type nativeMongoIssueReverseProof struct {
	task        domain.Task
	receiptBSON []byte
	runBSON     []byte
	runCreated  time.Time
	sequence    int64
}

func (f mysqlMongoHandoffFixture) publishMongoReverseNativeIssueDispatches(t *testing.T, runtime *mongo.Database,
	authorizationSHA string,
) []nativeMongoIssueReverseProof {
	t.Helper()
	ctx := t.Context()
	stores, audit, err := executionmongo.OpenExecutionStores(ctx, runtime, nil, executionmongo.MySQLMongoRuntimeIntent{
		JournalDatabase: f.intent.Candidate.JournalDatabase, CandidateIdentitySHA256: f.intent.Candidate.IdentitySHA256,
		AuthorizationSHA256: authorizationSHA,
	})
	if err != nil || audit.Version < 22 {
		t.Fatalf("open authorized MongoDB runtime: %v", err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	const runner = "disposable-native-issue-reverse-runner"
	if err := stores.Runners.RegisterRunner(domain.Runner{ID: runner, Status: domain.RunnerStatusOnline,
		OwnerUserID: myMongoFixtureUser, RunnerVersion: domain.RunnerVersionArtifactTransfer,
		SessionTokenHash: strings.Repeat("c", 64)}, false); err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.SetRunnerSharedProjects(runner, myMongoFixtureUser, []string{myMongoFixtureProject}); err != nil {
		t.Fatal(err)
	}
	workflow, ok := stores.Workflows.Workflow(myMongoFixtureWorkflow)
	if !ok {
		t.Fatal("authorized source lost its exact current workflow")
	}
	var proofs []nativeMongoIssueReverseProof
	for _, scenario := range []struct {
		issue, key, mode     string
		sequence, generation int64
	}{
		{mongoDispatchRecoveryIssue, "native-resume-original-task", "primary", 2, 2},
		{myMongoFixtureIssue, "native-explicit-rerun", "rerun", 3, 0},
	} {
		issue, digest, err := stores.Issues.IssueDispatchSource(ctx, scenario.issue, myMongoFixtureProject)
		if err != nil {
			t.Fatal(err)
		}
		command := issuestore.DispatchCommand{
			DispatchIntent: issuestore.DispatchIntent{IssueID: issue.ID, ProjectID: issue.ProjectID, Key: scenario.key,
				Mode: scenario.mode, ActorID: myMongoFixtureUser, Fingerprint: fmt.Sprintf("%x", sha256.Sum256([]byte(scenario.key)))},
			SourceDigest: digest,
		}
		at := time.Now().UTC().Truncate(time.Millisecond).Add(123456 * time.Nanosecond)
		draft := domain.Run{ID: scenario.key, WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "running",
			Input: issue.Title, CreatedAt: at, ExecutionContext: domain.TelemetryContext{
				ProjectID: issue.ProjectID, IssueID: issue.ID, IssueNumber: issue.Number, TaskID: command.TaskID(workflow.ID),
				ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true, ExecutionRunnerID: runner,
				ResponsibleUserID: myMongoFixtureUser,
			},
		}
		published, err := lifecycle.CreateIssueDispatchedRun(ctx, command, draft)
		if err != nil || !published.Created || published.Task.DispatchGeneration != scenario.generation || published.Task.RunID != draft.ID {
			t.Fatalf("publish authorized %s: %+v %v", scenario.mode, published, err)
		}
		if (scenario.mode == "primary" && published.Task.ID != mongoDispatchRecoveryTask) ||
			(scenario.mode == "rerun" && (published.Task.ID != command.TaskID(workflow.ID) || len(published.Task.ID) != 75)) {
			t.Fatal("native runtime did not retain the expected SQL Task alias or newly issued MongoDB Task ID")
		}
		const worker = "native-issue-roundtrip-fixture"
		generation := published.Run.Generation + 1
		if err := lifecycle.TryAcquireRunLease(draft.ID, worker, generation, time.Minute); err != nil {
			t.Fatalf("claim native dispatch lease: %v", err)
		}
		settled, found := stores.Runs.RunState(draft.ID)
		if !found || settled.Generation != generation {
			t.Fatal("could not read the exact leased Run")
		}
		settled.Status = "succeeded"
		if err := lifecycle.PutRun(settled); err != nil {
			t.Fatalf("settle the native Run through the execution repository: %v", err)
		}
		if err := stores.Runs.ReleaseRunLease(draft.ID, worker, generation); err != nil {
			t.Fatal(err)
		}
		replay, err := lifecycle.LookupIssueDispatch(ctx, command.DispatchIntent)
		if err != nil || replay.Created || replay.Task.ID != published.Task.ID || replay.Run.ID != draft.ID {
			t.Fatalf("exact MongoDB dispatch retry diverged before sealing: %v", err)
		}
		task, found, err := lifecycle.IssueDispatchTask(ctx, published.Task.ID)
		if err != nil || !found || task.Task.Status != "completed" || task.Task.DispatchGeneration != scenario.generation {
			t.Fatalf("read back settled native Task: %+v %v", task, err)
		}
		native, err := runtime.Collection("execution_issue_dispatches").FindOne(ctx, bson.D{{Key: "run_id", Value: draft.ID}}).Raw()
		sequence, hasSequence := native.Lookup("issue_sequence").AsInt64OK()
		if err != nil || !hasSequence || sequence != scenario.sequence {
			t.Fatalf("native receipt does not follow the original Issue sequence: %v", err)
		}
		runBSON, err := runtime.Collection("execution_run_snapshots").FindOne(ctx, bson.D{{Key: "_id", Value: draft.ID}}).Raw()
		if err != nil || !settled.CreatedAt.Equal(at) {
			t.Fatalf("native Run fixture lost its nanosecond timestamp: %v", err)
		}
		proofs = append(proofs, nativeMongoIssueReverseProof{task: task.Task, receiptBSON: native, runBSON: runBSON,
			runCreated: at, sequence: scenario.sequence})
	}
	// This Runner belongs only to the test fixture. Its source-local session
	// is retired before sealing; Run and Task evidence keeps its original ID.
	if err := stores.Runners.DeregisterRunner(runner, time.Now().UTC()); err != nil {
		t.Fatalf("retire the disposable MongoDB Runner: %v", err)
	}
	return proofs
}

func (f mysqlMongoHandoffFixture) prepareMongoReverseNativeIssueCandidate(t *testing.T, candidate reverseCandidateFixture, adminDSN string) {
	t.Helper()
	candidate.exec(t, "ALTER USER 'reverse_e2e_writer'@'%' ACCOUNT LOCK")
	apply := func() []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), f.client.binary, "-db-driver=mongodb", "-db-action="+migrationMongoReverseCandidateInit,
			"-"+mongoReverseTargetUUIDFlag+"="+candidate.binding.ServerUUID, "-"+mongoReverseTargetDBFlag+"="+candidate.binding.Database)
		cmd.Dir = f.client.workdir
		cmd.Env = []string{mongoReverseMySQLCandidateAdminEnv + "=" + adminDSN}
		report, err := f.client.output(cmd)
		redactor := reverseHandoffFixtureRedactor([]string{adminDSN})
		if err != nil {
			t.Fatalf("apply the audited MongoDB return catalog: %s", redactor.Replace(err.Error()))
		}
		if redactor.Replace(string(report)) != string(report) {
			t.Fatal("the candidate catalog command exposed a private credential")
		}
		return report
	}
	installed := apply()
	var receipt struct {
		Kind          string `json:"kind"`
		ReleaseSHA256 string `json:"releaseSha256"`
	}
	if err := json.Unmarshal(installed, &receipt); err != nil || receipt.Kind != "mongodb-mysql-reverse-candidate-catalog" || len(receipt.ReleaseSHA256) != 64 {
		t.Fatalf("the catalog command did not report its exact SQL digest: %v", err)
	}
	if replay := apply(); !bytes.Equal(installed, replay) {
		t.Fatal("catalog command did not replay its exact SQL receipt")
	}
	candidate.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(candidate.binding.Database)+
		".execution_mongodb_return_issue_evidence TO 'reverse_e2e_writer'@'%'")
	candidate.exec(t, "ALTER USER 'reverse_e2e_writer'@'%' ACCOUNT UNLOCK")
}

func assertMongoReverseNativeIssueDispatches(t *testing.T, candidate reverseCandidateFixture, sourceHistory reverseFixtureIssueDispatchHistory,
	proofs []nativeMongoIssueReverseProof,
) {
	t.Helper()
	ctx := t.Context()
	current := readReverseFixtureIssueDispatchHistory(t, candidate.admin, "")
	if len(proofs) != 2 || len(current.attempts) != 6 || len(current.tasks) != 3 {
		t.Fatalf("unexpected merged ledger counts: %d attempts and %d tasks", len(current.attempts), len(current.tasks))
	}
	for _, attempt := range sourceHistory.attempts {
		if !slices.Contains(current.attempts, attempt) {
			t.Fatalf("MySQL return omitted or changed an original SQL attempt %s generation %d", attempt.task, attempt.generation)
		}
	}
	for _, proof := range proofs {
		task := proof.task
		generation := max(1, task.DispatchGeneration)
		attempt := slices.IndexFunc(current.attempts, func(a reverseFixtureIssueDispatchAttempt) bool {
			return a.task == task.ID && a.generation == generation && a.sequence == proof.sequence && a.state == "started" && a.run == task.RunID
		})
		row := slices.IndexFunc(current.tasks, func(r reverseFixtureIssueDispatchTask) bool {
			return r.id == task.ID && r.issue == task.IssueID && r.run == task.RunID && r.status == "completed"
		})
		if attempt < 0 || row < 0 {
			t.Fatalf("missing exact native Task, Run or Issue sequence for %s", task.ID)
		}
		var persisted domain.Task
		if err := json.Unmarshal([]byte(current.tasks[row].payload), &persisted); err != nil ||
			persisted.DispatchGeneration != generation || !persisted.CreatedAt.Equal(task.CreatedAt) || !persisted.UpdatedAt.Equal(task.UpdatedAt) {
			t.Fatalf("return changed precise native Task timestamps or generation: %v", err)
		}
		var bindOK bool
		err := candidate.admin.QueryRowContext(ctx, `SELECT
			EXISTS (SELECT 1 FROM issues WHERE id = ? AND status = 'in_review' AND JSON_UNQUOTE(JSON_EXTRACT(payload,'$.latestTaskId')) = ?)
			AND EXISTS (SELECT 1 FROM runs WHERE id = ? AND JSON_UNQUOTE(JSON_EXTRACT(execution_context,'$.taskId')) = ? AND status = 'succeeded')`,
			task.IssueID, task.ID, task.RunID, task.ID).Scan(&bindOK)
		if err != nil || !bindOK {
			t.Fatalf("return did not project the native Issue/Task/Run linkage: %v", err)
		}
		var raw []byte
		err = candidate.admin.QueryRowContext(ctx, `SELECT payload FROM execution_mongodb_return_issue_evidence
			WHERE kind = 'receipt' AND record_id = ?`, task.RunID).Scan(&raw)
		if err != nil || !bytes.Equal(raw, proof.receiptBSON) {
			t.Fatalf("return did not preserve the exact native dispatch acknowledgement: %v", err)
		}
		err = candidate.admin.QueryRowContext(ctx, `SELECT payload FROM execution_mongodb_return_issue_evidence
			WHERE kind = 'run_snapshot' AND record_id = ?`, task.RunID).Scan(&raw)
		if err != nil || !bytes.Equal(raw, proof.runBSON) {
			t.Fatalf("return lost the exact BSON Run and its nanosecond time: %v", err)
		}
		var indexed time.Time
		if err := candidate.admin.QueryRowContext(ctx, `SELECT created_at FROM runs WHERE id = ?`, task.RunID).Scan(&indexed); err != nil ||
			!indexed.Equal(proof.runCreated.Truncate(time.Microsecond)) {
			t.Fatalf("return changed the indexed DATETIME(6) projection: %v", err)
		}
	}
}
