// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
)

func TestScyllaImportedIssueDispatchContinuesOriginalTask(t *testing.T) {
	f := testScyllaIssueDispatchesWithCatalog(t, true)
	const issueID = "scylla-imported-released-issue"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "resume-original-task", "primary", f.actor)
	original := f.seedImportedIssueTask(t, issueID, draft.WorkflowID, "retired-original-sql-task", "released", 1)
	f.publishImportedIssueFixture(t, 1)

	read, found, err := f.right.IssueDispatchTask(f.ctx, original.ID)
	if err != nil || !found || read.ProjectID != f.project.ID || read.Task.DispatchGeneration != 1 || !issuestore.IsAbandonedDispatch(read.Task) ||
		!read.Task.CreatedAt.Equal(original.CreatedAt) {
		t.Fatalf("historical Task did not retain its exact identity and retired status: %+v %t %v", read, found, err)
	}
	if _, err := f.left.LookupIssueDispatch(f.ctx, command.DispatchIntent); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("historical Task created a synthetic keyed receipt: %v", err)
	}
	supplied := draft
	supplied.ExecutionContext.TaskID = original.ID
	if _, err := f.right.CreateIssueDispatchedRun(f.ctx, command, supplied); !errors.Is(err, runstore.ErrRunDispatchRequired) {
		t.Fatalf("draft using an unverified SQL alias was accepted: %v", err)
	}
	supplied = draft
	supplied.IssueDispatchGeneration = 2
	if _, err := f.left.CreateIssueDispatchedRun(f.ctx, command, supplied); !errors.Is(err, runstore.ErrRunDispatchRequired) {
		t.Fatalf("caller supplied a SQL reservation generation: %v", err)
	}

	other, otherDraft := f.prepareFixtureDispatch(t, issueID, "racing-primary-key", "primary", f.actor)
	type outcome struct {
		command issuestore.DispatchCommand
		result  issuestore.DispatchResult
		err     error
	}
	start := make(chan struct{})
	done := make(chan outcome, 2)
	for _, peer := range []struct {
		store   *IssueDispatches
		command issuestore.DispatchCommand
		draft   domain.Run
	}{{f.left, command, draft}, {f.right, other, otherDraft}} {
		go func() {
			<-start
			result, err := peer.store.CreateIssueDispatchedRun(f.ctx, peer.command, peer.draft)
			done <- outcome{peer.command, result, err}
		}()
	}
	close(start)
	var winner outcome
	for range 2 {
		got := <-done
		if got.err == nil {
			if winner.result.Run.ID != "" || got.result.Task.ID != original.ID || got.result.Task.DispatchGeneration != 2 ||
				!got.result.Task.CreatedAt.Equal(original.CreatedAt) || got.result.Run.ExecutionContext.TaskID != original.ID {
				t.Fatalf("racing native publication changed the reserved original Task: %+v", got)
			}
			winner = got
		} else if !errors.Is(got.err, issuestore.ErrDispatchAlreadyStarted) && !errors.Is(got.err, issuestore.ErrDispatchSourceChanged) {
			t.Fatalf("unexpected losing publication error: %v", got.err)
		}
	}
	if winner.result.Run.ID == "" {
		t.Fatal("no candidate published the native continuation")
	}
	ticket := f.ticket(t, winner.result.Run, FixedAdmissionQueued)
	settleScyllaIssueFixtureRun(t, f.ctx, f.peer.queue, f.peer.runs, ticket)
	f.reconcileFixtureIssue(t, issueID)
	read, found, err = f.right.IssueDispatchTask(f.ctx, original.ID)
	if err != nil || !found || read.Task.Status != "failed" || read.Task.RunID != winner.result.Run.ID || read.Task.DispatchGeneration != 2 {
		t.Fatalf("native Task progress lost its generation or scoped Run: %+v %t %v", read, found, err)
	}
	replay, err := f.left.LookupIssueDispatch(f.ctx, winner.command.DispatchIntent)
	if err != nil || replay.Created || replay.Task.Status != "queued" || replay.Task.RunID != read.Task.RunID || replay.Task.DispatchGeneration != 2 {
		t.Fatalf("progress rewrote the original acknowledgement: %+v %v", replay, err)
	}
	history, err := f.right.issues.readImportedIssueHistory(f.ctx, issueID, f.project.ID)
	if err != nil || !issuestore.IsAbandonedDispatch(history.tasks[original.ID].task) || history.tasks[original.ID].task.DispatchGeneration != 1 {
		t.Fatalf("native publication modified the historical SQL archive: %+v %v", history, err)
	}
}

func TestScyllaImportedFailedTaskConsumesOnlyItsWorkflow(t *testing.T) {
	f := testScyllaIssueDispatchesWithCatalog(t, true)
	const issueID = "scylla-imported-failed-issue"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "blocked-primary", "primary", f.actor)
	original := f.seedImportedIssueTask(t, issueID, draft.WorkflowID, "old-sql-failed-task", "failed", 1)
	if _, found, err := f.right.IssueDispatchTask(f.ctx, original.ID); found || !errors.Is(err, errMySQLRunImportPending) {
		t.Fatalf("unpublished import was visible as an original Task: found=%t err=%v", found, err)
	}
	if _, err := f.left.CreateIssueDispatchedRun(f.ctx, command, draft); !errors.Is(err, errMySQLRunImportPending) {
		t.Fatalf("dispatch did not wait for the import publication: %v", err)
	}
	if _, found, err := f.right.issues.readIssueDispatch(f.ctx, issueID, command.Key); found || err != nil {
		t.Fatalf("refused unpublished import created a native receipt: found=%t err=%v", found, err)
	}
	f.publishImportedIssueFixture(t, 1)
	if _, err := f.left.CreateIssueDispatchedRun(f.ctx, command, draft); !errors.Is(err, issuestore.ErrDispatchAlreadyStarted) {
		t.Fatalf("failed SQL attempt left its first-dispatch lane open: %v", err)
	}
	other, alternate := f.prepareFixtureDispatch(t, issueID, "allowed-other-workflow", "primary", f.actor)
	alternate.WorkflowID, alternate.WorkflowSnapshot.ID = "other-import-workflow", "other-import-workflow"
	alternate.ExecutionContext.TaskID = other.TaskID(alternate.WorkflowID)
	native, err := f.left.CreateIssueDispatchedRun(f.ctx, other, alternate)
	if err != nil || !native.Created || native.Task.ID == original.ID || native.Task.WorkflowID != alternate.WorkflowID {
		t.Fatalf("imported failure consumed a different workflow's first dispatch: %+v %v", native, err)
	}
	rerun, next := f.prepareFixtureDispatch(t, issueID, "explicit-rerun-of-sql-task", "rerun", f.actor)
	got, err := f.right.CreateIssueDispatchedRun(f.ctx, rerun, next)
	if err != nil || !got.Created || got.Task.ID == original.ID || got.Task.DispatchGeneration != 0 {
		t.Fatalf("explicit rerun did not use its own native identity: %+v %v", got, err)
	}
	prior, found, err := f.left.IssueDispatchTask(f.ctx, original.ID)
	if err != nil || !found || prior.Task.Status != "failed" || prior.Task.RunID != "" || prior.Task.DispatchGeneration != 1 {
		t.Fatalf("rerun modified the failed original Task: %+v %t %v", prior, found, err)
	}
}

func (f scyllaIssueDispatchFixture) seedImportedIssueTask(t *testing.T, issueID, workflowID, taskID, state string, generation int64) domain.Task {
	t.Helper()
	created := time.Date(2020, 3, 4, 5, 6, 7, 123456789, time.UTC)
	finished := created.Add(time.Second)
	reservation := domain.Task{ID: taskID, IssueID: issueID, WorkflowID: workflowID, DispatchMode: "primary", DispatchGeneration: generation,
		CreatedAt: created, UpdatedAt: created, Status: "queued"}
	reserved := marshalImportedIssueFixture(t, reservation)
	attempt := executionstorage.MySQLIssueDispatchAttempt{TaskID: taskID, IssueID: issueID, WorkflowID: workflowID, ProjectID: f.project.ID,
		State: state, Generation: generation, IssueSequence: generation, Reservation: reserved, FinishedAt: finished.Format(time.RFC3339Nano)}
	if state == "abandoned" {
		attempt.ActorID, attempt.Reason = f.actor, "retired SQL generation"
	}
	task := reservation
	task.Status, task.UpdatedAt = issuestore.TaskStatusDispatchAbandoned, finished
	if state == "failed" {
		task.Status = "failed"
	}
	body := marshalImportedIssueFixture(t, task)
	stored := executionstorage.MySQLIssueDispatchTask{ID: taskID, IssueID: issueID, Status: task.Status, Payload: body, CreatedAt: created, UpdatedAt: finished}
	query := "INSERT INTO " + f.left.issues.dispatchImports + " (issue_id,kind,entry_id,project_id,payload) VALUES (?,?,?,?,?)"
	key := strconv.Itoa(len(taskID)) + ":" + taskID + ":" + strconv.FormatInt(generation, 10)
	for _, row := range []struct {
		kind  int
		entry string
		body  []byte
	}{
		{mysqlIssueDispatchAttemptKind, key, marshalImportedIssueFixture(t, []any{attempt, reserved})},
		{mysqlIssueDispatchTaskKind, taskID, marshalImportedIssueFixture(t, []any{stored, body})},
	} {
		if err := f.left.issues.query(f.ctx, query, issueID, row.kind, row.entry, f.project.ID, row.body).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	return task
}

func (f scyllaIssueDispatchFixture) publishImportedIssueFixture(t *testing.T, tasks int) {
	t.Helper()
	sha := issueDispatchDigest([]byte("authorized fixture proof"))
	receipt := MySQLScyllaProjectReceipt{Kind: mySQLScyllaStageKind, Version: executionstorage.MySQLMongoIssueDispatchExportVersion,
		MySQLScyllaProjectMigration: MySQLScyllaProjectMigration{ProjectID: f.project.ID, BatchID: "imported-issues-test", SourceSHA256: sha,
			SourceIdentitySHA256: sha, TargetIdentitySHA256: sha}, NativeIssueDispatchSHA256: sha, CompletedAt: time.Now().UTC(),
		Counts: executionstorage.MySQLMongoProjectCounts{IssueDispatchAttempts: tasks, IssueDispatchTasks: tasks}}
	query := "INSERT INTO " + f.left.issues.dispatchImportPublication + " (project_id,batch_id,source_sha256,source_identity_sha256,receipt) VALUES (?,?,?,?,?)"
	if err := f.left.issues.query(f.ctx, query, f.project.ID, receipt.batchUUID(), sha, sha, marshalImportedIssueFixture(t, receipt)).Exec(); err != nil {
		t.Fatal(err)
	}
}

func marshalImportedIssueFixture(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
