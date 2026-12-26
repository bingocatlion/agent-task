// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoImportedIssueDispatchReusesRetiredPrimaryTask(t *testing.T) {
	for _, state := range []string{"released", "abandoned"} {
		t.Run(state, func(t *testing.T) {
			f, issues, api, intent := newMongoIssueDispatchFixture(t)
			peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
			historical, importedAttempt := insertImportedIssueTaskFixture(t, f, issues, intent, state)
			issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
			command := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
			tasks := f.runs.db.Collection(issueDispatchTasks)
			oldTask := rawIssueDispatchFixture(t, f.ctx, tasks, historical.ID)
			attempts := f.runs.db.Collection(issueDispatchAttempts)
			oldAttempt, err := attempts.FindOne(f.ctx, idFilter(importedAttempt.ID)).Raw()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := api.LookupIssueDispatch(f.ctx, intent); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				t.Fatalf("an imported reservation acted as a keyed acknowledgement: %v", err)
			}
			previous, found, err := api.IssueDispatchTask(f.ctx, historical.ID)
			if err != nil || !found || previous.ProjectID != intent.ProjectID || previous.Task.Status != historical.Status ||
				!previous.Task.CreatedAt.Equal(historical.CreatedAt) || previous.Task.DispatchGeneration != historical.DispatchGeneration {
				t.Fatalf("original retired task not readable: %+v %t %v", previous, found, err)
			}
			stale := issueDispatchRunFixture(issue, intent, "stale-sql-draft")
			stale.ExecutionContext.TaskID = historical.ID
			if _, err := api.CreateIssueDispatchedRun(f.ctx, command, stale); !errors.Is(err, runstore.ErrRunDispatchRequired) {
				t.Fatalf("caller-supplied historical ID bypassed native draft validation: %v", err)
			}
			stale.ExecutionContext.TaskID, stale.IssueDispatchGeneration = intent.TaskID(issue.WorkflowID), 1
			if _, err := api.CreateIssueDispatchedRun(f.ctx, command, stale); !errors.Is(err, runstore.ErrRunDispatchRequired) {
				t.Fatalf("caller-supplied SQL generation bypassed native draft validation: %v", err)
			}

			start := make(chan struct{})
			type publication struct {
				result IssueDispatchResult
				err    error
			}
			out := make(chan publication, 2)
			for id, store := range map[string]*FixedTargetLifecycle{"imported-reuse-one": api, "imported-reuse-peer": peer} {
				go func() {
					<-start
					result, err := store.CreateIssueDispatchedRun(f.ctx, command, issueDispatchRunFixture(issue, intent, id))
					out <- publication{result, err}
				}()
			}
			close(start)
			first, second := <-out, <-out
			for _, got := range []publication{first, second} {
				if got.err != nil || got.result.Run.ID == "" || got.result.Run.ExecutionContext.TaskID != historical.ID ||
					got.result.Task.ID != historical.ID || got.result.Task.DispatchGeneration != historical.DispatchGeneration+1 ||
					got.result.Task.DispatchReservedAt == nil || !got.result.Task.CreatedAt.Equal(historical.CreatedAt) {
					t.Fatalf("reuse lost the original Task identity or generation: %+v", got)
				}
			}
			if first.result.Created == second.result.Created || first.result.Run.ID != second.result.Run.ID {
				t.Fatalf("concurrent retries did not resolve to a single native Run: %+v %+v", first, second)
			}
			requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
			requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 1)
			current, _ := issues.Issue(issue.ID)
			if current.LatestTaskID != historical.ID || len(current.Operations) != 2 || current.Operations[0].Action != state || current.Operations[1].Action != "dispatch" {
				t.Fatalf("native publication changed imported operations or lost the Issue backlink: %+v", current)
			}
			newAttempt, err := attempts.FindOne(f.ctx, idFilter(importedAttempt.ID)).Raw()
			if err != nil || !bytes.Equal(oldAttempt, newAttempt) || !bytes.Equal(oldTask, rawIssueDispatchFixture(t, f.ctx, tasks, historical.ID)) {
				t.Fatalf("native dispatch rewrote SQL migration evidence: %v", err)
			}

			run := first.result.Run
			run.Status = "succeeded"
			if err := peer.PutRun(run); err != nil {
				t.Fatal(err)
			}
			listed, err := peer.IssueDispatchTasks(f.ctx)
			if err != nil || len(listed) != 1 || listed[0].Task.ID != historical.ID || listed[0].Task.Status != "completed" {
				t.Fatalf("task list did not return the current native generation: %+v %v", listed, err)
			}
			replayed, err := api.LookupIssueDispatch(f.ctx, intent)
			if err != nil || replayed.Task.Status != first.result.Task.Status || replayed.Task.RunID != run.ID {
				t.Fatalf("current task progress changed the replay acknowledgement: %+v %v", replayed, err)
			}
			if _, err := f.runs.db.Collection(issueDispatchReceipts).UpdateOne(f.ctx, idFilter(issueDispatchIdentity(intent)), setFields(bson.D{
				{Key: "imported_from.generation", Value: historical.DispatchGeneration + 1},
			})); err != nil {
				t.Fatal(err)
			}
			if _, err := api.LookupIssueDispatch(f.ctx, intent); !errors.Is(err, runstore.ErrRunDispatchConflict) {
				t.Fatalf("replay accepted an unproven historical generation: %v", err)
			}
		})
	}
}

func TestMongoImportedIssueDispatchRequiresOriginalReservationProof(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	historical, attempt := insertImportedIssueTaskFixture(t, f, issues, intent, "released")
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	command := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
	draft := issueDispatchRunFixture(issue, intent, "original-reservation-proof")
	attempts := f.runs.db.Collection(issueDispatchAttempts)
	key := idFilter(attempt.ID)
	tasks := f.runs.db.Collection(issueDispatchTasks)
	originalTask := rawIssueDispatchFixture(t, f.ctx, tasks, historical.ID)
	assertNoPublication := func(t *testing.T) {
		t.Helper()
		if got, err := peer.CreateIssueDispatchedRun(f.ctx, command, draft); !errors.Is(err, runstore.ErrRunDispatchConflict) || got.Run.ID != "" {
			t.Fatalf("imported Task was reused without its original reservation: %+v %v", got, err)
		}
		requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 0)
		requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 0)
		if current, found := issues.Issue(issue.ID); !found || current.LatestTaskID != "" ||
			len(current.Operations) != len(issue.Operations) || !bytes.Equal(originalTask, rawIssueDispatchFixture(t, f.ctx, tasks, historical.ID)) {
			t.Fatalf("rejected takeover modified the original Issue or recorded Task: %+v", current)
		}
	}
	t.Run("wrong_scope", func(t *testing.T) {
		wrongScope := attempt
		wrongScope.ProjectID = "unrelated-historical-project"
		if _, err := attempts.ReplaceOne(f.ctx, key, wrongScope); err != nil {
			t.Fatal(err)
		}
		assertNoPublication(t)
	})
	t.Run("wrong_reservation", func(t *testing.T) {
		wrongReservation := attempt
		var reservation domain.Task
		if err := json.Unmarshal(attempt.Reservation, &reservation); err != nil {
			t.Fatal(err)
		}
		reservation.CreatedAt = reservation.CreatedAt.Add(time.Second)
		payload, err := json.Marshal(reservation)
		if err != nil {
			t.Fatal(err)
		}
		wrongReservation.Reservation = payload
		if _, err := attempts.ReplaceOne(f.ctx, key, wrongReservation); err != nil {
			t.Fatal(err)
		}
		assertNoPublication(t)
	})
	t.Run("missing_attempt", func(t *testing.T) {
		if _, err := attempts.DeleteOne(f.ctx, key); err != nil {
			t.Fatal(err)
		}
		assertNoPublication(t)
	})
	if _, err := attempts.InsertOne(f.ctx, attempt); err != nil {
		t.Fatal(err)
	}
	result, err := peer.CreateIssueDispatchedRun(f.ctx, command, draft)
	if err != nil || !result.Created || result.Task.ID != historical.ID || result.Task.DispatchGeneration != historical.DispatchGeneration+1 {
		t.Fatalf("reinstated proof did not restore takeover of the original Task: %+v %v", result, err)
	}
	if !bytes.Equal(originalTask, rawIssueDispatchFixture(t, f.ctx, tasks, historical.ID)) {
		t.Fatal("native takeover replaced the imported Task evidence")
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 1)
}

func TestMongoImportedFailedIssueDispatchConsumesWorkflowWithoutKeyedReceipt(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	historical, _ := insertImportedIssueTaskFixture(t, f, issues, intent, "failed")
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	if busy, err := api.issueClosureBusy(f.ctx, issue); busy || err != nil {
		t.Fatalf("imported settled Task incorrectly kept the Issue busy: %t %v", busy, err)
	}
	if _, err := api.LookupIssueDispatch(f.ctx, intent); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("the original failed Task acquired a synthetic acknowledgement: %v", err)
	}
	if _, err := api.CreateIssueDispatchedRun(f.ctx, IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest},
		issueDispatchRunFixture(issue, intent, "blocked-imported-first")); !errors.Is(err, ErrIssueDispatchAlreadyStarted) {
		t.Fatalf("an imported failed Task did not consume first dispatch: %v", err)
	}
	rerun := intent
	rerun.Mode, rerun.Key, rerun.Fingerprint = "rerun", "rerun-imported-failed", digestBytes([]byte("rerun historical failure"))
	got, err := api.CreateIssueDispatchedRun(f.ctx, IssueDispatchCommand{DispatchIntent: rerun, SourceDigest: digest},
		issueDispatchRunFixture(issue, rerun, "rerun-imported-failed"))
	if err != nil || !got.Created || got.Task.ID != rerun.TaskID(issue.WorkflowID) || got.Task.DispatchGeneration != 0 {
		t.Fatalf("explicit rerun could not follow an imported failure: %+v %v", got, err)
	}
	prior, found, err := api.IssueDispatchTask(f.ctx, historical.ID)
	if err != nil || !found || prior.Task.Status != "failed" || prior.Task.RunID != "" || prior.Task.DispatchGeneration != historical.DispatchGeneration {
		t.Fatalf("rerun did not preserve the original failed Task: %+v %t %v", prior, found, err)
	}
	const destination = "imported-issue-new-project"
	f.project(t, destination, issue.AssigneeUserID)
	if _, err := issues.PatchIssue(issue.ID, func(current *domain.Issue) error {
		current.ProjectID = destination
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := api.IssueDispatchTask(f.ctx, historical.ID); found || err != nil {
		t.Fatalf("moved Issue exposed a Task frozen in a different project: %t %v", found, err)
	}
	listed, err := api.IssueDispatchTasks(f.ctx)
	if err != nil || len(listed) != 0 {
		t.Fatalf("moved Issue exposed source-project Tasks in the list: %+v %v", listed, err)
	}
}

func insertImportedIssueTaskFixture(t *testing.T, f mongoFixedTargetFixture, issues *IssuesRepo, intent IssueDispatchIntent, state string) (domain.Task, issueDispatchAttemptDoc) {
	t.Helper()
	created := time.Date(2020, 3, 4, 5, 6, 7, 123456789, time.UTC)
	finished := created.Add(time.Second)
	issue, _ := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	generation, sequence := int64(1), int64(1)
	if state == "abandoned" {
		generation, sequence = 0, 0
	}
	task := domain.Task{ID: "task-primary-historical-sql-id", IssueID: issue.ID, WorkflowID: issue.WorkflowID, Status: "queued",
		DispatchMode: "primary", DispatchGeneration: generation, CreatedAt: created, UpdatedAt: created}
	reservation, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	attempt := issueDispatchAttemptDoc{ID: issueDispatchAttemptID{TaskID: task.ID, Generation: generation}, IssueID: issue.ID,
		ProjectID: issue.ProjectID, WorkflowID: issue.WorkflowID, State: state, IssueSequence: sequence,
		FinishedAt: finished.Format(time.RFC3339Nano), Reservation: reservation}
	if state == "abandoned" {
		attempt.ActorID, attempt.Reason = intent.ActorID, "Retired SQL writer"
	}
	if _, err := f.runs.db.Collection(issueDispatchAttempts).InsertOne(f.ctx, attempt); err != nil {
		t.Fatal(err)
	}
	task.Status, task.UpdatedAt = issuestore.TaskStatusDispatchAbandoned, finished
	if state == "failed" {
		task.Status = "failed"
	}
	payload, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	doc := issueDispatchTaskDoc{ID: task.ID, IssueID: issue.ID, ProjectID: issue.ProjectID, WorkflowID: issue.WorkflowID, Status: task.Status,
		Generation: generation, IssueSequence: sequence, Payload: payload, CreatedAt: created.Format(time.RFC3339Nano), UpdatedAt: finished.Format(time.RFC3339Nano)}
	if _, err := f.runs.db.Collection(issueDispatchTasks).InsertOne(f.ctx, doc); err != nil {
		t.Fatal(err)
	}
	if _, err := issues.PatchIssue(issue.ID, func(current *domain.Issue) error {
		if state == "failed" {
			current.LatestTaskID, current.Status = task.ID, "blocked"
		}
		current.AppendOperation(domain.IssueOperation{At: finished, ActorUserID: intent.ActorID, Action: state})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return task, attempt
}
