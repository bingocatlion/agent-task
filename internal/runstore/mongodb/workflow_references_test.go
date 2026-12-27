// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"fmt"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func TestMongoWorkflowDeletionPreservesActiveAndHistoricalReferences(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, runner = "workflow-deletion-project", "workflow-deletion-runner"
	const owner = int64(71)
	f.project(t, project, owner)
	f.runner(t, runner, owner, 10)
	f.share(t, runner, owner, project)

	workflows, err := OpenWorkflowsRepo(f.ctx, f.runs.db, WorkflowLookups{})
	if err != nil {
		t.Fatal(err)
	}
	issues := IssuesRepo{db: f.runs.db}
	workflow := saveMongoWorkflow(t, workflows, domain.WorkflowDefinition{
		ID: "workflow-with-references", Name: "Referenced LOOP", ProjectID: project, AutoSelectSandbox: true,
	})
	add := func(issue domain.Issue) {
		t.Helper()
		issue.ProjectID, issue.AssigneeUserID = project, owner
		if err := issues.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
	}
	add(domain.Issue{ID: "primary", Title: "Primary", WorkflowID: workflow.ID})
	add(domain.Issue{ID: "secondary", Title: "Secondary", WorkflowID: "unrelated",
		SOPBindings: []domain.IssueSOPBinding{{WorkflowID: "unrelated"}, {WorkflowID: workflow.ID}}})
	add(domain.Issue{ID: "prior-closed", Title: "Historical", Status: "closed", WorkflowID: workflow.ID})
	bound, err := issues.OpenWorkflowIssueIDs(f.ctx, workflow.ID)
	if err != nil || len(bound) != 2 || bound[0] != "primary" || bound[1] != "secondary" {
		t.Fatalf("active issue references = %v, %v", bound, err)
	}
	mustMongoProjectError(t, workflows.DeleteWorkflowForSnapshot(f.ctx, workflow), apperr.Conflict)
	for _, id := range bound {
		if _, err := issues.PatchIssue(id, func(issue *domain.Issue) error {
			issue.Status = "closed"
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	run := fixedTargetRun("run-with-history", project, runner, owner)
	run.WorkflowID, run.WorkflowSnapshot = workflow.ID, workflow
	entry := fixtureDispatch(project, run.ID)
	stored, created, err := f.runs.CreateDispatchedRun(f.ctx, run, entry, FixedTargetSettings{})
	if err != nil || !created {
		t.Fatalf("dispatch before attempted deletion: %t, %v", created, err)
	}
	if count, err := f.runs.ActiveWorkflowRunCount(f.ctx, workflow.ID); err != nil || count != 1 {
		t.Fatalf("active references = %d, %v", count, err)
	}
	mustMongoProjectError(t, workflows.DeleteWorkflowForSnapshot(f.ctx, workflow), apperr.Conflict)
	stored.Status = "failed"
	if err := f.runs.PutRun(stored); err != nil {
		t.Fatal(err)
	}
	if err := workflows.DeleteWorkflowForSnapshot(f.ctx, workflow); err != nil {
		t.Fatal(err)
	}
	if _, exists := workflows.Workflow(workflow.ID); exists {
		t.Fatal("workflow still exists after deletion")
	}
	replayed, created, err := f.runs.CreateDispatchedRun(f.ctx, run, entry, FixedTargetSettings{})
	if err != nil || created || replayed.ID != stored.ID || replayed.WorkflowSnapshot.ID != workflow.ID {
		t.Fatalf("historical replay after workflow deletion: %q, %t, %v", replayed.ID, created, err)
	}
	run.ID = "late-dispatch"
	if _, created, err := f.runs.CreateDispatchedRun(f.ctx, run, fixtureDispatch(project, run.ID), FixedTargetSettings{}); created || !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("a deleted LOOP admitted a new run: %t, %v", created, err)
	}
	_, err = issues.PatchIssue("prior-closed", func(issue *domain.Issue) error {
		issue.Status = "todo"
		return nil
	})
	mustMongoProjectError(t, err, apperr.Conflict)
}

func TestMongoWorkflowDeletionSerializesWithNewReferences(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const owner = int64(72)
	const sameProject, otherProject, runner = "workflow-delete-owner", "workflow-delete-borrower", "workflow-delete-racing-runner"
	f.project(t, sameProject, owner)
	f.project(t, otherProject, owner)
	f.runner(t, runner, owner, 10)
	f.share(t, runner, owner, sameProject, otherProject)
	workflows, err := OpenWorkflowsRepo(f.ctx, f.runs.db, WorkflowLookups{})
	if err != nil {
		t.Fatal(err)
	}
	issues := IssuesRepo{db: f.runs.db}
	for _, mode := range []string{"private-dispatch", "shared-dispatch", "project-auto", "private-issue", "shared-issue"} {
		t.Run(mode, func(t *testing.T) {
			for attempt := 0; attempt < 3; attempt++ {
				id := fmt.Sprintf("%s-%d", mode, attempt)
				shared := mode == "shared-dispatch" || mode == "shared-issue"
				project := sameProject
				if shared {
					project = otherProject
				}
				workflow := saveMongoWorkflow(t, workflows, domain.WorkflowDefinition{
					ID: id, Name: id, ProjectID: sameProject, Shared: shared, AutoSelectSandbox: true,
				})
				start := make(chan struct{})
				deleted, added := make(chan error, 1), make(chan error, 1)
				go func() {
					<-start
					deleted <- workflows.DeleteWorkflowForSnapshot(f.ctx, workflow)
				}()
				go func() {
					<-start
					if mode == "private-issue" || mode == "shared-issue" {
						added <- issues.PutIssue(domain.Issue{ID: id, Title: id, ProjectID: project,
							AssigneeUserID: owner, SOPBindings: []domain.IssueSOPBinding{{WorkflowID: id}}})
						return
					}
					run := fixedTargetRun(id, project, runner, owner)
					if mode == "project-auto" {
						run = projectAutoFixtureRun(project, id, owner)
					}
					run.WorkflowID, run.WorkflowSnapshot = id, workflow
					_, _, err := f.runs.CreateDispatchedRun(f.ctx, run, fixtureDispatch(project, id), FixedTargetSettings{})
					added <- err
				}()
				close(start)
				deleteErr, addErr := <-deleted, <-added
				_, stillExists := workflows.Workflow(id)
				if (deleteErr == nil) == (addErr == nil) || stillExists != (addErr == nil) {
					t.Fatalf("deletion and reference did not serialize: workflow present=%t deletion=%v reference=%v", stillExists, deleteErr, addErr)
				}
				if deleteErr != nil {
					mustMongoProjectError(t, deleteErr, apperr.Conflict)
				} else if !errors.Is(addErr, runstore.ErrRunDispatchConflict) {
					mustMongoProjectError(t, addErr, apperr.Conflict)
				}
			}
		})
	}
}
