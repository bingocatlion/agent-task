// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"gorm.io/gorm"
)

const recoveredMR = "https://git.example.com/org/recovery/-/merge_requests/24"

func newDeliveryRecoveryFixture(t *testing.T, linkOnly bool) (*Store, domain.Issue, domain.Task, domain.Run) {
	t.Helper()
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	issue := domain.Issue{
		ID: "delivery-recovery-issue", ProjectID: "platform", Status: "in_progress",
		LatestTaskID: "delivery-recovery-task", Title: "Initial title",
	}
	if linkOnly {
		issue.Status = "done"
		issue.DeliveryState = "merged"
		issue.DeliveryUpdatedAt = time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	}
	task := domain.Task{ID: issue.LatestTaskID, IssueID: issue.ID, RunID: "delivery-recovery-run", Status: "completed"}
	run := domain.Run{
		ID: task.RunID, Status: "succeeded", UpdatedAt: time.Now().UTC().Truncate(time.Second),
		ExecutionContext: domain.TelemetryContext{ProjectID: issue.ProjectID, IssueID: issue.ID},
		Repositories:     []domain.RepositoryContext{{GongfengProjectID: "org/recovery"}},
		Artifacts:        []domain.Artifact{{Name: "mr-body", Content: recoveredMR}},
	}
	for _, err := range []error{store.PutIssue(issue), store.PutTask(task), store.PutRun(run)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return store, issue, task, run
}

func TestDeliveryRecoveryDoesNotCommitStaleRun(t *testing.T) {
	cases := []struct {
		name       string
		editIssue  func(*domain.Issue)
		editTask   func(*domain.Task)
		replaceRun bool
	}{
		{name: "issue moved", editIssue: func(issue *domain.Issue) { issue.ProjectID = "other-project" }},
		{name: "task replaced", editIssue: func(issue *domain.Issue) { issue.LatestTaskID = "newer-task" }},
		{name: "issue reopened", editIssue: func(issue *domain.Issue) {
			issue.DeliveryState, issue.Status = "reopened", "todo"
			issue.DeliveryUpdatedAt = time.Now().UTC().Truncate(time.Second)
		}},
		{name: "task rebound", editTask: func(task *domain.Task) { task.RunID = "newer-run" }},
		{name: "run generation replaced", replaceRun: true},
	}
	for _, mode := range []string{"completed", "links"} {
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				linkOnly := mode == "links"
				store, original, task, run := newDeliveryRecoveryFixture(t, linkOnly)
				if err := store.PutProject(domain.Project{ID: "other-project", Name: "Other project"}); err != nil {
					t.Fatal(err)
				}
				var changed bool
				var expected = original
				const hook = "test:concurrent_delivery_recovery_writer"
				if err := store.DB.Callback().Query().After("gorm:query").Register(hook, func(tx *gorm.DB) {
					if changed || tx.Statement.Table != "runs" || tx.Error != nil {
						return
					}
					changed = true
					var err error
					if tc.editIssue != nil {
						expected, err = store.PatchIssue(original.ID, func(issue *domain.Issue) error {
							issue.Title = "Edited by the current owner"
							tc.editIssue(issue)
							return nil
						})
					} else if tc.editTask != nil {
						tc.editTask(&task)
						err = store.PutTask(task)
					} else if tc.replaceRun {
						err = store.DB.Model(&runRow{}).Where("id = ?", run.ID).
							Update("execution_generation", run.Generation+1).Error
					}
					if err != nil {
						tx.AddError(err)
					}
				}); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.DB.Callback().Query().Remove(hook) })
				recover := store.ReconcileCompletedDeliveries
				if linkOnly {
					recover = store.ReconcileUnlinkedDeliveryMRs
				}
				if err := recover(); err != nil {
					t.Fatal(err)
				}
				got, found := store.Issue(original.ID)
				_, mrExists := store.mrDeliveryState("org/recovery", 24)
				if !changed || !found || mrExists || got.ProjectID != expected.ProjectID || got.LatestTaskID != expected.LatestTaskID ||
					got.Title != expected.Title || got.DeliveryState != expected.DeliveryState || len(got.DeliveryMRList()) != 0 {
					t.Fatalf("stale recovery changed the current delivery: changed=%t mr=%t scope=%s task=%s status=%s title=%q",
						changed, mrExists, got.ProjectID, got.LatestTaskID, got.DeliveryState, got.Title)
				}
			})
		}
	}
}

func TestDeliveryRecoveryRollsBackMRRegistration(t *testing.T) {
	for _, mode := range []string{"completed", "links"} {
		t.Run(mode, func(t *testing.T) {
			linkOnly := mode == "links"
			store, original, _, _ := newDeliveryRecoveryFixture(t, linkOnly)
			forced := errors.New("fixture rejected final issue write")
			const hook = "test:reject_recovered_delivery_issue"
			callback := store.DB.Callback().Update()
			if err := callback.Before("gorm:update").Register(hook, func(tx *gorm.DB) {
				if tx.Statement.Table == "issues" {
					tx.AddError(forced)
				}
			}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = callback.Remove(hook) })
			recover := store.ReconcileCompletedDeliveries
			if linkOnly {
				recover = store.ReconcileUnlinkedDeliveryMRs
			}
			err := recover()
			got, exists := store.Issue(original.ID)
			_, mrExists := store.mrDeliveryState("org/recovery", 24)
			if !errors.Is(err, forced) || !exists || mrExists || got.DeliveryState != original.DeliveryState || len(got.DeliveryMRList()) != 0 {
				t.Fatalf("failed recovery left a partial delivery: error=%v mr=%t state=%s mrs=%v",
					err, mrExists, got.DeliveryState, got.DeliveryMRList())
			}
			if err := callback.Remove(hook); err != nil {
				t.Fatal(err)
			}
			if err := recover(); err != nil {
				t.Fatal(err)
			}
			got, exists = store.Issue(original.ID)
			mr, mrExists := store.mrDeliveryState("org/recovery", 24)
			if !exists || !mrExists || mr.IssueID != original.ID || !got.DeliveryLocked() ||
				got.DeliveryMRURL != recoveredMR || len(got.DeliveryMRList()) != 1 {
				t.Fatalf("retry did not commit one original delivery: issue=%+v mr=%+v", got, mr)
			}
		})
	}
}
