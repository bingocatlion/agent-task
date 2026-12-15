// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runstore"
	"agentflow/internal/schedulestore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoProjectScheduleClaimsReplaysAndKeepsScope(t *testing.T) {
	f, issues, api, firstIssue := newMongoIssueDispatchFixture(t)
	seedCalendarIssueFixture(t, f, firstIssue)
	peer := calendarPeer(t, f)
	store, other := &ProjectSchedulesRepo{db: f.runs.db}, &ProjectSchedulesRepo{db: peer.db}
	request := projectScheduleFixture(firstIssue)
	saved, err := store.SaveProjectSchedule(f.ctx, request)
	if err != nil || saved.Version != 1 || !saved.Enabled {
		t.Fatalf("first project schedule save: %+v, %v", saved, err)
	}
	replayed, err := other.SaveProjectSchedule(f.ctx, request)
	if err != nil || replayed.Version != saved.Version || !replayed.NextRunAt.Equal(saved.NextRunAt) {
		t.Fatalf("exact lost-response configuration retry changed the schedule: %+v, %v", replayed, err)
	}
	changed := request
	changed.Name = "different retry"
	if _, err := other.SaveProjectSchedule(f.ctx, changed); !errors.Is(err, schedulestore.ErrJobChanged) {
		t.Fatalf("different definition reused a stale version: %v", err)
	}
	const foreignProject = "some-other-project"
	f.project(t, foreignProject, 71)
	foreign := request
	foreign.ProjectID = foreignProject
	if _, err := other.SaveProjectSchedule(f.ctx, foreign); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("a writer saved a project trigger in an unrelated project: %v", err)
	}
	foreign.ActorID, foreign.Enabled = 71, false
	if _, err := other.SaveProjectSchedule(f.ctx, foreign); err != nil {
		t.Fatalf("project-local IDs collided: %v", err)
	}
	if err := issues.PutIssue(domain.Issue{ID: "foreign-older-issue", ProjectID: foreignProject, Title: "Other project", Status: "todo", AssigneeUserID: 71}); err != nil {
		t.Fatal(err)
	}
	// An already settled native Issue and a pending external Issue must not
	// be considered. The next native pending Issue is selected by sequence.
	if _, err := issues.PatchIssue(firstIssue.IssueID, func(issue *domain.Issue) error {
		issue.Status = "done"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	selected := domain.Issue{ID: "pending-local-candidate", ProjectID: request.ProjectID, Status: "todo", Title: "Eligible project issue",
		WorkflowID: request.WorkflowID, AssigneeUserID: 71}
	if err := issues.PutIssue(selected); err != nil {
		t.Fatal(err)
	}
	if err := issues.PutIssue(domain.Issue{ID: "not-a-native-issue", ProjectID: request.ProjectID, Title: "External candidate", Status: "todo",
		Source: "gongfeng", WorkflowID: request.WorkflowID, AssigneeUserID: 71}); err != nil {
		t.Fatal(err)
	}
	key := schedulestore.ProjectScheduleKey{ProjectID: request.ProjectID, ScheduleID: request.ID}
	due := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Minute)
	forceProjectScheduleDue(t, f, key, due)

	type claimResult struct {
		occurrence schedulestore.ProjectOccurrence
		claimed    bool
		err        error
	}
	start, claims := make(chan struct{}), make(chan claimResult, 2)
	for _, backend := range []*ProjectSchedulesRepo{store, other} {
		go func() {
			<-start
			occurrence, found, err := backend.ClaimProjectScheduleOccurrence(f.ctx)
			claims <- claimResult{occurrence, found, err}
		}()
	}
	close(start)
	var original schedulestore.ProjectOccurrence
	for range 2 {
		got := <-claims
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.claimed {
			if original.Generation != 0 {
				t.Fatal("two workers claimed the same live occurrence")
			}
			original = got.occurrence
		}
	}
	if original.Generation != 1 || !original.ID.DueAt.Equal(due) || original.IssueID != selected.ID || original.ID.Schedule != key {
		t.Fatalf("scope, identity or eligible Issue was lost: %+v", original)
	}
	if got, err := other.ListProjectScheduleOccurrences(f.ctx, schedulestore.ProjectScheduleKey{ProjectID: foreignProject, ScheduleID: request.ID}); err != nil || len(got) != 0 {
		t.Fatalf("the same schedule ID returned another project's history: %+v, %v", got, err)
	}
	if _, err := f.runs.db.Collection(projectSchedules).UpdateOne(f.ctx, idFilter(key),
		setFields(bson.D{{Key: "lease_until", Value: time.Unix(1, 0)}})); err != nil {
		t.Fatal(err)
	}
	replacement, found, err := other.ClaimProjectScheduleOccurrence(f.ctx)
	if err != nil || !found || replacement.Generation != 2 || replacement.ID != original.ID || replacement.DispatchKey != original.DispatchKey ||
		replacement.Fingerprint != original.Fingerprint || replacement.SourceDigest != original.SourceDigest || replacement.IssueID != original.IssueID {
		t.Fatalf("replacement did not retain the original selection and key: %+v %v", replacement, err)
	}

	command := projectScheduleFixtureCommand(replacement)
	issue, _ := issueDispatchSourceFixture(t, f.ctx, issues, command.DispatchIntent)
	draft := issueDispatchRunFixture(issue, command.DispatchIntent, "project-schedule-original-run")
	draft.WorkflowSnapshot.Version, draft.WorkflowSnapshot.Revision = 1, 1
	expired := original.Lease()
	stale := command
	stale.ProjectSchedule = &expired
	if _, err := api.CreateIssueDispatchedRun(f.ctx, stale, draft); !errors.Is(err, schedulestore.ErrProjectScheduleLeaseLost) {
		t.Fatalf("old worker published the replacement's Run: %v", err)
	}
	// Reject only the final receipt update. The Issue, Task, Run and dispatch
	// projection must remain unmodified when that write aborts.
	changeValidator := func(validator bson.D) {
		t.Helper()
		if err := f.runs.db.RunCommand(f.ctx, bson.D{{Key: "collMod", Value: projectOccurrences},
			{Key: "validator", Value: validator}}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	changeValidator(bson.D{{Key: "status", Value: bson.D{{Key: "$ne", Value: "succeeded"}}}})
	if _, err := peer.CreateIssueDispatchedRun(f.ctx, command, draft); err == nil {
		t.Fatal("dispatch succeeded after MongoDB rejected the terminal occurrence")
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 0)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 0)
	uncommitted, _ := issues.Issue(selected.ID)
	if uncommitted.LatestTaskID != "" || uncommitted.Status != "todo" {
		t.Fatalf("failed receipt left a write on the Issue: %+v", uncommitted)
	}
	changeValidator(bson.D{})
	result, err := peer.CreateIssueDispatchedRun(f.ctx, command, draft)
	if err != nil || !result.Created || result.Task.ScheduleJobID != request.ID || result.Task.TriggerOrigin != "timer" ||
		result.Run.ID != draft.ID || result.Task.RunID != result.Run.ID {
		t.Fatalf("replacement failed to publish one Task and Run: %+v, %v", result, err)
	}
	receipt, err := api.CreateIssueDispatchedRun(f.ctx, command, domain.Run{})
	if err != nil || receipt.Created || receipt.Run.ID != result.Run.ID || receipt.Task.ID != result.Task.ID {
		t.Fatalf("exact replay did not read the original Run and Task: %+v, %v", receipt, err)
	}
	if _, err := api.CreateIssueDispatchedRun(f.ctx, stale, domain.Run{}); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("expired generation replayed the active generation's receipt: %v", err)
	}
	// The next slot records a successful no-op audit result. The only other
	// pending Issue belongs to an external tracker.
	forceProjectScheduleDue(t, f, key, due.Add(time.Minute))
	if skipped, claimed, err := store.ClaimProjectScheduleOccurrence(f.ctx); err != nil || claimed || skipped.Status != "skipped" {
		t.Fatalf("next slot should persist a skipped outcome: %+v %t %v", skipped, claimed, err)
	}
	history, err := other.ListProjectScheduleOccurrences(f.ctx, key)
	if err != nil || len(history) != 2 || history[0].Reason != "no_eligible_issue" || history[0].RunID != "" ||
		history[1].TaskID != result.Task.ID || history[1].RunID != result.Run.ID || history[0].FinishedAt.IsZero() {
		t.Fatalf("scoped history did not retain both outcomes: %+v, %v", history, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 1)
}

func TestMongoProjectScheduleFencesDefinitionWorkflowAndAuthority(t *testing.T) {
	for _, scenario := range []struct {
		name string
		want error
	}{
		{"disable", schedulestore.ErrProjectScheduleLeaseLost},
		{"writer_revocation", runstore.ErrRunDispatchForbidden},
		{"runner_revocation", runstore.ErrRunTargetDenied},
		{"workflow_revision", issuestore.ErrDispatchSourceChanged},
		{"issue_changed", issuestore.ErrDispatchSourceChanged},
		{"repository_changed", issuestore.ErrDispatchSourceChanged},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			f, issues, api, intent := newMongoIssueDispatchFixture(t)
			owner := seedCalendarIssueFixture(t, f, intent)
			store := &ProjectSchedulesRepo{db: f.runs.db}
			request := projectScheduleFixture(intent)
			saved, err := store.SaveProjectSchedule(f.ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			key := schedulestore.ProjectScheduleKey{ProjectID: request.ProjectID, ScheduleID: request.ID}
			forceProjectScheduleDue(t, f, key, time.Now().UTC().Add(-time.Minute).Truncate(time.Minute))
			occurrence, found, err := store.ClaimProjectScheduleOccurrence(f.ctx)
			if err != nil || !found {
				t.Fatalf("fixture claim: %+v, %v", occurrence, err)
			}
			command := projectScheduleFixtureCommand(occurrence)
			issue, _ := issueDispatchSourceFixture(t, f.ctx, issues, command.DispatchIntent)
			draft := issueDispatchRunFixture(issue, command.DispatchIntent, "forbidden-project-trigger-run")
			draft.WorkflowSnapshot.Version, draft.WorkflowSnapshot.Revision = 1, 1
			switch scenario.name {
			case "disable":
				saved.Enabled = false
				if _, err := store.SaveProjectSchedule(f.ctx, saved); err != nil {
					t.Fatal(err)
				}
			case "writer_revocation":
				f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleViewer)
			case "runner_revocation":
				f.share(t, request.RunnerID, owner)
			case "workflow_revision":
				workflow := domain.WorkflowDefinition{ID: request.WorkflowID, ProjectID: intent.ProjectID, Status: "published", Version: 2, Revision: 2}
				raw, err := json.Marshal(workflow)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.runs.db.Collection(workflowEntries).UpdateOne(f.ctx, idFilter(workflowKey{ID: workflow.ID}),
					setFields(bson.D{{Key: "payload", Value: raw}, {Key: "revision", Value: 2}})); err != nil {
					t.Fatal(err)
				}
			case "repository_changed":
				project, found := f.projects.Project(intent.ProjectID)
				if !found {
					t.Fatal("project missing from fixture")
				}
				actor := repositorystore.Actor{UserID: owner}
				repositories := &RepositoriesRepo{db: f.runs.db}
				savedRepo, err := repositories.SaveRepository(f.ctx, domain.Repository{
					ID: "new-repository-selection", ProjectID: project.ID, Name: "New issue repository",
					CloneURL: "https://git.example.invalid/issue.git", DefaultBranch: "main",
				}, domain.Repository{}, actor)
				if err != nil {
					t.Fatal(err)
				}
				project.DefaultRepositoryID = savedRepo.ID
				if err := f.projects.PutProjectForRepositoryActor(project, actor); err != nil {
					t.Fatal(err)
				}
			case "issue_changed":
				if _, err := issues.PatchIssue(intent.IssueID, func(issue *domain.Issue) error {
					issue.Title = "Changed after the claim"
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := api.CreateIssueDispatchedRun(f.ctx, command, draft); !errors.Is(err, scenario.want) {
				t.Fatalf("unverified project trigger publication: got %v, want %v", err, scenario.want)
			}
			requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 0)
			requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 0)
		})
	}
}

func TestMongoProjectScheduleRequiresV21OfflineUpgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 20
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("invalid prior MongoDB schedule catalog: %+v %v", before, err)
	}
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior || len(audit.Pending) != schemaVersion-prior {
		t.Fatalf("runtime accepted pre-project-schedule storage: %+v %v", audit, err)
	}
	instances := EngineInstancesRepo{db: db}
	if err := instances.HeartbeatEngineInstance(runstore.Instance{InstanceID: "v20-worker", Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if audit, err := ApplyExecutionCatalog(ctx, db, false); err == nil || !strings.Contains(err.Error(), "Project schedule catalog") || audit.Version != prior {
		t.Fatalf("live Worker upgrade was accepted: %+v %v", audit, err)
	}
	if err := instances.DeleteEngineInstance("v20-worker"); err != nil {
		t.Fatal(err)
	}
	if audit, err := ApplyExecutionCatalog(ctx, db, false); err != nil || audit.Version != schemaVersion || len(audit.Pending) != 0 {
		t.Fatalf("offline project schedule release did not install: %+v %v", audit, err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != schemaVersion || !slices.Equal(before, after[:prior]) {
		t.Fatalf("project schedule migration rewrote v20 history: %+v %v", after, err)
	}
}

func projectScheduleFixture(intent IssueDispatchIntent) schedulestore.ProjectSchedule {
	return schedulestore.ProjectSchedule{ID: "native-project-trigger", ProjectID: intent.ProjectID, ActorID: intent.ActorID,
		Name: "Launch pending requirement", Cron: "* * * * *", Enabled: true, WorkflowID: "issue-workflow", RunnerID: "issue-runner"}
}

func forceProjectScheduleDue(t *testing.T, f mongoFixedTargetFixture, key schedulestore.ProjectScheduleKey, due time.Time) {
	t.Helper()
	if _, err := f.runs.db.Collection(projectSchedules).UpdateOne(f.ctx, idFilter(key),
		setFields(bson.D{{Key: "next_run_at", Value: due}})); err != nil {
		t.Fatal(err)
	}
}

func projectScheduleFixtureCommand(occurrence schedulestore.ProjectOccurrence) IssueDispatchCommand {
	lease := occurrence.Lease()
	return IssueDispatchCommand{DispatchIntent: IssueDispatchIntent{
		IssueID: occurrence.IssueID, ProjectID: occurrence.ID.Schedule.ProjectID, Key: occurrence.DispatchKey, Mode: "scheduled",
		Fingerprint: occurrence.Fingerprint, ActorID: occurrence.ActorID,
	}, SourceDigest: occurrence.SourceDigest, ScheduleJobID: occurrence.ID.Schedule.ScheduleID, TriggerOrigin: "timer", ProjectSchedule: &lease}
}
