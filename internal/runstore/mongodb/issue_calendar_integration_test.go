// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoIssueCalendarTakeoverKeepsOriginalRunAndTask(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	owner := seedCalendarIssueFixture(t, f, intent)
	peer := calendarPeer(t, f)
	schedule := createCalendarFixture(t, f, intent, "calendar-first")
	due := makeCalendarDue(t, f, schedule.ID)
	type claim struct {
		job   issuestore.IssueOccurrence
		found bool
		err   error
	}
	results := make(chan claim, 2)
	start := make(chan struct{})
	for _, store := range []*FixedTargetLifecycle{api, peer} {
		go func() {
			<-start
			job, found, err := store.ClaimIssueOccurrence(f.ctx)
			results <- claim{job, found, err}
		}()
	}
	close(start)
	var original issuestore.IssueOccurrence
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.found {
			if original.Generation != 0 {
				t.Fatal("two workers claimed one live occurrence")
			}
			original = result.job
		}
	}
	if original.Generation != 1 || !original.ID.DueAt.Equal(due) || original.Intent.Mode != "scheduled" {
		t.Fatalf("wrong original occurrence: %+v", original)
	}
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, original.Intent)
	oldLease := issuestore.CalendarLease{ID: original.ID, Generation: original.Generation}
	if _, err := api.PrepareIssueOccurrence(f.ctx, oldLease, digest, owner, 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := f.runs.db.Collection(issueSchedules).UpdateOne(f.ctx, idFilter(schedule.ID),
		setFields(bson.D{{Key: "lease_until", Value: time.Unix(1, 0)}})); err != nil {
		t.Fatal(err)
	}
	next, found, err := peer.ClaimIssueOccurrence(f.ctx)
	if err != nil || !found || next.ID != original.ID || next.Intent != original.Intent || next.Generation != 2 ||
		next.SourceDigest != digest || next.Principal != owner || next.WorkflowID != original.WorkflowID || next.RunnerID != original.RunnerID {
		t.Fatalf("takeover changed persisted intent, target or generation: %+v %v", next, err)
	}
	draft := issueDispatchRunFixture(issue, next.Intent, "original-calendar-run")
	draft.WorkflowSnapshot.Version, draft.WorkflowSnapshot.Revision = 1, 1
	command := IssueDispatchCommand{DispatchIntent: next.Intent, SourceDigest: digest, ScheduleJobID: schedule.ID, Calendar: &oldLease}
	if _, err := api.CreateIssueDispatchedRun(f.ctx, command, draft); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("expired owner published the original occurrence: %v", err)
	}
	lease := issuestore.CalendarLease{ID: next.ID, Generation: next.Generation}
	command.Calendar = &lease
	if _, err := peer.PrepareIssueOccurrence(f.ctx, lease, digest, owner, 1, 2); !errors.Is(err, issuestore.ErrDispatchSourceChanged) {
		t.Fatalf("takeover replaced a pinned workflow revision: %v", err)
	}
	wrongScope := draft
	wrongScope.WorkflowSnapshot.ProjectID = "another-calendar-project"
	if _, err := peer.CreateIssueDispatchedRun(f.ctx, command, wrongScope); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("calendar accepted a workflow snapshot from another project: %v", err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 0)
	receipt, err := peer.CreateIssueDispatchedRun(f.ctx, command, draft)
	if err != nil || !receipt.Created || receipt.Task.ScheduleJobID != schedule.ID || receipt.Task.TriggerOrigin != "timer" ||
		receipt.Run.ExecutionContext.ScheduleJobID != "" || receipt.Task.RunID != receipt.Run.ID {
		t.Fatalf("calendar did not atomically enqueue the ordinary fixed Run: %+v %v", receipt, err)
	}
	replay, err := api.CreateIssueDispatchedRun(f.ctx, command, domain.Run{})
	if err != nil || replay.Created || replay.Run.ID != receipt.Run.ID || replay.Task.ID != receipt.Task.ID {
		t.Fatalf("lost-response replay did not return original Task and Run: %+v %v", replay, err)
	}
	items, err := peer.ListIssueOccurrences(f.ctx, intent.ProjectID, schedule.ID)
	if err != nil || len(items) != 1 || items[0].ID != original.ID || items[0].Status != "succeeded" ||
		items[0].TaskID != receipt.Task.ID || items[0].RunID != receipt.Run.ID || items[0].FinishedAt.IsZero() {
		t.Fatalf("calendar outcome does not match the original commit: %+v %v", items, err)
	}
	schedules, err := f.runs.ListIssueSchedules(f.ctx, intent.ProjectID)
	if err != nil || len(schedules) != 1 || !schedules[0].NextRunAt.After(due) {
		t.Fatalf("successful occurrence did not advance the calendar: %+v %v", schedules, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 1)
}

func TestMongoIssueCalendarFencesConfigurationAndLiveAuthority(t *testing.T) {
	for _, scenario := range []struct {
		name string
		want error
	}{
		{"disable", issuestore.ErrCalendarLost}, {"configuration_edit", issuestore.ErrCalendarLost},
		{"actor_revoked", runstore.ErrRunDispatchForbidden}, {"runner_revoked", runstore.ErrRunTargetDenied},
		{"project_archived", runstore.ErrRunDispatchForbidden}, {"issue_deleting", issuestore.ErrIssueDeleting},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			f, issues, api, intent := newMongoIssueDispatchFixture(t)
			owner := seedCalendarIssueFixture(t, f, intent)
			peer := calendarPeer(t, f)
			schedule := createCalendarFixture(t, f, intent, "calendar-fenced")
			due := makeCalendarDue(t, f, schedule.ID)
			item, ok, err := api.ClaimIssueOccurrence(f.ctx)
			if err != nil || !ok {
				t.Fatalf("fixture failed to claim due work: %v", err)
			}
			issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, item.Intent)
			lease := issuestore.CalendarLease{ID: item.ID, Generation: item.Generation}
			if _, err := api.PrepareIssueOccurrence(f.ctx, lease, digest, owner, 1, 1); err != nil {
				t.Fatal(err)
			}
			switch scenario.name {
			case "disable", "configuration_edit":
				schedule.Enabled = scenario.name == "configuration_edit"
				schedule.Cron = "*/2 * * * *"
				saved, err := peer.SaveIssueSchedule(f.ctx, schedule)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := api.SaveIssueSchedule(f.ctx, schedule); !errors.Is(err, issuestore.ErrCalendarChanged) {
					t.Fatalf("stale schedule edit succeeded: %v", err)
				}
				if !saved.Enabled {
					// Model a database clock moving backwards after a later tick
					// was durably observed. Re-enable must keep that lower bound.
					observed := time.Now().Add(2 * time.Hour).UTC().Truncate(time.Minute)
					if _, err := f.runs.db.Collection(issueSchedules).UpdateOne(f.ctx, idFilter(saved.ID),
						setFields(bson.D{{Key: "last_due_at", Value: observed}})); err != nil {
						t.Fatal(err)
					}
					saved.Enabled = true
					saved, err = peer.SaveIssueSchedule(f.ctx, saved)
					if err != nil {
						t.Fatal(err)
					}
					if !saved.NextRunAt.After(observed) {
						t.Fatal("re-enable moved behind an already observed calendar instant")
					}
				}
				items, err := api.ListIssueOccurrences(f.ctx, intent.ProjectID, schedule.ID)
				if err != nil || len(items) != 1 || items[0].Status != "canceled" || !saved.NextRunAt.After(due) {
					t.Fatalf("schedule edit reused the canceled timestamp: %+v %+v %v", items, saved, err)
				}
			case "actor_revoked":
				f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleViewer)
			case "runner_revoked":
				if err := f.runners.SetRunnerSharedProjects(schedule.RunnerID, owner, nil); err != nil {
					t.Fatal(err)
				}
			case "project_archived":
				now := time.Now().UTC()
				if err := f.projects.SetProjectArchived(schedule.ProjectID, &now, owner); err != nil {
					t.Fatal(err)
				}
			case "issue_deleting":
				if _, err := f.runs.db.Collection(issueEntries).UpdateOne(f.ctx, idFilter(issue.ID),
					setFields(bson.D{{Key: "deleting", Value: true}})); err != nil {
					t.Fatal(err)
				}
			}
			draft := issueDispatchRunFixture(issue, item.Intent, "must-not-create-calendar-run")
			draft.WorkflowSnapshot.Version, draft.WorkflowSnapshot.Revision = 1, 1
			command := IssueDispatchCommand{DispatchIntent: item.Intent, SourceDigest: digest, ScheduleJobID: schedule.ID, Calendar: &lease}
			if _, err := api.CreateIssueDispatchedRun(f.ctx, command, draft); !errors.Is(err, scenario.want) {
				t.Fatalf("stale schedule authority accepted or reported wrong boundary: %v", err)
			}
			requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 0)
			requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, 0)
			requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 0)
		})
	}
}

func TestMongoIssueCalendarRequiresV20OfflineUpgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 19
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("invalid prior catalog: %v", err)
	}
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior || len(audit.Pending) != schemaVersion-prior || audit.Pending[0].Version != 20 {
		t.Fatalf("runtime accepted the catalog before the v20 migration: %+v %v", audit, err)
	}
	instances := &EngineInstancesRepo{db: db}
	if err := instances.HeartbeatEngineInstance(runstore.Instance{InstanceID: "old-calendar-worker", Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if audit, err := ApplyExecutionCatalog(ctx, db, false); err == nil || !strings.Contains(err.Error(), "Issue calendar catalog") || audit.Version != prior {
		t.Fatalf("calendar upgrade accepted an active old Worker: %+v %v", audit, err)
	}
	collections, err := db.ListCollectionNames(ctx, bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: bson.A{issueSchedules, issueOccurrences}}}}})
	if err != nil || len(collections) != 0 {
		t.Fatalf("rejected upgrade wrote calendar collections: %v %v", collections, err)
	}
	if err := instances.DeleteEngineInstance("old-calendar-worker"); err != nil {
		t.Fatal(err)
	}
	if audit, err := ApplyExecutionCatalog(ctx, db, false); err != nil || audit.Version != schemaVersion || len(audit.Pending) != 0 {
		t.Fatalf("offline calendar upgrade failed: %+v %v", audit, err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != schemaVersion || after[prior].Version != 20 || !slices.Equal(before, after[:prior]) {
		t.Fatal("v20 did not preserve the prior migration history")
	}
}

func TestMongoIssueCalendarRejectsLiveV17BeforeAnyCatalogWrites(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 17
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	instance := &EngineInstancesRepo{db: db}
	if err := instance.HeartbeatEngineInstance(runstore.Instance{InstanceID: "v17-live-worker", Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("expected a complete v17 history: %v", err)
	}
	beforeCollections, err := db.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	unchangedCatalog := func(audit executionstorage.Audit) bool {
		expected := plans[prior:]
		if audit.Version != prior || audit.TargetVersion != schemaVersion || len(audit.Pending) != len(expected) {
			return false
		}
		for i, plan := range expected {
			pending, existingPlan := audit.Pending[i], plan.record
			if pending.Version != prior+i+1 || pending.Filename != existingPlan.Filename || pending.SHA256 != existingPlan.SHA256 {
				return false
			}
		}
		return true
	}
	if audit, err := AuditExecutionCatalog(ctx, db); err != nil || !unchangedCatalog(audit) {
		t.Fatalf("live v17 should still allow read-only status: %+v %v", audit, err)
	}
	if audit, err := ApplyExecutionCatalog(ctx, db, false); err == nil || !strings.Contains(err.Error(), "stop all MongoDB execution") ||
		!unchangedCatalog(audit) {
		t.Fatalf("upgrade mutated or accepted an active v17 catalog: %+v %v", audit, err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || !slices.Equal(before, after) {
		t.Fatal("refusing the live v17 upgrade changed its ledger")
	}
	afterCollections, err := db.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(beforeCollections)
	slices.Sort(afterCollections)
	if !slices.Equal(beforeCollections, afterCollections) || slices.Contains(afterCollections, issueDispatchReceipts) ||
		slices.Contains(afterCollections, issueSchedules) || slices.Contains(afterCollections, issueOccurrences) ||
		slices.Contains(afterCollections, projectSchedules) || slices.Contains(afterCollections, projectOccurrences) {
		t.Fatalf("refusing the live v17 upgrade changed its collections: %v => %v", beforeCollections, afterCollections)
	}
}

func calendarPeer(t *testing.T, f mongoFixedTargetFixture) *FixedTargetLifecycle {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := client.Disconnect(ctx); err != nil {
			t.Error(err)
		}
	})
	return openFixedAdmissionTestStore(t, executionDatabase(client.Database(f.runs.db.Name())), FixedTargetSettings{})
}

func seedCalendarIssueFixture(t *testing.T, f mongoFixedTargetFixture, intent IssueDispatchIntent) int64 {
	t.Helper()
	const owner = int64(71)
	for _, account := range []accountDoc{{ID: owner, CanonicalLogin: "calendar-owner", LoginName: "calendar-owner"},
		{ID: intent.ActorID, CanonicalLogin: "calendar-actor", LoginName: "calendar-actor"}} {
		if _, err := f.runs.db.Collection(accountEntries).InsertOne(f.ctx, account); err != nil {
			t.Fatal(err)
		}
	}
	wf := domain.WorkflowDefinition{ID: "issue-workflow", ProjectID: intent.ProjectID, Status: "published", Version: 1, Revision: 1}
	payload, err := json.Marshal(wf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.runs.db.Collection(workflowEntries).InsertOne(f.ctx,
		workflowDoc{ID: workflowKey{ID: wf.ID}, Revision: 1, Generation: 1, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	return owner
}

func createCalendarFixture(t *testing.T, f mongoFixedTargetFixture, intent IssueDispatchIntent, id string) issuestore.IssueSchedule {
	t.Helper()
	schedule, err := f.runs.SaveIssueSchedule(f.ctx, issuestore.IssueSchedule{ID: id, ProjectID: intent.ProjectID,
		IssueID: intent.IssueID, WorkflowID: "issue-workflow", RunnerID: "issue-runner", ActorID: intent.ActorID,
		Cron: "* * * * *", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	return schedule
}

func makeCalendarDue(t *testing.T, f mongoFixedTargetFixture, id string) time.Time {
	t.Helper()
	due := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Minute)
	if _, err := f.runs.db.Collection(issueSchedules).UpdateOne(f.ctx, idFilter(id),
		setFields(bson.D{{Key: "next_run_at", Value: due}})); err != nil {
		t.Fatal(err)
	}
	return due
}
