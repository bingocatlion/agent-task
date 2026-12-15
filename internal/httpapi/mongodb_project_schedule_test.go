// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/cronexpr"
	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/schedulestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionBinaryProjectScheduleWithTwoWorkers(t *testing.T) {
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{
		separateWorker: true, issueDispatch: true, projectSchedule: true,
	})
}

func verifyMongoBinaryProjectSchedule(t *testing.T, ctx context.Context, db *mongo.Database, apiURL, peerURL string,
	issue domain.Issue, runnerID string, writer, viewer *http.Cookie,
) schedulestore.ProjectSchedule {
	t.Helper()
	const scheduleID = "project-trigger"
	base := "/api/projects/" + issue.ProjectID
	path := base + "/schedule-jobs/" + scheduleID
	call := mongoExecutionHTTPCall(t, ctx)
	var capabilities struct {
		ProjectSchedulesEnabled bool `json:"projectSchedulesEnabled"`
		IssueCalendarEnabled    bool `json:"issueCalendarEnabled"`
		SchedulerEnabled        bool `json:"schedulerEnabled"`
	}
	call(apiURL, http.MethodGet, "/api/capabilities", nil, viewer, http.StatusOK, &capabilities)
	if !capabilities.ProjectSchedulesEnabled || !capabilities.IssueCalendarEnabled || capabilities.SchedulerEnabled {
		t.Fatalf("the fixed API did not expose separate native capabilities: %+v", capabilities)
	}
	hour := (time.Now().In(cronexpr.Location).Hour() + 12) % 24
	body := map[string]any{"name": "Project trigger", "workflowId": issue.WorkflowID, "runnerId": runnerID,
		"cron": fmt.Sprintf("0 %d * * *", hour), "version": 0, "enabled": true}
	var schedule, replay schedulestore.ProjectSchedule
	call(apiURL, http.MethodPut, path, body, viewer, http.StatusForbidden, nil)
	body["skipDispatch"] = true
	call(apiURL, http.MethodPut, path, body, writer, http.StatusBadRequest, nil)
	delete(body, "skipDispatch")
	call(apiURL, http.MethodPut, path, body, writer, http.StatusOK, &schedule)
	call(peerURL, http.MethodPut, path, body, writer, http.StatusOK, &replay)
	if schedule.Version != 1 || replay.Version != schedule.Version || !replay.NextRunAt.Equal(schedule.NextRunAt) ||
		schedule.NextRunAt.In(cronexpr.Location).Hour() != hour {
		t.Fatalf("project schedule identity or Beijing cron changed on replay: %+v / %+v", schedule, replay)
	}

	makeDue := func(due time.Time) {
		t.Helper()
		key := schedulestore.ProjectScheduleKey{ProjectID: issue.ProjectID, ScheduleID: scheduleID}
		result, err := db.Collection("execution_project_schedules").UpdateOne(ctx, bson.M{"_id": key},
			bson.M{"$set": bson.M{"next_run_at": due}})
		if err != nil || result.MatchedCount != 1 {
			t.Fatalf("could not make the isolated project schedule fixture due: %v", err)
		}
	}
	due := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Minute)
	makeDue(due)
	readOccurrences := func(base string) []schedulestore.ProjectOccurrence {
		t.Helper()
		var occurrences []schedulestore.ProjectOccurrence
		call(base, http.MethodGet, path+"/occurrences", nil, viewer, http.StatusOK, &occurrences)
		return occurrences
	}
	var items []schedulestore.ProjectOccurrence
	awaitMongoWorkbench(t, ctx, "both native Workers competing for the project trigger", func() bool {
		items = readOccurrences(peerURL)
		return len(items) == 1 && items[0].Status == "succeeded"
	})
	original := items[0]
	if !original.ID.DueAt.Equal(due) || original.IssueID != issue.ID || original.TaskID == "" ||
		original.RunID == "" || original.RunnerID != runnerID {
		t.Fatalf("project occurrence lost its selected Issue, target or results: %+v", original)
	}
	runPath := "/api/runs/" + original.RunID
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	observe := func() (primary, peer, stored domain.Run) {
		call(apiURL, http.MethodGet, runPath, nil, viewer, http.StatusOK, &primary)
		call(peerURL, http.MethodGet, runPath, nil, viewer, http.StatusOK, &peer)
		stored, _ = runs.RunState(original.RunID)
		return primary, peer, stored
	}
	var run, peer, stored domain.Run
	lastObservation := ""
	awaitMongoWorkbench(t, ctx, "the project trigger gate durably waiting on both APIs", func() bool {
		run, peer, stored = observe()
		observed := fmt.Sprintf("primary %s / peer %s / MongoDB %s",
			projectScheduleApprovalState(run), projectScheduleApprovalState(peer), projectScheduleApprovalState(stored))
		if observed != lastObservation {
			t.Log(observed)
			lastObservation = observed
		}
		if stored.Status == "failed" {
			t.Fatal("native Runner script failed for the project trigger")
		}
		gate := stored.Nodes["gate"]
		if stored.Status != "waiting" || stored.OwnerInstanceID != "" || !stored.LeaseUntil.IsZero() ||
			gate == nil || gate.Status != "waiting_approval" {
			return false
		}
		// Node waiting_approval is published before the Worker commits the
		// enclosing Run's waiting revision. The latter must be stable before
		// this test verifies the separate approval operation on a peer API.
		for _, visible := range []domain.Run{run, peer} {
			other := visible.Nodes["gate"]
			if visible.Status != stored.Status || visible.Revision != stored.Revision || visible.Generation != stored.Generation ||
				visible.OwnerInstanceID != "" || other == nil || other.Status != gate.Status ||
				other.NodeID != gate.NodeID || other.Attempt != gate.Attempt || other.ReworkCount != gate.ReworkCount {
				return false
			}
		}
		return true
	})
	proof, gate := run.Nodes["proof"], run.Nodes["gate"]
	if run.ExecutionContext.IssueID != issue.ID || run.ExecutionContext.TaskID != original.TaskID ||
		run.ExecutionContext.ExecutionRunnerID != runnerID || proof == nil || proof.Attempt != 1 || proof.Status != "succeeded" ||
		!strings.Contains(proof.Output, executionBinaryProof) {
		t.Fatalf("selected project Issue was not executed once on its original Runner: %+v", proof)
	}
	decision := domain.HumanDecision{NodeID: gate.NodeID, Expected: &domain.NodeDecisionExpectation{
		Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount,
	}}
	stale := *decision.Expected
	stale.Attempt--
	var rejection struct{ Error string }
	call(peerURL, http.MethodPost, runPath+"/approve", domain.HumanDecision{NodeID: gate.NodeID, Expected: &stale},
		writer, http.StatusConflict, &rejection)
	unchanged, found := runs.RunState(original.RunID)
	if rejection.Error != "节点状态已变化，请刷新后重试" || !found ||
		projectScheduleApprovalState(unchanged) != projectScheduleApprovalState(stored) {
		t.Fatalf("stale approval did not preserve the original gate: %q, %s", rejection.Error, projectScheduleApprovalState(unchanged))
	}

	approved := false
	defer func() {
		if approved {
			return
		}
		primary, secondary, persisted := observe()
		t.Logf("after failed fresh approval: primary %s / peer %s / MongoDB %s",
			projectScheduleApprovalState(primary), projectScheduleApprovalState(secondary), projectScheduleApprovalState(persisted))
	}()
	call(peerURL, http.MethodPost, runPath+"/approve", decision, writer, http.StatusOK, nil)
	approved = true
	awaitMongoWorkbench(t, ctx, "approval and cleanup for the original Task", func() bool {
		settled, ok := runs.RunState(original.RunID)
		return ok && settled.Status == "succeeded" && settled.AdmissionState == "released" && !settled.WorkspaceCleanedAt.IsZero()
	})

	makeDue(due.Add(time.Minute))
	awaitMongoWorkbench(t, ctx, "durable skipped project occurrence", func() bool {
		items = readOccurrences(apiURL)
		return len(items) == 2 && items[0].Status == "skipped"
	})
	if skipped := items[0]; skipped.Reason != "no_eligible_issue" || skipped.IssueID != "" || skipped.TaskID != "" || skipped.RunID != "" ||
		items[1].IssueID != original.IssueID || items[1].TaskID != original.TaskID || items[1].RunID != original.RunID {
		t.Fatalf("skipped occurrence changed original history: %+v", items)
	}
	count, err := db.Collection("execution_issue_dispatches").CountDocuments(ctx, bson.M{"_id.issue_id": issue.ID})
	if err != nil || count != 1 {
		t.Fatalf("project schedule published %d dispatch receipts: %v", count, err)
	}
	body["version"], body["enabled"] = schedule.Version, false
	var disabled schedulestore.ProjectSchedule
	call(peerURL, http.MethodPut, path, body, writer, http.StatusOK, &disabled)
	if disabled.Version != 2 || disabled.Enabled || !disabled.NextRunAt.IsZero() {
		t.Fatalf("disable did not remove the project schedule's due slot: %+v", disabled)
	}
	return disabled
}

// Log only graph coordinates and the event tail, never event bodies or credentials.
func projectScheduleApprovalState(run domain.Run) string {
	gate := "-"
	if current := run.Nodes["gate"]; current != nil {
		gate = fmt.Sprintf("%s/%d/%d", current.Status, current.Attempt, current.ReworkCount)
	}
	tail := "-"
	if n := len(run.Events); n > 0 {
		tail = run.Events[n-1].ID + ":" + run.Events[n-1].Type
	}
	return fmt.Sprintf("status=%s revision=%d generation=%d hasOwner=%t gate=%s eventCount=%d tail=%s",
		run.Status, run.Revision, run.Generation, run.OwnerInstanceID != "", gate, len(run.Events), tail)
}
