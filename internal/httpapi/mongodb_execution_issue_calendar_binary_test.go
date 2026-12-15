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
	"agentflow/internal/issuestore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionBinaryCalendarWithTwoWorkers(t *testing.T) {
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{
		separateWorker: true, issueDispatch: true, issueCalendar: true,
	})
}

func verifyMongoBinaryIssueCalendar(t *testing.T, ctx context.Context, db *mongo.Database, apiURL, peerURL string,
	issue domain.Issue, runnerID string, writer, viewer *http.Cookie,
) {
	t.Helper()
	const scheduleID = "native-issue-calendar"
	base := "/api/projects/" + issue.ProjectID + "/issue-schedules/" + scheduleID
	call := mongoExecutionHTTPCall(t, ctx)
	// Choose a daily hour far ahead. Only fixture timestamps below make it due.
	hour := (time.Now().In(cronexpr.Location).Hour() + 12) % 24
	body := map[string]any{"issueId": issue.ID, "workflowId": issue.WorkflowID, "runnerId": runnerID,
		"cron": fmt.Sprintf("0 %d * * *", hour), "version": 0, "enabled": true}
	var schedule issuestore.IssueSchedule
	call(apiURL, http.MethodPut, base, body, viewer, http.StatusForbidden, nil)
	call(apiURL, http.MethodPut, base, body, writer, http.StatusOK, &schedule)
	if schedule.Version != 1 || schedule.RunnerID != runnerID || schedule.NextRunAt.IsZero() {
		t.Fatalf("packaged API did not publish the calendar: %+v", schedule)
	}
	makeDue := func(due time.Time) {
		t.Helper()
		result, err := db.Collection("execution_issue_schedules").UpdateOne(ctx, bson.M{"_id": scheduleID},
			bson.M{"$set": bson.M{"next_run_at": due}})
		if err != nil || result.MatchedCount != 1 {
			t.Fatalf("could not make the isolated fixture schedule due: %v", err)
		}
	}
	due := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Minute)
	makeDue(due)
	var items []issuestore.IssueOccurrence
	awaitMongoWorkbench(t, ctx, "packaged calendar Worker publishing the original occurrence", func() bool {
		call(peerURL, http.MethodGet, base+"/occurrences", nil, viewer, http.StatusOK, &items)
		return len(items) == 1 && items[0].Status == "succeeded"
	})
	original := items[0]
	if !original.ID.DueAt.Equal(due) || original.TaskID == "" || original.RunID == "" || original.RunnerID != runnerID {
		t.Fatalf("packaged calendar lost original scope or IDs: %+v", original)
	}
	runPath := "/api/runs/" + original.RunID
	var run domain.Run
	awaitMongoWorkbench(t, ctx, "scheduled Run executing on the registered native Runner", func() bool {
		call(apiURL, http.MethodGet, runPath, nil, viewer, http.StatusOK, &run)
		if run.Status == "failed" {
			t.Fatal("native Runner script failed for the calendar Run")
		}
		return run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
	})
	proof := run.Nodes["proof"]
	if run.ExecutionContext.ScheduleJobID != "" || run.ExecutionContext.IssueID != issue.ID ||
		run.ExecutionContext.TaskID != original.TaskID || run.ExecutionContext.ExecutionRunnerID != runnerID ||
		proof == nil || proof.Attempt != 1 || proof.Status != "succeeded" || !strings.Contains(proof.Output, executionBinaryProof) {
		t.Fatalf("scheduled Run did not retain its ordinary fixed target and one native script attempt: %+v", proof)
	}
	gate := run.Nodes["gate"]
	call(peerURL, http.MethodPost, runPath+"/approve", domain.HumanDecision{NodeID: gate.NodeID, Expected: &domain.NodeDecisionExpectation{
		Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount,
	}}, writer, http.StatusOK, nil)
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, ctx, "calendar Run approval, native cleanup and Runner release", func() bool {
		finished, ok := runs.RunState(original.RunID)
		return ok && finished.Status == "succeeded" && finished.AdmissionState == "released" && !finished.WorkspaceCleanedAt.IsZero()
	})
	makeDue(due.Add(time.Minute))
	awaitMongoWorkbench(t, ctx, "next calendar tick recording the existing Issue execution", func() bool {
		items = nil
		call(peerURL, http.MethodGet, base+"/occurrences", nil, viewer, http.StatusOK, &items)
		return len(items) == 2 && items[0].Status == "skipped"
	})
	if items[0].Reason != "already_started" || items[0].TaskID != "" || items[0].RunID != "" || items[1].RunID != original.RunID ||
		items[1].TaskID != original.TaskID {
		t.Fatalf("second calendar tick changed the original Task/Run: %+v", items)
	}
	count, err := db.Collection("execution_issue_dispatches").CountDocuments(ctx, bson.M{"_id.issue_id": issue.ID})
	if err != nil || count != 1 {
		t.Fatalf("packaged calendar published %d original dispatch receipts: %v", count, err)
	}
	body["version"], body["enabled"] = schedule.Version, false
	var disabled issuestore.IssueSchedule
	call(peerURL, http.MethodPut, base, body, writer, http.StatusOK, &disabled)
	if disabled.Enabled || !disabled.NextRunAt.IsZero() || disabled.Version != 2 {
		t.Fatal("packaged API did not disable subsequent calendar ticks")
	}
	t.Logf("calendar Issue=%s Task=%s Run=%s Runner=%s repeat=%s", issue.ID, original.TaskID, original.RunID, runnerID, items[0].Status)
}
