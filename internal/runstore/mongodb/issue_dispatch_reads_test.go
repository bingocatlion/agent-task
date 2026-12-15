// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoIssueDispatchRunsTiming(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	issue, _ := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	at := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	newRun := func(id string) domain.Run {
		run := issueDispatchRunFixture(issue, intent, id)
		run.CreatedAt = at
		run.Events = nil
		return run
	}
	retry := newRun("retry")
	for i, typ := range []string{"node.started", "node.failed", "node.started", "node.succeeded"} {
		retry.Events = append(retry.Events, domain.RunEvent{
			RunID: retry.ID, NodeID: "build", Type: typ,
			Timestamp: at.Add([]time.Duration{1, time.Second, time.Second, 3 * time.Second}[i]),
		})
	}
	// Stale latest-attempt rows must not override the event history.
	retry.Nodes["build"].StartedAt = at
	retry.Nodes["build"].FinishedAt = at.Add(20 * time.Second)
	legacy := newRun("legacy")
	legacy.Nodes["build"].StartedAt = at.Add(1)
	legacy.Nodes["build"].FinishedAt = at.Add(2 * time.Second)
	legacy.Events = []domain.RunEvent{{RunID: legacy.ID, Type: "node.started", Timestamp: at}}
	child := newRun("child")
	child.ExecutionContext.ParentRunID = retry.ID
	foreign := newRun("foreign")
	foreign.ExecutionContext.ProjectID = "different-project"
	older := newRun("z-older")
	older.CreatedAt = at.Add(-1)
	older.Nodes = nil
	for _, run := range []domain.Run{legacy, older, retry, child, foreign} {
		storeLegacyClosureRun(t, f.ctx, f.runs, run)
	}
	entries := f.runs.db.Collection(runEntries)
	for _, id := range []string{child.ID, foreign.ID} {
		if _, err := entries.InsertOne(f.ctx, bson.M{
			"run_id": id, "kind": eventEntry, "position": 0,
			"timeline": bson.M{"event_type": "node.started", "event_ns": "bad"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Neither path requires full node payloads. Retry needs no node lookup.
	if _, err := entries.UpdateMany(f.ctx, bson.M{"kind": nodeEntry}, bson.M{"$set": bson.M{"payload": []byte("invalid")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := entries.UpdateMany(f.ctx, runKindFilter(retry.ID, nodeEntry), bson.M{"$unset": bson.M{"stream_node": 1}}); err != nil {
		t.Fatal(err)
	}
	got, err := api.IssueDispatchRuns(f.ctx, issue.ID, issue.ProjectID)
	if err != nil || len(got) != 3 {
		t.Fatalf("issue history: runs=%d err=%v", len(got), err)
	}
	for i, want := range []struct {
		id string
		ms int64
	}{{retry.ID, 2999}, {legacy.ID, 1999}, {older.ID, 0}} {
		run := got[i]
		if run.ID != want.id || run.Timing == nil || run.Timing.ExecutionMs != want.ms || !run.Timing.AsOf.Equal(got[0].Timing.AsOf) {
			t.Fatalf("history[%d] = %q timing=%+v, want %+v", i, run.ID, run.Timing, want)
		}
		if run.Nodes != nil || run.Events != nil || run.Logs != nil || run.Telemetry != nil || run.Artifacts != nil {
			t.Fatalf("history exposed timing evidence or bodies for %q", run.ID)
		}
	}
	if _, err := api.IssueDispatchRuns(f.ctx, issue.ID, "different-project"); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("changed issue scope: %v", err)
	}
	if _, err := entries.DeleteOne(f.ctx, runKindFilter(legacy.ID, nodeEntry)); err != nil {
		t.Fatal(err)
	}
	if got, err := api.IssueDispatchRuns(f.ctx, issue.ID, issue.ProjectID); err == nil || got != nil {
		t.Fatalf("incomplete legacy evidence returned %d runs, err=%v", len(got), err)
	}
}
