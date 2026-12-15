// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoBusinessRunEvidenceEmptyScope(t *testing.T) {
	var repo *RunsRepo
	for _, ids := range [][]string{nil, {}} {
		runs, events, err := repo.BusinessRunEvidence(t.Context(), ids)
		if err != nil || runs == nil || events == nil || len(runs)+len(events) != 0 {
			t.Fatalf("empty scope: %v %v %v", runs, events, err)
		}
	}
	if _, _, err := repo.BusinessRunEvidence(t.Context(), []string{""}); err == nil {
		t.Fatal("accepted empty project ID")
	}
}

func TestMongoBusinessRunEvidenceReplicaSet(t *testing.T) {
	var monitor atomic.Bool
	var headers, invalid atomic.Int32
	ctx, repo := testRepo(t, &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		if !monitor.Load() || e.CommandName != "find" {
			return
		}
		cmd := e.Command
		projection, ok := cmd.Lookup("projection").DocumentOK()
		hint, _ := cmd.Lookup("hint").StringValueOK()
		if !ok || cmd.Lookup("txnNumber").Type == 0 || cmd.Lookup("autocommit").Type == 0 {
			invalid.Add(1)
			return
		}
		switch cmd.Lookup("find").StringValue() {
		case runSnapshots:
			headers.Add(1)
			if hint != businessRunHistoryIndex || cmd.Lookup("filter", "project_id").Type == 0 {
				invalid.Add(1)
			}
		case issueEntries:
			if hint != "execution_issue_project_number" || projection.Lookup("payload").Type != 0 {
				invalid.Add(1)
			}
		case runEntries:
			if field := projection.Lookup("payload"); field.Type != 0 && field.String() != `"$stream_node"` {
				invalid.Add(1)
			}
		default:
			invalid.Add(1)
		}
	}})
	issues := &IssuesRepo{db: repo.db}
	if err := issues.PutIssue(domain.Issue{ID: "issue", ProjectID: "selected"}); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Add(-48 * time.Hour)
	for i, id := range []string{"early", "latest", "outside"} {
		project := "selected"
		if id == "outside" {
			project = "other"
		}
		run := fixtureRun(project, id)
		run.ExecutionContext.IssueID = "issue"
		run.CreatedAt = at.Add(time.Duration(i) * 24 * time.Hour)
		run.UpdatedAt, run.Status = run.CreatedAt.Add(3*time.Second), "succeeded"
		run.Nodes["build"].Output = "private output"
		run.WorkflowSnapshot.Nodes = []domain.WorkflowNode{{ID: "build"}}
		run.Usage.TotalTokens = int64(101 + i)
		run.Events = nil
		for j, kind := range []string{"node.started", "node.succeeded", "run.succeeded"} {
			run.Events = append(run.Events, domain.RunEvent{ID: id + kind, RunID: id, NodeID: "build", Type: kind, Timestamp: run.CreatedAt.Add(time.Duration(j+1) * time.Second)})
		}
		if err := repo.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
	}
	seedAccessRun(t, ctx, repo, "legacy", "", "issue")
	seedAccessRun(t, ctx, repo, "personal", domain.RunKindWorkspace, "issue")
	entries := repo.db.Collection(runEntries)
	// Malformed evidence outside the frozen project and unneeded full entry
	// payloads must not break the selected compact projection.
	if _, err := entries.UpdateMany(ctx, bson.D{}, setFields(bson.D{{Key: "payload", Value: []byte("invalid")}})); err != nil {
		t.Fatal(err)
	}
	damage := func(id string) {
		t.Helper()
		if _, err := entries.UpdateMany(ctx, runKindFilter(id, eventEntry), setFields(bson.D{{Key: "timeline.event_ns", Value: "bad"}})); err != nil {
			t.Fatal(err)
		}
	}
	damage("outside")
	monitor.Store(true)
	runs, events, err := repo.BusinessRunEvidence(ctx, []string{"selected", "selected"})
	monitor.Store(false)
	if err != nil || len(runs) != 3 || len(events) != 2 || headers.Load() != 2 || invalid.Load() != 0 {
		t.Fatalf("runs=%d events=%d headers=%d invalid=%d error=%v", len(runs), len(events), headers.Load(), invalid.Load(), err)
	}
	if runs[0].ID != "legacy" || runs[1].ID != "latest" || runs[2].ID != "early" {
		t.Fatal("expected only the selected project's current and historical attempts")
	}
	for _, run := range runs[1:] {
		if len(events[run.ID]) != 3 || run.Timing == nil || run.Timing.ExecutionMs != 1000 || run.Input != "" ||
			run.Nodes["build"].Output != "" || run.Events != nil || run.Artifacts != nil || run.WorkflowSnapshot.Nodes != nil {
			t.Fatalf("invalid compact timing projection for %q", run.ID)
		}
	}
	if runs[1].Usage.TotalTokens+runs[2].Usage.TotalTokens != 203 {
		t.Fatal("missing historical attempt usage")
	}
	assertFailure := func() {
		t.Helper()
		if runs, events, err := repo.BusinessRunEvidence(ctx, []string{"selected"}); err == nil || runs != nil || events != nil {
			t.Fatalf("expected no partial evidence: runs=%d events=%d err=%v", len(runs), len(events), err)
		}
	}
	damage("early")
	assertFailure()
	if _, err := entries.UpdateMany(ctx, runKindFilter("early", eventEntry), setFields(bson.D{{Key: "timeline.event_ns", Value: at.UnixNano()}})); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.db.Collection(runSnapshots).UpdateOne(ctx, idFilter("legacy"), bson.M{"$unset": bson.M{"project_id": ""}}); err != nil {
		t.Fatal(err)
	}
	assertFailure()
}

func TestMongoBusinessRunEvidenceV22Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = mysqlMongoIssueDispatchCatalogVersion
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	_, audit, err := OpenExecutionStores(ctx, db, nil)
	if err == nil || audit.Version != prior || !mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatalf("ordinary startup must require upgrade, guarded v22 remains valid: %+v %v", audit, err)
	}
	if err := db.CreateCollection(ctx, mysqlMongoRuntimeFence); err != nil {
		t.Fatal(err)
	}
	if _, err := inventoryMySQLMongoReverseCollections(ctx, db, prior); err != nil {
		t.Fatal(err)
	}
	if err := db.Collection(mysqlMongoRuntimeFence).Drop(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := ApplyExecutionCatalog(ctx, db, false)
	if err != nil || after.Version != schemaVersion || !slices.Equal(after.History[:prior], audit.History) {
		t.Fatalf("v22 upgrade: %+v %v", after, err)
	}
	index := physicalMongoExecutionIndex(t, ctx, db.Collection(runSnapshots), businessRunHistoryIndex)
	if !matchesIndex(index, plans[prior].Indexes[0]) || mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatal("expected a verified project history index incompatible with the old audit")
	}
}
