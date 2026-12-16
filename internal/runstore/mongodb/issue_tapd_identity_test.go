// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/tracker"

	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoTAPDIdentityV25Upgrade(t *testing.T) {
	var observe atomic.Bool
	var boundedReads atomic.Int64
	ctx, db := testDatabase(t, &event.CommandMonitor{Started: func(_ context.Context, event *event.CommandStartedEvent) {
		if !observe.Load() || event.CommandName != "find" || event.Command.Lookup("find").StringValue() != issueEntries {
			return
		}
		if hint, ok := event.Command.Lookup("hint").StringValueOK(); ok && hint == tapdIdentityIndex {
			n, _ := event.Command.Lookup("limit").AsInt64OK()
			if n != 2 && n != 1 {
				t.Errorf("unbounded TAPD identity lookup: %s", event.Command)
			}
			boundedReads.Add(1)
		} else if _, err := event.Command.Lookup("filter").Document().LookupErr("_id"); err != nil {
			t.Errorf("unexpected catalog scan during TAPD lookup")
		}
	}})
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 25
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil {
		t.Fatal(err)
	}
	projects := ProjectsRepo{db: db}
	alpha := domain.Project{ID: "alpha", Name: "Alpha", TAPDWorkspaceID: "10000000"}
	beta := domain.Project{ID: "beta", Name: "Beta"}
	for _, p := range []domain.Project{alpha, beta} {
		if err := projects.PutProject(p); err != nil {
			t.Fatal(err)
		}
	}
	collection := db.Collection(issueEntries)
	legacyIssue := func(id, project, extID, kind, url string) []byte {
		t.Helper()
		issue := domain.Issue{ID: id, ProjectID: project, Title: "Historical record", Source: "tapd", Kind: "requirement",
			ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalID: extID, ExternalType: kind, ExternalURL: url}}
		body, err := json.Marshal(issue)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := collection.InsertOne(ctx, issueDoc{ID: id, ProjectID: project, Payload: body}); err != nil {
			t.Fatal(err)
		}
		return body
	}
	opaque := legacyIssue("opaque-original-anchor", alpha.ID, "900", "story", "")
	legacyIssue("duplicate-one", alpha.ID, "901", "story", "")
	legacyIssue("duplicate-two", beta.ID, "901", "story", "https://www.tapd.cn/tapd_fe/10000000/story/detail/901")
	legacyIssue("ambiguous-missing-workspace", beta.ID, "902", "story", "")
	legacyIssue("ambiguous-missing-kind", alpha.ID, "903", "", "")
	legacyIssue("same-number-different-workspace", beta.ID, "901", "story", "https://www.tapd.cn/tapd_fe/20000000/story/detail/901")
	if _, err := collection.InsertOne(ctx, issueDoc{ID: "damaged-unrelated-local", ProjectID: beta.ID, Payload: []byte("unreadable")}); err != nil {
		t.Fatal(err)
	}
	if _, status, err := OpenExecutionStores(ctx, db, nil); err == nil || status.Version != prior {
		t.Fatalf("v25 runtime skipped the migration: %+v %v", status, err)
	}
	worker := EngineInstancesRepo{db: db}
	if err := worker.HeartbeatEngineInstance(runstore.Instance{InstanceID: "v25-worker", Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if status, err := ApplyExecutionCatalog(ctx, db, false); err == nil || status.Version != prior {
		t.Fatalf("v26 backfill ran while a v25 worker was active: %+v %v", status, err)
	}
	if _, err := db.Collection(engineInstances).DeleteOne(ctx, idFilter("v25-worker")); err != nil {
		t.Fatal(err)
	}
	if status, err := ApplyExecutionCatalog(ctx, db, false); err != nil || status.Version != tapdIssueCatalogVersion {
		t.Fatalf("run explicit offline v26 upgrade: %+v %v", status, err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || !slices.Equal(before, after[:prior]) {
		t.Fatalf("prior catalog history changed: %v", err)
	}
	var anchored issueDoc
	if err := collection.FindOne(ctx, idFilter("opaque-original-anchor")).Decode(&anchored); err != nil || !bytes.Equal(opaque, anchored.Payload) || anchored.TAPDClaim != "" {
		t.Fatalf("historical anchor payload changed or was preselected: %+v %v", anchored, err)
	}
	stores, _, err := OpenExecutionStores(ctx, db, nil)
	if err != nil || !stores.Issues.TAPDIssueSyncAvailable() {
		t.Fatalf("v26 native authority unavailable: %v", err)
	}
	projectID := func(workspace, kind, id string) tracker.TAPDStoryRef {
		return tracker.TAPDStoryRef{WorkspaceID: workspace, Kind: kind, StoryID: id}
	}
	find := func(ref tracker.TAPDStoryRef, project domain.Project, want string, forbidden bool) {
		t.Helper()
		id, _, _, err := stores.Issues.findTAPDImport(ctx, ref, project)
		if forbidden {
			if e, ok := apperr.As(err); !ok || e.Kind != apperr.Conflict || id != "" {
				t.Fatalf("relevant duplicate or ambiguity was selected: %q %v", id, err)
			}
		} else if err != nil || id != want {
			t.Fatalf("identity selection got %q, want %q: %v", id, want, err)
		}
	}
	observe.Store(true)
	find(projectID("10000000", "story", "900"), alpha, "opaque-original-anchor", false)
	find(projectID("10000000", "story", "900"), beta, "", true)
	find(projectID("10000000", "story", "901"), alpha, "", true)
	find(projectID("20000000", "story", "901"), beta, "same-number-different-workspace", false)
	find(projectID("10000000", "story", "902"), alpha, "", true)
	find(projectID("20000000", "story", "902"), beta, "", true)
	find(projectID("10000000", "bug", "903"), alpha, "", true)
	find(projectID("20000000", "bug", "903"), beta, "tapd-903", false)
	find(projectID("10000000", "task", "904"), alpha, "tapd-task-904", false)
	if boundedReads.Load() < 9 {
		t.Fatal("TAPD lookup did not use a bounded index")
	}
	// A trusted native write cannot introduce a second alias under a
	// backfilled identity that has no durable writer claim yet.
	copy, _ := anchored.issue()
	copy.ID = "competing-new-alias"
	if err := stores.Issues.PutIssue(copy); err == nil {
		t.Fatal("new write bypassed an existing opaque alias")
	}
}
