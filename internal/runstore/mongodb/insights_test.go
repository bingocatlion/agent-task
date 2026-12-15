// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoInsightExecutionScopeAndReplay(t *testing.T) {
	ctx, runs := testRepo(t, nil)
	s, _, err := OpenExecutionStores(ctx, runs.db, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Projects.PutProject(domain.Project{ID: "p", OwnerID: 7}); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Add(-time.Hour)
	source := domain.InsightSource{ID: "s", ProjectID: "p", ExpiresAt: at.Add(2 * time.Hour), UserMappings: map[string]int64{"alice": 7}}
	hash := digestBytes([]byte("fixture"))
	if err := s.Insights.CreateInsightSource(source, hash); err != nil {
		t.Fatal(err)
	}
	v := domain.InsightExecution{ID: "id", ExternalExecutionID: "eid", ExternalUserID: "alice", FinishedAt: at, Status: "succeeded"}
	if _, err := s.Insights.CommitInsightExecution(ctx, source.ID, "wrong", v); !errors.Is(err, insightstore.ErrNotFound) {
		t.Fatalf("credential mismatch: %v", err)
	}
	type result struct {
		duplicate bool
		err       error
	}
	results := make(chan result, 8)
	for range 8 {
		go func() {
			repo := &InsightsRepo{db: runs.db}
			dup, err := repo.CommitInsightExecution(ctx, source.ID, hash, v)
			results <- result{dup, err}
		}()
	}
	fresh := 0
	for range 8 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if !got.duplicate {
			fresh++
		}
	}
	if fresh != 1 {
		t.Fatalf("fresh inserts %d", fresh)
	}
	changed := v
	changed.Status = "failed"
	if _, err := s.Insights.CommitInsightExecution(ctx, source.ID, hash, changed); !errors.Is(err, insightstore.ErrConflict) {
		t.Fatalf("changed payload: %v", err)
	}
	for _, tc := range []struct {
		ids           []string
		project, user string
		from, to      time.Time
		want          int
	}{
		{nil, "", "", at, at, 0}, {[]string{}, "", "", at, at, 0}, {[]string{"p"}, "p", "7", at, at, 1}, {[]string{"p"}, "", "8", at, at, 0},
		{[]string{"p"}, "outside", "", at, at, 0}, {[]string{"outside"}, "", "", at, at, 0}, {[]string{"p"}, "", "", at.Add(1), time.Time{}, 0}, {[]string{"p"}, "", "", time.Time{}, at.Add(-1), 0},
	} {
		rows, err := s.Insights.InsightExecutions(ctx, domain.AnalyticsFilter{ProjectIDs: tc.ids, ProjectID: tc.project, UserID: tc.user, From: tc.from, To: tc.to})
		if err != nil || len(rows) != tc.want {
			t.Fatalf("filter %+v: %v %v", tc, rows, err)
		}
	}
	if _, err := runs.db.Collection(insightExecutions).UpdateOne(ctx, idFilter(insightKey("s", "id")), bson.M{"$set": bson.M{"user_id": 8}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Insights.CommitInsightExecution(ctx, source.ID, hash, v); !errors.Is(err, insightstore.ErrConflict) {
		t.Fatalf("corrupted attribution replay %v", err)
	}
	if rows, err := s.Insights.InsightExecutions(ctx, domain.AnalyticsFilter{ProjectIDs: []string{"p"}, UserID: "8"}); err == nil || len(rows) > 0 {
		t.Fatal("read corrupted user attribution")
	}
}

func TestMongoInsightIngestFence(t *testing.T) {
	for _, mode := range []string{"revoke", "expire"} {
		t.Run(mode, func(t *testing.T) {
			var armed atomic.Bool
			entered, resume := make(chan struct{}), make(chan struct{})
			ctx, runs := testRepo(t, &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				name, _ := e.Command.Lookup(e.CommandName).StringValueOK()
				hit := mode == "revoke" && e.CommandName == "findAndModify" && name == insightSources || mode == "expire" && e.CommandName == "insert" && name == insightExecutions
				if hit && armed.Swap(false) {
					close(entered)
					select {
					case <-resume:
					case <-ctx.Done():
					}
				}
			}})
			defer func() {
				select {
				case <-resume:
				default:
					close(resume)
				}
			}()
			projects := ProjectsRepo{db: runs.db}
			if err := projects.PutProject(domain.Project{ID: "p", OwnerID: 7}); err != nil {
				t.Fatal(err)
			}
			repo := InsightsRepo{db: runs.db}
			expires := time.Now().Add(time.Hour)
			if mode == "expire" {
				expires = time.Now().Add(2 * time.Second)
			}
			hash := digestBytes([]byte("fixture"))
			if err := repo.CreateInsightSource(domain.InsightSource{ID: "s", ProjectID: "p", ExpiresAt: expires}, hash); err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			result := make(chan error, 1)
			go func() {
				_, err := repo.CommitInsightExecution(ctx, "s", hash, domain.InsightExecution{ID: "record", ExternalExecutionID: "execution", FinishedAt: time.Now()})
				result <- err
			}()
			select {
			case <-entered:
			case err := <-result:
				t.Fatalf("missed transaction barrier: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if mode == "revoke" {
				if err := repo.RevokeInsightSource("s", time.Now()); err != nil {
					t.Fatal(err)
				}
			} else {
				time.Sleep(time.Until(expires))
			}
			close(resume)
			if err := <-result; !errors.Is(err, insightstore.ErrNotFound) {
				t.Fatalf("inactive credential: %v", err)
			}
			if count, err := runs.db.Collection(insightExecutions).CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
				t.Fatalf("partial commit %d %v", count, err)
			}
		})
	}
}

func TestMongoInsightCatalogV24Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 24
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	_, audit, err := OpenExecutionStores(ctx, db, nil)
	if err == nil || audit.Version != prior || !mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatalf("v24 prefix: %+v %v", audit, err)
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
	if err := db.CreateCollection(ctx, insightSources); err != nil {
		t.Fatal(err)
	}
	if mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatal("accepted partial catalog")
	}
	after, err := ApplyExecutionCatalog(ctx, db, false)
	if err != nil || after.Version != schemaVersion || !slices.Equal(after.History[:prior], audit.History) {
		t.Fatalf("upgrade: %+v %v", after, err)
	}
	codec := newMongoReverseCodec(db, executionstorage.MySQLMongoProjectSnapshot{}, 0)
	for _, name := range []string{insightSources, insightExecutions} {
		if _, err := db.Collection(name).InsertOne(ctx, bson.M{"_id": "uncovered"}); err != nil {
			t.Fatal(err)
		}
		if err := codec.checkCoverage(ctx, schemaVersion); err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("unsupported migration content %s %v", name, err)
		}
		if _, err := db.Collection(name).DeleteOne(ctx, idFilter("uncovered")); err != nil {
			t.Fatal(err)
		}
	}
}
