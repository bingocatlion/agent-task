// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

func testDatabase(t *testing.T, monitor *event.CommandMonitor) (context.Context, *mongo.Database) {
	t.Helper()
	uri := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	if uri == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MONGODB_URI to a local test replica set")
	}
	parsed, err := url.Parse(uri)
	if err != nil || parsed.Scheme != "mongodb" || parsed.User != nil || parsed.Path != "" && parsed.Path != "/" {
		t.Fatal("fixture requires an unauthenticated local MongoDB replica set URI without a database")
	}
	for _, host := range strings.Split(parsed.Host, ",") {
		name, _, err := net.SplitHostPort(host)
		if err != nil || name != "127.0.0.1" {
			t.Fatal("fixture requires an explicit port on IPv4 loopback for every seed")
		}
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetMonitor(monitor).
		SetServerSelectionTimeout(10 * time.Second))
	if err != nil {
		t.Fatal("connect MongoDB execution fixture:", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	db := executionDatabase(client.Database("mantis_execution_fixture_" + bson.NewObjectID().Hex()))
	t.Cleanup(func() {
		defer cancel()
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := db.Drop(cleanup); err != nil {
			t.Error("drop MongoDB execution fixture:", err)
		}
		if err := client.Disconnect(cleanup); err != nil {
			t.Error("disconnect MongoDB execution fixture:", err)
		}
	})
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		t.Fatal("ping MongoDB execution fixture:", err)
	}
	return ctx, db
}

func testRepo(t *testing.T, monitor *event.CommandMonitor) (context.Context, *RunsRepo) {
	t.Helper()
	ctx, db := testDatabase(t, monitor)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	repo, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, repo
}

func TestDispatchCatalogReplicaSet(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	if _, err := OpenRunsRepo(ctx, db); err == nil || !strings.Contains(err.Error(), "pending") {
		t.Fatalf("open empty catalog: %v", err)
	}
	specs, err := db.ListCollectionSpecifications(ctx, bson.D{})
	if err != nil || len(specs) != 0 {
		t.Fatalf("audit mutated empty catalog: %v, %v", specs, err)
	}

	start := make(chan struct{})
	var installs sync.WaitGroup
	for range 3 {
		installs.Go(func() {
			<-start
			if err := InstallDispatchCatalog(ctx, db); err != nil {
				t.Errorf("parallel install: %v", err)
			}
		})
	}
	close(start)
	installs.Wait()
	first, err := auditDispatchSchema(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	replayed, err := auditDispatchSchema(ctx, db)
	if err != nil || first != replayed {
		t.Fatalf("repeated install changed history: %#v %#v %v", first, replayed, err)
	}

	keys := db.Collection(dispatchKeys)
	if err := keys.Indexes().DropOne(ctx, "dispatch_by_run"); err != nil {
		t.Fatal(err)
	}
	_, err = keys.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "run_id", Value: 1}},
		Options: options.Index().SetName("dispatch_by_run").
			SetPartialFilterExpression(bson.D{{Key: "run_id", Value: bson.D{{Key: "$exists", Value: true}}}}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRunsRepo(ctx, db); err == nil || !strings.Contains(err.Error(), "dispatch_by_run") {
		t.Fatalf("audit accepted changed index: %v", err)
	}

	if err := keys.Indexes().DropOne(ctx, "dispatch_by_run"); err != nil {
		t.Fatal(err)
	}
	if _, err := keys.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "run_id", Value: 1}}, Options: options.Index().SetName("dispatch_by_run"),
	}); err != nil {
		t.Fatal(err)
	}

	history := db.Collection(schemaHistory)
	if _, err := history.UpdateOne(ctx, idFilter(schemaVersion), bson.D{{Key: "$set", Value: bson.D{{Key: "sha256", Value: "changed"}}}}); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err == nil || !strings.Contains(err.Error(), "metadata") {
		t.Fatalf("install accepted changed checksum: %v", err)
	}
	if _, err := history.UpdateOne(ctx, idFilter(schemaVersion), setFields(bson.D{{Key: "sha256", Value: first.SHA256}})); err != nil {
		t.Fatal(err)
	}
	if _, err := history.InsertOne(ctx, schemaRecord{Version: schemaVersion + 1, AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRunsRepo(ctx, db); err == nil || !strings.Contains(err.Error(), "unsupported") {
		t.Fatalf("audit accepted unknown schema: %v", err)
	}
}

func TestMongoExecutionCatalogRejectsWeakenedRunIDReservation(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	const indexName = "dispatch_unique_run_id"
	commands := repo.db.Collection(dispatchCommands)
	if err := commands.Indexes().DropOne(ctx, indexName); err != nil {
		t.Fatal(err)
	}
	isolateSuffix := bson.D{{Key: "run_id", Value: bson.D{{Key: "$gt", Value: "z"}}}}
	if _, err := commands.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "run_id", Value: 1}},
		Options: options.Index().SetName(indexName).SetUnique(true).
			SetPartialFilterExpression(isolateSuffix),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRunsRepo(ctx, repo.db); err == nil || !strings.Contains(err.Error(), indexName) {
		t.Fatalf("open accepted a unique index that does not reserve all run IDs: %v", err)
	}
}

func TestDispatchCatalogRefusesUnversionedData(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	if _, err := db.Collection(runSnapshots).InsertOne(ctx, bson.D{{Key: "_id", Value: "old-run"}}); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err == nil || !strings.Contains(err.Error(), "unversioned") {
		t.Fatalf("installer adopted unversioned data: %v", err)
	}
}

func TestMongoExecutionDispatch(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	t.Run("replay-and-rollback", func(t *testing.T) {
		entry := fixtureDispatch("p-one", "replay")
		source := fixtureRun(entry.ProjectID, "run-1")
		top := fixturePolicy(runstore.PlatformAdmissionBucketKey, 0)
		run, created, err := repo.createDispatchedRunWithPolicy(ctx, source, entry, top)
		if err != nil || !created || run.Revision != 1 {
			t.Fatalf("create: %v %v %#v", created, err, run)
		}
		resolved, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "different-run-id"), entry,
			func(context.Context) (dispatchAdmission, error) {
				return dispatchAdmission{}, errors.New("policy is not consulted for replay")
			})
		if err != nil || created || !sameRun(run, resolved) {
			t.Fatalf("replay: %v %v %v", resolved.ID, created, err)
		}
		resolved, err = repo.SealRunDispatch(entry.ProjectID, entry.DispatchKey)
		if err != nil || !sameRun(run, resolved) {
			t.Fatalf("seal committed dispatch: %v %v", resolved.ID, err)
		}
		conflict := entry
		conflict.Fingerprint = "changed"
		if _, _, err := repo.createDispatchedRunWithPolicy(ctx, source, conflict, top); !errors.Is(err, runstore.ErrRunDispatchConflict) {
			t.Fatalf("fingerprint conflict: %v", err)
		}

		sameRunID := fixtureDispatch(entry.ProjectID, "aborted")
		if _, created, err := repo.createDispatchedRunWithPolicy(ctx, source, sameRunID, top); created || !errors.Is(err, runstore.ErrRunIDAlreadyDispatched) {
			t.Fatalf("duplicate run ID: %v %v", created, err)
		}
		key := idFilter(dispatchID{ProjectID: entry.ProjectID, Key: sameRunID.DispatchKey})
		requireCount(t, ctx, repo.db.Collection(dispatchCommands), key, 0)
		requireCount(t, ctx, repo.db.Collection(dispatchKeys), key, 0)
		if _, err := repo.RunForDispatch(entry.ProjectID, sameRunID.DispatchKey, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			t.Fatalf("aborted command is visible: %v", err)
		}
		if _, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "run-after-rollback"), sameRunID, top); !created || err != nil {
			t.Fatalf("reuse rolled back key: %v %v", created, err)
		}
		otherProject := fixtureDispatch("p-two", entry.DispatchKey)
		if _, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(otherProject.ProjectID, "run-other-project"), otherProject, top); !created || err != nil {
			t.Fatalf("project scope: %v %v", created, err)
		}
	})
	t.Run("parallel-create-and-seal", func(t *testing.T) {
		policy := fixturePolicy(runstore.PlatformAdmissionBucketKey, 0)
		entry := fixtureDispatch("p-race", "same-key")
		var createdIDs, replayedIDs sync.Map
		var creations, replays atomic.Int64
		start := make(chan struct{})
		var requests sync.WaitGroup
		for i := range 24 {
			requests.Go(func() {
				<-start
				run, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, fmt.Sprintf("run-same-%d", i)), entry, policy)
				if err != nil {
					t.Error(err)
					return
				}
				if created {
					creations.Add(1)
					createdIDs.Store(run.ID, true)
				} else {
					replays.Add(1)
					replayedIDs.Store(run.ID, true)
				}
			})
		}
		close(start)
		requests.Wait()
		run, err := repo.RunForDispatch(entry.ProjectID, entry.DispatchKey, "")
		if err != nil {
			t.Fatal(err)
		}
		checkOnlyID := func(name string, ids *sync.Map) {
			t.Helper()
			n := 0
			ids.Range(func(key, _ any) bool {
				n++
				if key != run.ID {
					t.Errorf("%s returned a different run ID: %v", name, key)
				}
				return true
			})
			if n != 1 {
				t.Errorf("%s returned %d distinct runs", name, n)
			}
		}
		checkOnlyID("create", &createdIDs)
		checkOnlyID("replay", &replayedIDs)
		if creations.Load() != 1 || replays.Load() != 23 {
			t.Fatalf("parallel results: %d created and %d replayed", creations.Load(), replays.Load())
		}
		requireCount(t, ctx, repo.db.Collection(runSnapshots), bson.D{{Key: "project_id", Value: entry.ProjectID}}, 1)
		for i := range 16 {
			entry := fixtureDispatch("p-seal", fmt.Sprintf("seal-%d", i))
			var createRun, sealRun domain.Run
			var created bool
			var createErr, sealErr error
			start := make(chan struct{})
			var race sync.WaitGroup
			race.Go(func() {
				<-start
				createRun, created, createErr = repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "run-"+entry.DispatchKey), entry, policy)
			})
			race.Go(func() {
				<-start
				sealRun, sealErr = repo.SealRunDispatch(entry.ProjectID, entry.DispatchKey)
			})
			close(start)
			race.Wait()
			if created {
				if createErr != nil || sealErr != nil || !sameRun(createRun, sealRun) {
					t.Fatalf("committed create lost race: %v, %v, %v, %v", createRun.ID, sealRun.ID, createErr, sealErr)
				}
			} else if !errors.Is(createErr, runstore.ErrRunDispatchSealed) || !errors.Is(sealErr, runstore.ErrRunDispatchSealed) {
				t.Fatalf("seal lost race: create %v seal %v", createErr, sealErr)
			}
		}
	})
	t.Run("admission-and-projection", func(t *testing.T) {
		policy := fixturePolicy(runstore.RunnerAdmissionBucketKey("fixed-runner"), 2)
		start := make(chan struct{})
		var requests sync.WaitGroup
		for i := range 12 {
			requests.Go(func() {
				<-start
				id := fmt.Sprintf("quota-%d", i)
				entry := fixtureDispatch("p-quota", id)
				run, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, id), entry, policy)
				if err != nil || !created {
					t.Errorf("admission: %v, %v", created, err)
					return
				}
				if run.Status == "queued" && (run.Events[0].Type != "run.queued" || run.QueueEnteredAt.IsZero() ||
					run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero()) {
					t.Errorf("invalid queue projection for %s", run.ID)
				}
				if !run.ConcurrencyExempt {
					t.Errorf("personal quota missing for %s", run.ID)
				}
				saved, err := repo.RunForDispatch(entry.ProjectID, id, "")
				if err != nil || !sameRun(run, saved) {
					t.Errorf("read back %s: %v", run.ID, err)
				}
			})
		}
		close(start)
		requests.Wait()
		bucket := runstore.RunnerAdmissionBucketKey("fixed-runner")
		requireCount(t, ctx, repo.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 2)
		requireCount(t, ctx, repo.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), 10)
		// A larger quota does not allow a new run to jump an existing queue.
		entry := fixtureDispatch("p-quota", "fifo")
		run, _, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "fifo"), entry, fixturePolicy(bucket, 30))
		if err != nil || run.Status != "queued" {
			t.Fatalf("queue bypass: %s %v", run.Status, err)
		}
	})
	t.Run("rebuild-and-corruption", func(t *testing.T) {
		index := repo.db.Collection(dispatchKeys)
		result, err := index.DeleteMany(ctx, bson.D{})
		if err != nil || result.DeletedCount == 0 {
			t.Fatalf("empty derived keys: %v, %v", result, err)
		}
		entry := fixtureDispatch("p-one", "replay")
		run, err := repo.RunForDispatch(entry.ProjectID, entry.DispatchKey, "")
		if err != nil || run.ID != "run-1" {
			t.Fatalf("read during rebuild: %s %v", run.ID, err)
		}
		for range 2 {
			if err := repo.RebuildDispatchIndex(ctx); err != nil {
				t.Fatal(err)
			}
		}
		commands, err := repo.db.Collection(dispatchCommands).CountDocuments(ctx, bson.D{})
		if err != nil {
			t.Fatal(err)
		}
		requireCount(t, ctx, index, bson.D{}, commands)
		if _, err := repo.db.Collection(runEntries).DeleteOne(ctx, bson.D{
			{Key: "run_id", Value: run.ID}, {Key: "kind", Value: eventEntry}, {Key: "position", Value: 1},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.RunForDispatch(entry.ProjectID, entry.DispatchKey, ""); err == nil || !strings.Contains(err.Error(), "incomplete") {
			t.Fatalf("accepted truncated timeline: %v", err)
		}
		if _, err := repo.db.Collection(runSnapshots).DeleteOne(ctx, idFilter(run.ID)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "replacement"), entry, fixturePolicy("platform", 0)); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
			t.Fatalf("deleted run replay: %v", err)
		}
	})
}

func TestMongoExecutionDispatchRetriesLostCommitReply(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_FAULTS") != "1" {
		t.Skip("enable only for the isolated replica-set fixture with enableTestCommands")
	}
	var attempts atomic.Int64
	ctx, repo := testRepo(t, &event.CommandMonitor{
		Started: func(_ context.Context, event *event.CommandStartedEvent) {
			if event.CommandName == "commitTransaction" {
				attempts.Add(1)
			}
		},
	})
	admin := repo.db.Client().Database("admin")
	fail := bson.D{
		{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
		{Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "closeConnection", Value: true}}},
	}
	if err := admin.RunCommand(ctx, fail).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err()
		if err != nil {
			t.Error(err)
		}
	})
	entry := fixtureDispatch("p-fault", "lost-commit-reply")
	var applied atomic.Int64
	run, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "run-fault"), entry, func(context.Context) (dispatchAdmission, error) {
		applied.Add(1)
		return dispatchAdmission{Bucket: runstore.PlatformAdmissionBucketKey, Limit: 1}, nil
	})
	if err != nil || !created || run.ID != "run-fault" || attempts.Load() < 2 || applied.Load() != 1 {
		t.Fatalf("retry result: run=%q created=%v attempts=%d applications=%d error=%v", run.ID, created, attempts.Load(), applied.Load(), err)
	}
	requireCount(t, ctx, repo.db.Collection(dispatchCommands), bson.D{}, 1)
	requireCount(t, ctx, repo.db.Collection(runSnapshots), bson.D{}, 1)
}

func TestMongoExecutionDispatchSurvivesPrimaryChange(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_FAILOVER") != "1" {
		t.Skip("enable only for an isolated multi-member replica set")
	}
	if strings.Count(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI"), ",") < 2 {
		t.Fatal("failover fixture requires at least three loopback seeds")
	}
	ctx, repo := testRepo(t, nil)
	admin := repo.db.Client().Database("admin")
	before := waitForPrimary(t, ctx, admin, "")
	entry := fixtureDispatch("p-failover", "before-stepdown")
	policy := fixturePolicy(runstore.PlatformAdmissionBucketKey, 2)
	original, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "first-primary-run"), entry, policy)
	if err != nil || !created {
		t.Fatalf("write on original primary: %v %v", created, err)
	}

	// The command insert has reached the old primary when the policy callback
	// starts. Hold that attempt until a different member is primary.
	started := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	open := fixtureDispatch(entry.ProjectID, "while-stepping-down")
	type outcome struct {
		run     domain.Run
		created bool
		err     error
	}
	done := make(chan outcome, 1)
	var attempts atomic.Int64
	go func() {
		run, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(open.ProjectID, "second-primary-run"), open,
			func(ctx context.Context) (dispatchAdmission, error) {
				if attempts.Add(1) == 1 {
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
						return dispatchAdmission{}, ctx.Err()
					}
				}
				return policy(ctx)
			})
		done <- outcome{run, created, err}
	}()
	select {
	case <-started:
	case result := <-done:
		t.Fatalf("in-flight command ended before stepdown: %v", result.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	stepDown := bson.D{{Key: "replSetStepDown", Value: 25}, {Key: "secondaryCatchUpPeriodSecs", Value: 5}}
	if err := admin.RunCommand(ctx, stepDown).Err(); err != nil && !mongo.IsNetworkError(err) {
		t.Fatal("step down fixture primary:", err)
	}
	after := waitForPrimary(t, ctx, admin, before)
	close(release)
	select {
	case result := <-done:
		if result.err != nil || !result.created || result.run.ID != "second-primary-run" || attempts.Load() < 2 {
			t.Fatalf("resume after primary change: %v %v %v, %d attempts", result.run.ID, result.created, result.err, attempts.Load())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	replayed, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(entry.ProjectID, "unexpected-replacement"), entry, policy)
	if err != nil || created || !sameRun(original, replayed) {
		t.Fatalf("committed replay after primary change: %v %v %v", replayed.ID, created, err)
	}
	requireCount(t, ctx, repo.db.Collection(dispatchCommands), bson.D{}, 2)
	requireCount(t, ctx, repo.db.Collection(dispatchKeys), bson.D{}, 2)
	requireCount(t, ctx, repo.db.Collection(runSnapshots), bson.D{}, 2)
	t.Logf("replica set changed primary %s -> %s with %d attempts for the in-flight command", before, after, attempts.Load())
}

func waitForPrimary(t *testing.T, ctx context.Context, admin *mongo.Database, previous string) string {
	t.Helper()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for {
		var hello struct {
			Host    string `bson:"me"`
			Primary bool   `bson:"isWritablePrimary"`
		}
		if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err == nil &&
			hello.Primary && hello.Host != "" && hello.Host != previous {
			return hello.Host
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for writable primary other than %q: %v", previous, ctx.Err())
		case <-poll.C:
		}
	}
}

func fixtureDispatch(project, key string) runstore.Dispatch {
	return runstore.Dispatch{ProjectID: project, DispatchKey: key, Fingerprint: "fixture-fingerprint"}
}

func fixtureRun(project, id string) domain.Run {
	now := time.Now().UTC()
	return domain.Run{
		ID: id, WorkflowID: "loop-fixture", Status: "running", Input: "Run from MongoDB execution",
		ExecutionContext: domain.TelemetryContext{ProjectID: project, ExecutionRunnerID: "fixed-runner", ExecutionMode: "runner", ExecutionPinned: true, ResponsibleUserID: 12},
		Nodes: map[string]*domain.NodeRun{
			"build": {NodeID: "build", Status: "pending"},
			"check": {NodeID: "check", Status: "pending"},
		},
		Events: []domain.RunEvent{
			{ID: id + "-01", RunID: id, Type: "run.started", Timestamp: now},
			{ID: id + "-02", RunID: id, Type: domain.RunEventSandboxSelected, Timestamp: now},
		},
		CreatedAt: now, OwnerInstanceID: "execution-instance", Generation: 1, LeaseUntil: now.Add(time.Minute),
	}
}

func fixturePolicy(bucket string, limit int) func(context.Context) (dispatchAdmission, error) {
	return func(context.Context) (dispatchAdmission, error) {
		return dispatchAdmission{Bucket: bucket, Limit: limit, ConcurrencyExempt: bucket != runstore.PlatformAdmissionBucketKey}, nil
	}
}

func sameRun(a, b domain.Run) bool {
	return a.ID == b.ID && a.Status == b.Status && a.Revision == b.Revision && a.UpdatedAt.Equal(b.UpdatedAt) &&
		a.ExecutionContext.ProjectID == b.ExecutionContext.ProjectID && reflect.DeepEqual(a.Nodes, b.Nodes) &&
		a.OwnerInstanceID == b.OwnerInstanceID && a.LeaseUntil.Equal(b.LeaseUntil) && reflect.DeepEqual(a.Events, b.Events)
}

func requireCount(t *testing.T, ctx context.Context, collection *mongo.Collection, filter bson.D, want int64) {
	t.Helper()
	count, err := collection.CountDocuments(ctx, filter)
	if err != nil || count != want {
		t.Fatalf("%s count %d, want %d: %v", collection.Name(), count, want, err)
	}
}
