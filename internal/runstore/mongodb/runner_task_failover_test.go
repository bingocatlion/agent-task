// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoRunnerTaskCompletionSurvivesPrimaryChange(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_FAILOVER") != "1" {
		t.Skip("enable only for an isolated multi-member replica set")
	}
	uri := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	if strings.Count(uri, ",") < 2 {
		t.Fatal("failover fixture requires at least three loopback seeds")
	}

	const taskID = "runner-election-task"
	var armed atomic.Bool
	var commitStarts, commitSuccesses atomic.Int64
	var publications, commitRequests sync.Map
	commitEntered := make(chan bson.ObjectID, 1)
	release := make(chan struct{})
	var resume sync.Once
	defer resume.Do(func() { close(release) })
	ctx, writer, db := newMongoRunnerTaskFixture(t, &event.CommandMonitor{
		Started: func(ctx context.Context, command *event.CommandStartedEvent) {
			if !armed.Load() {
				return
			}
			key, ok := mongoRunnerPublicationKey(command.Command)
			if !ok {
				return
			}
			switch command.CommandName {
			case "update":
				if payload, ok := mongoRunnerReplacementPayload(command.Command, taskID); ok {
					publications.Store(key, payload)
				}
			case "commitTransaction":
				payload, found := publications.Load(key)
				if !found {
					return
				}
				commitRequests.Store(command.RequestID, struct{}{})
				if commitStarts.Add(1) == 1 {
					commitEntered <- payload.(bson.ObjectID)
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
			}
		},
		Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
			if _, tracked := commitRequests.LoadAndDelete(command.RequestID); tracked {
				commitSuccesses.Add(1)
			}
		},
		Failed: func(_ context.Context, command *event.CommandFailedEvent) {
			commitRequests.Delete(command.RequestID)
		},
	})

	// testDatabase has already restricted these seed addresses to loopback.
	// A separate observer session cannot add to the writer's commit counts.
	observerClient, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(10 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := observerClient.Disconnect(cleanup); err != nil {
			t.Error("disconnect failover observer:", err)
		}
	})
	observerDB := executionDatabase(observerClient.Database(db.Name()))
	observer, err := OpenRunnersRepo(ctx, observerDB)
	if err != nil {
		t.Fatal(err)
	}
	admin := observerClient.Database("admin")
	before := waitForPrimary(t, ctx, admin, "")

	runs, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	run := createTransferRun(t, ctx, runs, "runner-election", "runner-election-run")
	now := time.Now().UTC().Truncate(time.Millisecond)
	owner := run.ExecutionContext.ExecutionRunnerID
	if owner == "" {
		t.Fatal("failover run must be assigned to a Runner")
	}
	task := domain.RunnerTask{
		ID: taskID, RunID: run.ID, NodeID: "build", Provider: "codex", RunnerID: owner,
		Prompt: "Produce a fixture report", CreatedAt: now, MaxAttempts: 2,
		Invocation: mongoRunnerInvocation(run.ID),
	}
	mustPutMongoRunnerTask(t, writer, task)
	claimed := mustClaimMongoRunnerTask(t, writer, owner, task.Provider, task.ID, now)
	if err := writer.StartRunnerTask(task.ID, owner, claimed.Attempt, now); err != nil {
		t.Fatal(err)
	}
	events := []domain.RunnerTaskEvent{
		{Seq: 1, Type: "stdout", Data: "runner started", Ts: now},
		{Seq: 2, Type: "stdout", Data: "wrote fixture report", Ts: now},
	}
	mustAppendMongoRunnerEvents(t, writer, task.ID, owner, claimed.Attempt, now, events, len(events))
	const file = "out/report.txt"
	blobID := domain.RunnerOutputBlobID(task.ID, file, claimed.Attempt)
	blob, err := runs.SaveArtifactBlob(ctx, run.ID, blobID, bytes.NewBufferString("report generated before election"))
	if err != nil {
		t.Fatal(err)
	}
	var originalDoc runnerTaskDoc
	if err := observerDB.Collection(runnerTasks).FindOne(ctx, idFilter(task.ID)).Decode(&originalDoc); err != nil {
		t.Fatal(err)
	}

	// Larger receipts commit their staged parts before the replacement header
	// transaction. Only the commit that can expose the new header is paused.
	exit := 0
	result := strings.Repeat("terminal fixture report\n", 60_000)
	outputs := &domain.RunnerTaskOutputs{FileBlobs: map[string]domain.ArtifactBlob{file: blob}}
	completedAt := time.Now().UTC().Truncate(time.Millisecond)
	armed.Store(true)
	done := make(chan error, 1)
	go func() {
		err := writer.CompleteRunnerTask(task.ID, owner, claimed.Attempt, domain.RunnerTaskSuccess,
			&exit, result, "", map[string]string{"summary": "fixture"}, outputs, completedAt)
		armed.Store(false)
		done <- err
	}()
	var stagedID bson.ObjectID
	select {
	case stagedID = <-commitEntered:
	case err := <-done:
		t.Fatalf("completion returned before the commit barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	stepDown := bson.D{{Key: "replSetStepDown", Value: 25}, {Key: "secondaryCatchUpPeriodSecs", Value: 5}}
	if err := admin.RunCommand(ctx, stepDown).Err(); err != nil && !mongo.IsNetworkError(err) {
		t.Fatal("step down Runner fixture primary:", err)
	}
	after := waitForPrimary(t, ctx, admin, before)
	visible, ok := observer.RunnerTask(task.ID)
	if !ok || visible.Status != domain.RunnerTaskRunning || visible.LeaseOwner != owner ||
		visible.Attempt != claimed.Attempt || visible.LeaseUntil == nil || !visible.LeaseUntil.Equal(*claimed.LeaseUntil) ||
		visible.CompletedAt != nil || visible.ExitCode != nil || visible.Result != "" ||
		len(visible.Artifacts) != 0 || visible.Outputs != nil ||
		visible.Invocation == nil || visible.Invocation.CodexAPIKey != task.Invocation.CodexAPIKey {
		t.Fatal("observer saw lost lease fields or a partial terminal receipt before commit")
	}
	manifests := observerDB.Collection(runnerTaskPayloadManifests)
	requireCount(t, ctx, manifests, bson.D{{Key: "_id", Value: originalDoc.Payload.ID}, {Key: "state", Value: "published"}}, 1)
	requireCount(t, ctx, manifests, bson.D{{Key: "_id", Value: stagedID}, {Key: "state", Value: "staging"}}, 1)
	requireCount(t, ctx, manifests, bson.D{{Key: "state", Value: "published"}}, 1)
	var staged struct {
		Parts int64 `bson:"parts"`
	}
	if err := manifests.FindOne(ctx, idFilter(stagedID)).Decode(&staged); err != nil || staged.Parts < 2 {
		t.Fatalf("publication did not pause after committing several staged parts: parts=%d error=%v", staged.Parts, err)
	}
	requireCount(t, ctx, observerDB.Collection(runnerTaskPayloads), runnerPayloadFilter(stagedID), staged.Parts)
	if got := observer.RunnerTaskEventsAfter(task.ID, 1); !slices.Equal(got, events[1:]) {
		t.Fatal("primary change hid output from the existing runner cursor")
	}

	resume.Do(func() { close(release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("commit Runner completion after failover:", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if commitStarts.Load() < 2 || commitSuccesses.Load() != 1 {
		t.Fatalf("expected retried commit and one successful reply: started=%d succeeded=%d", commitStarts.Load(), commitSuccesses.Load())
	}
	final, ok := observer.RunnerTask(task.ID)
	if !ok || final.Status != domain.RunnerTaskSuccess || final.Attempt != claimed.Attempt ||
		final.ExitCode == nil || *final.ExitCode != exit || final.Result != result ||
		final.Artifacts["summary"] != "fixture" || final.Outputs == nil || final.Outputs.FileBlobs[file] != blob {
		t.Fatal("new primary did not retain the verified Runner completion")
	}
	mustSeeTerminalMongoRunnerTask(t, final, completedAt)
	mustSeeOutstandingMongoRunnerWork(t, observer, run.ID, false)

	if err := writer.CompleteRunnerTask(task.ID, owner, claimed.Attempt, domain.RunnerTaskFailed,
		nil, "stale repeat", "", nil, nil, completedAt); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("previous attempt could overwrite the committed receipt: %v", err)
	}
	var committedDoc runnerTaskDoc
	if err := observerDB.Collection(runnerTasks).FindOne(ctx, idFilter(task.ID)).Decode(&committedDoc); err != nil {
		t.Fatal(err)
	}
	if committedDoc.Payload.ID == originalDoc.Payload.ID || committedDoc.EventCursor != originalDoc.EventCursor {
		t.Fatal("completion did not replace the payload and keep the previous event cursor")
	}
	if got := observer.RunnerTaskEvents(task.ID); !slices.Equal(got, events) {
		t.Fatal("completion retry changed previously committed runner events")
	}
	requireCount(t, ctx, observerDB.Collection(runnerTasks), bson.D{}, 1)
	requireCount(t, ctx, manifests, bson.D{{Key: "_id", Value: committedDoc.Payload.ID}, {Key: "state", Value: "published"}}, 1)
	requireCount(t, ctx, manifests, bson.D{{Key: "state", Value: "published"}}, 1)
	requireCount(t, ctx, observerDB.Collection(runnerTaskPayloads), runnerPayloadFilter(committedDoc.Payload.ID), committedDoc.Payload.Parts)
	t.Logf("Runner completion survived primary change %s -> %s with %d commit commands", before, after, commitStarts.Load())
}

type runnerPublicationKey struct {
	session string
	txn     int64
}

func mongoRunnerPublicationKey(command bson.Raw) (runnerPublicationKey, bool) {
	session, sessionOK := command.Lookup("lsid").DocumentOK()
	txn, txnOK := command.Lookup("txnNumber").AsInt64OK()
	return runnerPublicationKey{session: string(session), txn: txn}, sessionOK && txnOK
}

func mongoRunnerReplacementPayload(command bson.Raw, taskID string) (bson.ObjectID, bool) {
	collection, _ := command.Lookup("update").StringValueOK()
	updates, ok := command.Lookup("updates").ArrayOK()
	if collection != runnerTasks || !ok {
		return bson.ObjectID{}, false
	}
	first, err := updates.IndexErr(0)
	if err != nil {
		return bson.ObjectID{}, false
	}
	update, ok := first.DocumentOK()
	if !ok {
		return bson.ObjectID{}, false
	}
	id, _ := update.Lookup("q", "_id").StringValueOK()
	if id != taskID {
		return bson.ObjectID{}, false
	}
	return update.Lookup("u", "payload", "id").ObjectIDOK()
}
