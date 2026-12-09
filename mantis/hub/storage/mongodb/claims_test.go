// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

var claimProject = storage.ProjectKey{Tenant: "team", Project: "demo"}
var claimTime = time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)

func TestMongoCombinedEventUsesOneCommandAndPreservesRetryLabels(t *testing.T) {
	commit := bson.D{{Key: "ok", Value: 1}}
	conflict := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 112},
		{Key: "errmsg", Value: "fixture write conflict"}, {Key: "errorLabels", Value: bson.A{"TransientTransactionError"}}}
	success := bson.D{{Key: "ok", Value: 1}, {Key: "nMatched", Value: 1}, {Key: "nInserted", Value: 1},
		{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "firstBatch", Value: bson.A{}}}}}
	store, commands := mockTaskStore(t, conflict, commit, success, commit, commit)
	store.enableProjectEventBulk()
	var callbacks int
	cursor, err := runTransaction(t.Context(), store.db.Client(), "event", func(ctx context.Context) (int64, error) {
		callbacks++
		project := projectState{ID: keyForProject(claimProject), EventCursor: 7, LeaseClock: claimTime}
		err := store.appendLeaseEvent(ctx, &project, "task", "agent", "task_claimed", "doing")
		return project.EventCursor, err
	})
	if err != nil || cursor != 8 || callbacks != 2 || len(*commands) != 4 {
		t.Fatalf("expected one ordered command per attempt, cursor=%d callbacks=%d commands=%d error=%v", cursor, callbacks, len(*commands), err)
	}
	if (*commands)[0].CommandName != "bulkWrite" || (*commands)[1].CommandName != "abortTransaction" ||
		(*commands)[2].CommandName != "bulkWrite" || (*commands)[3].CommandName != "commitTransaction" {
		t.Fatalf("event and cursor were not published in a single retryable command: %+v", *commands)
	}
	ops, err := (*commands)[2].Command.Lookup("ops").Array().Values()
	if err != nil || len(ops) != 2 || ops[0].Document().Lookup("update").AsInt64() != 0 ||
		ops[1].Document().Lookup("insert").AsInt64() != 1 ||
		ops[1].Document().Lookup("document", "value", "cursor").AsInt64() != 8 {
		t.Fatalf("unexpected event publication operations: %+v (%v)", ops, err)
	}
}

func TestMongoCombinedEventRestartsTransactionWhenPrimaryDoesNotSupportIt(t *testing.T) {
	cases := []struct {
		name    string
		code    int32
		message string
	}{
		{"unknown command", 59, "command not found"},
		{"disabled command", 115, "BulkWrite may not be run without featureFlagBulkWriteCommand enabled"},
		{"legacy command parser", 40415, "BSON field 'bulkWrite.errorsOnly' is an unknown field."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verifyMongoProjectEventRetry(t, tc.code, tc.message)
		})
	}
}

func verifyMongoProjectEventRetry(t *testing.T, code int32, message string) {
	t.Helper()
	unsupported := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: code}, {Key: "errmsg", Value: message}}
	commit := bson.D{{Key: "ok", Value: 1}}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	store, commands := mockTaskStore(t, unsupported, commit, write, write, commit)
	store.enableProjectEventBulk()
	var callbacks int
	cursor, err := runTransaction(t.Context(), store.db.Client(), "event", func(ctx context.Context) (int64, error) {
		callbacks++
		project := projectState{ID: keyForProject(claimProject), EventCursor: 7, LeaseClock: claimTime}
		err := store.appendLeaseEvent(ctx, &project, "task", "agent", "task_claimed", "doing")
		return project.EventCursor, err
	})
	if err != nil || cursor != 8 || callbacks != 2 || len(*commands) != 5 {
		t.Fatalf("expected legacy retry, cursor=%d callbacks=%d commands=%d error=%v", cursor, callbacks, len(*commands), err)
	}
	for i, name := range []string{"bulkWrite", "abortTransaction", "update", "insert", "commitTransaction"} {
		if (*commands)[i].CommandName != name {
			t.Fatalf("command %d is %s, want %s", i, (*commands)[i].CommandName, name)
		}
	}
	if (*commands)[0].Command.Lookup("txnNumber").AsInt64() == (*commands)[2].Command.Lookup("txnNumber").AsInt64() ||
		(*commands)[2].Command.Lookup("txnNumber").AsInt64() != (*commands)[4].Command.Lookup("txnNumber").AsInt64() {
		t.Fatal("legacy publication must use a fresh transaction")
	}
}

func TestMongoCombinedEventPreservesSingleAttemptTransactions(t *testing.T) {
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	commit := bson.D{{Key: "ok", Value: 1}}
	store, commands := mockTaskStore(t, write, write, commit)
	store.enableProjectEventBulk()
	_, err := runSingleTransaction(t.Context(), store.db.Client(), "once", func(ctx context.Context) (int64, error) {
		project := projectState{ID: keyForProject(claimProject), EventCursor: 7, LeaseClock: claimTime}
		err := store.appendLeaseEvent(ctx, &project, "task", "agent", "task_claimed", "doing")
		return project.EventCursor, err
	})
	if err != nil || len(*commands) != 3 || (*commands)[0].CommandName != "update" ||
		(*commands)[1].CommandName != "insert" || (*commands)[2].CommandName != "commitTransaction" {
		t.Fatalf("single-attempt callback must use the existing update and insert: %v (%d commands)", err, len(*commands))
	}
}

// claimFenceReplies represents a valid worker and a snapshot obtained after the primary project fence.
func claimFenceReplies() []bson.D {
	reply := func(value any) bson.D { return bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: value}} }
	return []bson.D{
		reply(bson.M{"actor": "agent", "project": "demo", "channel": "both"}),
		reply(bson.M{"name": "Worker"}),
		reply(bson.M{"scope": "write"}),
		reply(projectState{ID: keyForProject(claimProject), UnblockOn: "done", EventCursor: 7, LeaseClock: claimTime}),
		findTasksReply(credentialCollection, bson.M{"expires_at": claimTime.Add(time.Hour)}),
	}
}

// claimFixtureRow builds the authority row as it appears in a real tasks collection.
func claimFixtureRow(id, status string) taskDocument {
	return taskDocument{ID: taskID{Scope: keyForProject(claimProject), Task: id}, Position: 1,
		Value: storage.RuntimeTask{ID: id, Project: claimProject.Project, Version: 4, Status: status}}
}

func TestMongoClaim_BatchesLeaseEventAndReceipt_WhenPrimarySupportsBulkWrite(t *testing.T) {
	// given
	cmd := storage.TaskClaimCommand{ProjectKey: claimProject, TaskID: "task-a", Credential: "fixture-worker", RequestID: "claim-a"}
	write := mongoWriteAccepted()
	bulk := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nMatched", Value: 2}, {Key: "nInserted", Value: 2},
		{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "firstBatch", Value: bson.A{}}}}}
	store, commands := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection),
		findTasksReply(taskCollection, claimFixtureRow(cmd.TaskID, "todo")), findTasksReply(dependencyCollection), bulk, write, write, write)...)
	store.enableProjectEventBulk()

	// when
	lease, err := store.Claim(t.Context(), cmd)

	// then
	if len(*commands) < 10 || (*commands)[9].CommandName != "bulkWrite" {
		t.Fatalf("expected the first claim write to publish a single batch: %v", err)
	}
	if err != nil || lease == nil || lease.TaskID != cmd.TaskID || lease.Token == "" || lease.LeaseGeneration != 1 ||
		len(*commands) != 11 || (*commands)[10].CommandName != "commitTransaction" {
		t.Fatalf("expected one committed claim: %+v (%v)", lease, err)
	}
	command := (*commands)[9].Command
	ops, err := command.Lookup("ops").Array().Values()
	if err != nil || len(ops) != 4 || ops[2].Document().Lookup("document", "value", "cursor").AsInt64() != 8 {
		t.Fatalf("invalid claim and event batch: %v", err)
	}
	var receipt claimReceipt
	if err := bson.Unmarshal(ops[3].Document().Lookup("document").Document(), &receipt); err != nil ||
		receipt.Count != 1 || receipt.ID.Request != cmd.RequestID || len(receipt.Body) == 0 || bytes.Contains(receipt.Body, []byte(lease.Token)) {
		t.Fatal("the batch did not persist the encrypted receipt for the original request")
	}
	if command.Lookup("txnNumber").AsInt64() != (*commands)[10].Command.Lookup("txnNumber").AsInt64() {
		t.Fatal("the claim state and receipt must commit in the same transaction")
	}
}

// TestClaimCommitsEncryptedReceiptWithLease verifies all writes share the primary's transaction.
func TestClaimCommitsEncryptedReceiptWithLease(t *testing.T) {
	cmd := storage.TaskClaimCommand{ProjectKey: claimProject, TaskID: "task-a", Credential: "fixture-worker", RequestID: "claim-a"}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	success := bson.D{{Key: "ok", Value: 1}}
	replies := append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection),
		findTasksReply(taskCollection, claimFixtureRow("task-a", "todo")), findTasksReply(dependencyCollection), write, write, write, write, success)
	store, commands := mockTaskStore(t, replies...)
	lease, err := store.Claim(t.Context(), cmd)
	if err != nil || lease == nil || lease.Token == "" || lease.Attempt != 1 || lease.LeaseGeneration != 1 ||
		lease.Version != 5 || !lease.LeaseUntil.Equal(claimTime.Add(storage.DefaultTaskLease)) {
		t.Fatalf("unexpected claim result: %v", err)
	}
	names := []string{"findAndModify", "findAndModify", "findAndModify", "findAndModify", "find", "find", "find", "find", "find",
		"update", "update", "insert", "insert", "commitTransaction"}
	if len(*commands) != len(names) {
		t.Fatalf("expected %d commands, got %d", len(names), len(*commands))
	}
	for i, command := range *commands {
		if command.CommandName != names[i] || command.Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("command %d did not use the claim transaction: %s", i, command.CommandName)
		}
	}
	if (*commands)[0].Command.Lookup("readConcern", "level").StringValue() != "snapshot" ||
		(*commands)[13].Command.Lookup("writeConcern", "w").StringValue() != "majority" ||
		(*commands)[12].Command.Lookup("insert").StringValue() != receiptCollection ||
		bytes.Contains((*commands)[12].Command, []byte(lease.Token)) {
		t.Fatal("claim receipt was not sealed in a snapshot/majority transaction")
	}
	records, err := (*commands)[12].Command.Lookup("documents").Array().Values()
	if err != nil || len(records) != 1 {
		t.Fatal("expected one receipt")
	}
	var receipt claimReceipt
	if err := bson.Unmarshal(records[0].Document(), &receipt); err != nil {
		t.Fatal(err)
	}
	row := claimFixtureRow(cmd.TaskID, "doing")
	row.Value.Holder, row.Value.Generation, row.Value.LeaseUntil = "agent", lease.LeaseGeneration, &lease.LeaseUntil
	row.ClaimDigest = digestCredential(lease.Token)
	t.Run("replay with current lease", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, receipt),
			findTasksReply(taskCollection, row), success)...)
		got, err := peer.Claim(t.Context(), cmd)
		if err != nil || got == nil || got.Token != lease.Token || got.Version != lease.Version || got.LeaseGeneration != lease.LeaseGeneration {
			t.Fatalf("expected the original lease: %v", err)
		}
		for _, command := range *seen {
			if command.CommandName == "insert" {
				t.Fatal("replay created a new event or receipt")
			}
		}
	})
	t.Run("old generation", func(t *testing.T) {
		newRow := row
		newRow.Value.Generation++
		peer, _ := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, receipt),
			findTasksReply(taskCollection, newRow), success)...)
		got, err := peer.Claim(t.Context(), cmd)
		if got != nil {
			t.Fatal("returned an obsolete claim token")
		}
		assertClaimFault(t, err, "LEASE_LOST")
	})
	t.Run("changed task", func(t *testing.T) {
		peer, _ := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, receipt), success)...)
		changed := cmd
		changed.TaskID = "task-b"
		_, err := peer.Claim(t.Context(), changed)
		assertClaimFault(t, err, "CONFLICT")
	})
	t.Run("lost commit response", func(t *testing.T) {
		unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected unknown commit"},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
		rejected := append(append([]bson.D{}, replies[:len(replies)-1]...), unknown, success)
		peer, seen := mockTaskStore(t, append(rejected, missingWorkerReceiptReplies()...)...)
		got, err := peer.Claim(t.Context(), cmd)
		if got != nil {
			t.Fatal("returned an unconfirmed lease")
		}
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		assertReadOnlyWorkerReceiptLookup(t, *seen, len(replies))
	})
}

// TestQueueClaimSkipsBlockedDependency verifies the next task is selected from live prerequisites.
func TestQueueClaimSkipsBlockedDependency(t *testing.T) {
	cmd := storage.TaskClaimCommand{ProjectKey: claimProject, Credential: "fixture-worker", Labels: []string{"a", "a"}}
	first, second := claimFixtureRow("first", "todo"), claimFixtureRow("second", "todo")
	edge := bson.D{{Key: "_id", Value: dependencyID{TaskRef: first.ID, Prerequisite: "blocked"}}}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	store, commands := mockTaskStore(t, append(claimFenceReplies(),
		findTasksReply(taskCollection), findTasksReply(taskCollection, first, second), findTasksReply(dependencyCollection, edge),
		findTasksReply(taskCollection, claimFixtureRow("blocked", "doing")), findTasksReply(dependencyCollection),
		findTasksReply(taskCollection, second),
		write, write, write, bson.D{{Key: "ok", Value: 1}})...)
	got, err := store.Claim(t.Context(), cmd)
	if err != nil || got == nil || got.TaskID != "second" {
		t.Fatalf("the blocked task was not skipped: %v", err)
	}
	pipeline, err := (*commands)[6].Command.Lookup("pipeline").Array().Values()
	if err != nil || len(pipeline) != 3 {
		t.Fatal("expected scoped candidate pipeline")
	}
	scope := pipeline[0].Document().Lookup("$match").Document()
	labels, err := scope.Lookup("value.labels", "$all").Array().Values()
	if err != nil || len(labels) != 1 || scope.Lookup("_id.tenant").StringValue() != claimProject.Tenant {
		t.Fatal("queue did not use the canonical labels and tenant filter")
	}
}

// TestEmptyQueueRepeatedRequest retains the first observed empty outcome.
func TestEmptyQueueRepeatedRequest(t *testing.T) {
	cmd := storage.TaskClaimCommand{ProjectKey: claimProject, Credential: "fixture-worker", RequestID: "empty-queue"}
	ok := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	store, commands := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection),
		findTasksReply(taskCollection), findTasksReply(taskCollection), ok, ok)...)
	got, err := store.Claim(t.Context(), cmd)
	if err != nil || got != nil {
		t.Fatalf("expected an empty queue: %v", err)
	}
	rows, err := (*commands)[8].Command.Lookup("documents").Array().Values()
	if err != nil || len(rows) != 1 {
		t.Fatal("empty queue did not produce a receipt")
	}
	var receipt claimReceipt
	if err := bson.Unmarshal(rows[0].Document(), &receipt); err != nil {
		t.Fatal(err)
	}
	peer, replay := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, receipt), ok)...)
	got, err = peer.Claim(t.Context(), cmd)
	if err != nil || got != nil || len(*replay) != 7 || (*replay)[6].CommandName != "commitTransaction" {
		t.Fatalf("empty receipt replay scanned the queue or returned a new lease: %v", err)
	}
}

// TestClaimRefusesReadOnlyAndExpiredWorkers exercises both authority checks.
func TestClaimRefusesReadOnlyAndExpiredWorkers(t *testing.T) {
	cmd := storage.TaskClaimCommand{ProjectKey: claimProject, Credential: "fixture-worker", RequestID: "empty-queue"}
	ok := bson.D{{Key: "ok", Value: 1}}
	readOnly := claimFenceReplies()[:3]
	readOnly[2] = bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"scope": "read"}}}
	store, commands := mockTaskStore(t, append(readOnly, ok)...)
	_, err := store.Claim(t.Context(), cmd)
	assertClaimFault(t, err, "FORBIDDEN")
	if (*commands)[3].CommandName != "abortTransaction" {
		t.Fatal("a reader reached the project claim fence")
	}
	replies := claimFenceReplies()
	replies[4] = findTasksReply(credentialCollection)
	store, commands = mockTaskStore(t, append(replies, ok)...)
	_, err = store.Claim(t.Context(), cmd)
	assertClaimFault(t, err, "UNAUTHORIZED")
	if (*commands)[5].CommandName != "abortTransaction" {
		t.Fatal("a credential that expired before the project lock reached the receipt")
	}
}

// TestReapExpiresLeaseAndBlocksAtRetryLimit checks bounded recovery without a credential secret.
func TestReapExpiresLeaseAndBlocksAtRetryLimit(t *testing.T) {
	row := claimFixtureRow("expired", "doing")
	deadline := claimTime.Add(-time.Second)
	row.Value.Attempt, row.Value.Generation, row.Value.LeaseUntil = storage.MaxTaskAttempts, 5, &deadline
	row.ClaimDigest = digestCredential("old-lease")
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	fence := claimFenceReplies()[3]
	store, commands := mockTaskStore(t, fence, findTasksReply(taskCollection, row), write, write, write, bson.D{{Key: "ok", Value: 1}})
	count, err := store.Reap(t.Context(), claimProject, 2)
	if err != nil || count != 1 || (*commands)[1].Command.Lookup("limit").AsInt64() != 2 {
		t.Fatalf("expected one expired lease in the bounded batch: %d (%v)", count, err)
	}
	updates, err := (*commands)[4].Command.Lookup("updates").Array().Values()
	if err != nil || len(updates) != 1 {
		t.Fatal("expected one recovered task")
	}
	update := updates[0].Document().Lookup("u").Document()
	if update.Lookup("$unset", "claim_digest").Type == 0 || update.Lookup("$set", "value", "status").StringValue() != "blocked" ||
		update.Lookup("$set", "value", "generation").AsInt64() != 5 {
		t.Fatal("recovery did not retire the digest and keep the lease generation")
	}
}

// TestClaimRecoversExpiredTaskWithNextGeneration checks that the old lease is
// retired and the new one issued by one transaction on the same task.
func TestClaimRecoversExpiredTaskWithNextGeneration(t *testing.T) {
	cmd := storage.TaskClaimCommand{ProjectKey: claimProject, TaskID: "task-a", Credential: "fixture-worker"}
	expired := claimFixtureRow(cmd.TaskID, "doing")
	until := claimTime.Add(-time.Second)
	expired.Value.Holder, expired.Value.LeaseUntil = "previous-agent", &until
	expired.Value.Attempt, expired.Value.Generation = 1, 3
	expired.ClaimDigest = digestCredential("old-token")
	released := expired
	released.Value.Status, released.Value.Holder, released.Value.LeaseUntil = "todo", "", nil
	released.Value.Version++
	released.ClaimDigest = ""
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	store, commands := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, expired),
		write, write, write, findTasksReply(taskCollection, released), findTasksReply(dependencyCollection),
		write, write, write, bson.D{{Key: "ok", Value: 1}})...)
	lease, err := store.Claim(t.Context(), cmd)
	if err != nil || lease == nil || lease.AgentID != "agent" || lease.Attempt != 2 || lease.LeaseGeneration != 4 ||
		lease.Version != 6 || lease.Token == "old-token" {
		t.Fatalf("expected an expired task to be reclaimed with a fresh generation: %v", err)
	}
	for index, want := range map[int]string{7: "lease_expired", 13: "task_claimed"} {
		rows, err := (*commands)[index].Command.Lookup("documents").Array().Values()
		if err != nil || len(rows) != 1 || rows[0].Document().Lookup("value", "kind").StringValue() != want ||
			(*commands)[index].Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("expected %s in the current recovery transaction", want)
		}
	}
}

// assertClaimFault checks the externally visible domain result.
func assertClaimFault(t *testing.T, err error, code string) {
	t.Helper()
	var domain *storage.TaskClaimError
	if !errors.As(err, &domain) || domain.Code != code {
		t.Fatalf("wanted %s, got %v", code, err)
	}
}

func TestClaimReadsMultiplePrerequisitesInOneQuery(t *testing.T) {
	task := claimFixtureRow("dependent", "todo")
	first := claimFixtureRow("first", "done")
	second := claimFixtureRow("second", "review")
	edge := func(id taskID) bson.D {
		return bson.D{{Key: "_id", Value: dependencyID{TaskRef: task.ID, Prerequisite: id.Task}}}
	}
	store, commands := mockTaskStore(t, findTasksReply(dependencyCollection, edge(first.ID), edge(second.ID)),
		findTasksReply(taskCollection, second, first))
	ready, err := store.claimDependenciesReady(t.Context(), projectState{ID: task.ID.Scope, UnblockOn: "review"}, task.ID)
	if err != nil || !ready || len(*commands) != 2 {
		t.Fatalf("expected both prerequisites in two reads, ready=%t, commands=%d: %v", ready, len(*commands), err)
	}
	ids, err := (*commands)[1].Command.Lookup("filter", "_id", "$in").Array().Values()
	if err != nil || len(ids) != 2 {
		t.Fatalf("expected both scoped prerequisite IDs in one query: %v", err)
	}
}
