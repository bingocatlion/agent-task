// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoCheckpointReplaysReturnedPostgresReceipt(t *testing.T) {
	lease, task := leaseFixture()
	snapshot := storage.TaskSnapshot{NextStep: "Resume the old work after return"}
	task.Value.Checkpoint = &storage.TaskCheckpoint{Version: 3, Author: "agent", Snapshot: snapshot, SavedAt: claimTime}
	input := storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease, Snapshot: snapshot,
		RequestID: "postgres-checkpoint", InputSHA256: strings.Repeat("a", 64)}
	body, err := json.Marshal(task.Value)
	if err != nil {
		t.Fatal(err)
	}
	key := receiptID{Scope: task.ID.Scope, Principal: "agent", Kind: "postgres-save-checkpoint", Request: input.RequestID}
	prior := taskResultReceipt{ID: key, Fingerprint: input.InputSHA256, Count: 1, Body: body}
	replies := append(claimFenceReplies(), findTasksReply(receiptCollection, prior), mongoWriteAccepted())
	store, commands := mockTaskStore(t, replies...)
	got, err := store.SaveRuntimeTaskCheckpoint(t.Context(), input)
	if err != nil || got.Checkpoint == nil || got.Checkpoint.Version != 3 || got.Checkpoint.Snapshot.NextStep != snapshot.NextStep {
		t.Fatalf("expected the original PostgreSQL checkpoint response: %v", err)
	}
	if len(*commands) != 7 || (*commands)[6].CommandName != "commitTransaction" {
		t.Fatal("replay must not publish another checkpoint")
	}
	input.InputSHA256 = strings.Repeat("b", 64)
	peer, _ := mockTaskStore(t, replies...)
	_, err = peer.SaveRuntimeTaskCheckpoint(t.Context(), input)
	assertClaimFault(t, err, "CONFLICT")
}

func TestMongoCheckpoint_BatchesHistoryAndEvent_WhenPrimarySupportsBulkWrite(t *testing.T) {
	// given
	lease, row := leaseFixture()
	input := storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease, Snapshot: storage.TaskSnapshot{NextStep: "Run tests"},
		RequestID: "checkpoint-bulk", InputSHA256: strings.Repeat("a", 64)}
	bulk := bson.D{{Key: "ok", Value: 1}, {Key: "nMatched", Value: 3}, {Key: "nInserted", Value: 2},
		{Key: "cursor", Value: bson.M{"id": int64(0), "firstBatch": bson.A{}}}}
	store, commands := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row),
		bulk, mongoWriteAccepted(), mongoWriteAccepted(), mongoWriteAccepted(), mongoWriteAccepted())...)
	store.enableProjectEventBulk()

	// when
	result, err := store.SaveRuntimeTaskCheckpoint(t.Context(), input)

	// then
	if len(*commands) < 8 {
		t.Fatalf("checkpoint stopped before the first write: %v", err)
	}
	if first := (*commands)[7].CommandName; first != "bulkWrite" {
		t.Fatalf("expected one bulkWrite for the checkpoint and event, first write was %s", first)
	}
	if err != nil || result.Checkpoint == nil || result.Checkpoint.Version != 1 ||
		result.Checkpoint.Snapshot.NextStep != input.Snapshot.NextStep || len(*commands) != 10 ||
		(*commands)[8].CommandName != "insert" || (*commands)[9].CommandName != "commitTransaction" {
		t.Fatalf("expected one checkpoint and its receipt in the original transaction: %+v (%v)", result.Checkpoint, err)
	}
	command := (*commands)[7].Command
	namespaces, err := command.Lookup("nsInfo").Array().Values()
	if err != nil || len(namespaces) != 5 {
		t.Fatalf("expected five checkpoint write namespaces: %v", err)
	}
	for i, name := range []string{checkpointCollection, taskCollection, agentCollection, projectCollection, eventCollection} {
		if !strings.HasSuffix(namespaces[i].Document().Lookup("ns").StringValue(), "."+name) {
			t.Fatalf("checkpoint write %d should target %s", i, name)
		}
	}
	for _, index := range []int{7, 8, 9} {
		if (*commands)[index].Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("command %d escaped the checkpoint transaction", index)
		}
	}
}

// TestMongoCheckpointCommitsImmutableVersionAndReplays checks save, readback, retry and rollback.
func TestMongoCheckpointCommitsImmutableVersionAndReplays(t *testing.T) {
	lease, row := leaseFixture()
	row.Value.Checkpoint = &storage.TaskCheckpoint{Version: 2, Author: "agent", Snapshot: storage.TaskSnapshot{NextStep: "Before"}, SavedAt: claimTime.Add(-time.Minute)}
	input := storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease, Snapshot: storage.TaskSnapshot{NextStep: "Run tests", Branch: "dev", Commit: "abc"},
		RequestID: "checkpoint-3", InputSHA256: strings.Repeat("a", 64)}
	ok := mongoWriteAccepted()
	mock := append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok, ok, ok, ok, ok, ok, ok)
	store, commands := mockTaskStore(t, mock...)
	result, err := store.SaveRuntimeTaskCheckpoint(t.Context(), input)
	if err != nil || result.Checkpoint == nil || result.Checkpoint.Version != 3 || result.Checkpoint.Snapshot.NextStep != input.Snapshot.NextStep ||
		result.Generation != lease.LeaseGeneration || result.LeaseUntil == nil || !result.LeaseUntil.Equal(claimTime.Add(storage.DefaultTaskLease)) {
		t.Fatalf("expected checkpoint version 3 and the same renewed lease: %v", err)
	}
	for i, name := range []string{checkpointCollection, taskCollection, agentCollection, projectCollection, eventCollection, receiptCollection} {
		command := (*commands)[7+i]
		if command.Command.Lookup(command.CommandName).StringValue() != name ||
			command.Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("expected write to %s in the checkpoint transaction", name)
		}
	}
	if bytes.Contains((*commands)[12].Command, []byte(lease.ClaimToken)) || bytes.Contains((*commands)[12].Command, []byte(lease.Credential)) {
		t.Fatal("checkpoint receipt carried a credential")
	}
	docs, err := (*commands)[12].Command.Lookup("documents").Array().Values()
	if err != nil || len(docs) != 1 {
		t.Fatal("expected exactly one checkpoint receipt")
	}
	var prior taskResultReceipt
	if err := bson.Unmarshal(docs[0].Document(), &prior); err != nil {
		t.Fatal(err)
	}
	peer, replay := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, prior), ok)...)
	resolved, err := peer.SaveRuntimeTaskCheckpoint(t.Context(), input)
	if err != nil || resolved.Checkpoint == nil || resolved.Checkpoint.Version != 3 || len(*replay) != 7 ||
		(*replay)[6].CommandName != "commitTransaction" {
		t.Fatalf("checkpoint retry changed business state or lost the original version: %v", err)
	}
	changed := input
	changed.Snapshot.NextStep = "Changed"
	peer, _ = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection, prior), ok)...)
	_, err = peer.SaveRuntimeTaskCheckpoint(t.Context(), changed)
	assertClaimFault(t, err, "CONFLICT")
	row.Value.Generation++
	peer, _ = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok)...)
	_, err = peer.SaveRuntimeTaskCheckpoint(t.Context(), input)
	assertClaimFault(t, err, "LEASE_LOST")
	failed := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "injected receipt rejection"}}
	peer, rollback := mockTaskStore(t, append(mock[:12:12], failed, ok)...)
	unconfirmed, err := peer.SaveRuntimeTaskCheckpoint(t.Context(), input)
	if err == nil || unconfirmed.ID != "" || (*rollback)[13].CommandName != "abortTransaction" {
		t.Fatal("a rejected receipt did not abort the checkpoint transaction")
	}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected unknown commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	peer, recovery := mockTaskStore(t, append(append(mock[:13:13], unknown, ok), missingWorkerReceiptReplies()...)...)
	unconfirmed, err = peer.SaveRuntimeTaskCheckpoint(t.Context(), input)
	assertReadOnlyWorkerReceiptLookup(t, *recovery, 14)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.ID != "" {
		t.Fatal("returned an unconfirmed checkpoint")
	}
}

// TestMongoCheckpointHistoryPagesScopedSummaries verifies current read authorization and exclusive cursors.
func TestMongoCheckpointHistoryPagesScopedSummaries(t *testing.T) {
	lease, row := leaseFixture()
	row.Value.Checkpoint = &storage.TaskCheckpoint{Version: 3, Author: "agent", Snapshot: storage.TaskSnapshot{NextStep: "Review"}, SavedAt: claimTime}
	reader := claimFenceReplies()[:3]
	reader[2] = bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"scope": "read"}}}
	reader = append(reader, findTasksReply(taskCollection, row))
	ok := mongoWriteAccepted()
	old := checkpointDocument{ID: checkpointID{Task: row.ID, Version: 2}, Author: "agent", Snapshot: storage.TaskSnapshot{Branch: "main", Commit: "xyz"},
		SavedAt: claimTime.Add(-time.Minute)}
	store, commands := mockTaskStore(t, append(reader, findTasksReply(checkpointCollection, old), ok)...)
	items, err := store.ListRuntimeCheckpointHistory(t.Context(), lease.TaskAccess, 3, 1)
	if err != nil || len(items) != 1 || items[0].Version != 2 || items[0].Commit != "xyz" {
		t.Fatalf("exclusive cursor did not return version 2: %v", err)
	}
	query := (*commands)[4].Command
	if query.Lookup("filter", "_id.tenant").StringValue() != claimProject.Tenant ||
		query.Lookup("filter", "_id.project").StringValue() != claimProject.Project ||
		query.Lookup("filter", "_id.task").StringValue() != row.ID.Task ||
		query.Lookup("filter", "_id.version", "$lte").AsInt64() != 2 ||
		query.Lookup("sort", "_id.version").AsInt64() != -1 || query.Lookup("limit").AsInt64() != 1 ||
		query.Lookup("projection", "snapshot.nextstep").Type != 0 {
		t.Fatal("history did not scope and bound its summary query")
	}
	store, _ = mockTaskStore(t, append(reader, ok)...)
	latest, err := store.ReadRuntimeLatestCheckpoint(t.Context(), lease.TaskAccess)
	if err != nil || latest.Version != 3 || latest.Snapshot.NextStep != "Review" {
		t.Fatalf("read-only Agent could not read the latest checkpoint: %v", err)
	}
	old.ID.Version = 1
	store, _ = mockTaskStore(t, append(reader, findTasksReply(checkpointCollection, old), ok)...)
	if items, err := store.ListRuntimeCheckpointHistory(t.Context(), lease.TaskAccess, 3, 1); err == nil || len(items) != 0 {
		t.Fatal("accepted a missing checkpoint version")
	}
	otherProject := lease.TaskAccess
	otherProject.Project = "another-project"
	store, commands = mockTaskStore(t, reader[0], reader[1], ok)
	items, err = store.ListRuntimeCheckpointHistory(t.Context(), otherProject, 0, 2)
	assertClaimFault(t, err, "FORBIDDEN")
	if len(items) != 0 || (*commands)[2].CommandName != "abortTransaction" {
		t.Fatal("a project-scoped reader reached another project's history")
	}
}
