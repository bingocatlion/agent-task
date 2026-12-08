// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func writebackFixture() (storage.TaskWritebackReport, taskDocument, writebackIntent, repositoryBinding) {
	task := claimFixtureRow("task-a", "done")
	task.Value.Source, task.Value.Change, task.Value.Key = "openspec", "feature", "1.2"
	task.Value.SyncStatus, task.Value.Revision = "pending", 3
	task.Fingerprint = strings.Repeat("a", 64)
	repo := repositoryBinding{ID: repositoryID{Scope: task.ID.Scope, Repo: "repo-1"},
		Remote: "github.com/example/sample", OpenSpecRoot: "specs"}
	source := &storage.TaskPlanSource{RepositoryID: repo.ID.Repo, Remote: repo.Remote,
		Path: "specs/changes/feature/tasks.md", SourceSHA256: strings.Repeat("b", 64)}
	access := storage.TaskWritebackAccess{ProjectKey: claimProject, Change: task.Value.Change, Credential: "fixture-owner"}
	in := storage.TaskWritebackReport{TaskWritebackAccess: access, Outcome: "confirmed", ConfirmationID: "sync-1",
		FileSHA256: strings.Repeat("c", 64), RepositoryID: source.RepositoryID, Path: source.Path,
		Tasks: []storage.ApprovedTask{{TaskID: task.ID.Task, SpecKey: task.Value.Key, Fingerprint: task.Fingerprint,
			Revision: task.Value.Revision, Source: source}}}
	intent := writebackIntent{ID: writebackID{Scope: task.ID.Scope, Change: task.Value.Change, Task: task.ID.Task},
		SpecKey: task.Value.Key, Revision: task.Value.Revision}
	return in, task, intent, repo
}

func writebackPlanReply(in storage.TaskWritebackReport) bson.D {
	return findTasksReply(planCollection, planBinding{RepositoryID: in.RepositoryID, SourceSHA256: in.Tasks[0].Source.SourceSHA256})
}

func writebackReportReplies(in storage.TaskWritebackReport, repo repositoryBinding) []bson.D {
	return append(ownerReviewFence(), findTasksReply(receiptCollection), writebackPlanReply(in), findTasksReply(repositoryCollection, repo))
}

func TestMongoPendingWritebackReturnsBoundProofInPositionOrder(t *testing.T) {
	in, row, intent, repo := writebackFixture()
	base := append(ownerReviewFence(), writebackPlanReply(in), findTasksReply(repositoryCollection, repo))
	replies := append(base, findTasksReply(writebackCollection, intent), findTasksReply(taskCollection, row), mongoWriteAccepted())
	store, commands := mockTaskStore(t, replies...)
	rows, err := store.PendingWriteback(t.Context(), in.TaskWritebackAccess)
	if err != nil || len(rows) != 1 || rows[0].TaskID != row.ID.Task || rows[0].Revision != row.Value.Revision ||
		rows[0].Fingerprint != row.Fingerprint || rows[0].Source == nil || *rows[0].Source != *in.Tasks[0].Source {
		t.Fatalf("unexpected checklist proof: %+v (%v)", rows, err)
	}
	sorted := (*commands)[6].Command.Lookup("sort").Document()
	if sorted.Lookup("position").AsInt64() != 1 || sorted.Lookup("_id.task").AsInt64() != 1 ||
		(*commands)[5].Command.Lookup("filter", "_id.change").StringValue() != in.Change ||
		(*commands)[7].CommandName != "commitTransaction" {
		t.Fatal("the pending list was not change-scoped and stably ordered in the transaction")
	}
	intent.Revision++
	peer, _ := mockTaskStore(t, append(base[:len(base):len(base)], findTasksReply(writebackCollection, intent),
		findTasksReply(taskCollection, row), mongoWriteAccepted())...)
	stale, err := peer.PendingWriteback(t.Context(), in.TaskWritebackAccess)
	if err == nil || stale != nil {
		t.Fatal("a stale pending revision was read as an approved writeback")
	}
}

func TestMongoWritebackConfirmCommitsAndReplaysAcrossOwnerCredentials(t *testing.T) {
	in, row, intent, repo := writebackFixture()
	ok := mongoWriteAccepted()
	replies := append(writebackReportReplies(in, repo), findTasksReply(taskCollection, row), findTasksReply(writebackCollection, intent),
		ok, ok, ok, ok, ok, ok)
	store, commands := mockTaskStore(t, replies...)
	receipt, err := store.RecordWriteback(t.Context(), in)
	if err != nil || receipt.Acknowledged != 1 || receipt.Outcome != "confirmed" || receipt.FileSHA256 != in.FileSHA256 ||
		!receipt.RecordedAt.Equal(claimTime) {
		t.Fatalf("confirmation failed: %+v (%v)", receipt, err)
	}
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[11].Command)
	stored := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[12].Command)
	if (*commands)[9].CommandName != "delete" || (*commands)[9].Command.Lookup("delete").StringValue() != writebackCollection ||
		event.Value.Kind != "spec_synced" || event.Value.Cursor != 8 || event.Value.TaskID != row.ID.Task ||
		(*commands)[13].CommandName != "commitTransaction" ||
		stored.ID != writebackReceiptID(writebackPlanID(in.TaskWritebackAccess), in.ConfirmationID) ||
		bytes.Contains(stored.Body, []byte(in.Credential)) {
		t.Fatal("writeback effects or receipt had incorrect data")
	}
	for i := 8; i <= 13; i++ {
		if (*commands)[i].Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatal("a writeback effect ran outside the transaction")
		}
	}
	fences := append(ownerReviewFence(), findTasksReply(receiptCollection, stored), ok)
	peer, replay := mockTaskStore(t, fences...)
	in.Credential = "replacement-owner"
	again, err := peer.RecordWriteback(t.Context(), in)
	if err != nil || again != receipt || len(*replay) != 5 {
		t.Fatalf("confirmation was not replayed across eligible Owner keys: %+v (%v)", again, err)
	}
	peer, _ = mockTaskStore(t, append(writebackReceiptReadReplies(in, stored), ok)...)
	got, err := peer.ReadWritebackReceipt(t.Context(), in.TaskWritebackAccess, in.ConfirmationID)
	if err != nil || got.Receipt != receipt || got.Report.Credential != "" || got.Report.Path != in.Path {
		t.Fatalf("failed to read scoped writeback proof: %+v (%v)", got.Receipt, err)
	}
	peer, _ = mockTaskStore(t, fences...)
	in.FileSHA256 = strings.Repeat("d", 64)
	_, err = peer.RecordWriteback(t.Context(), in)
	assertClaimFault(t, err, "CONFLICT")

	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected unknown commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	peer, _ = mockTaskStore(t, append(replies[:13:13], unknown)...)
	in.FileSHA256 = receipt.FileSHA256
	out, err := peer.RecordWriteback(t.Context(), in)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if out.Acknowledged != 0 {
		t.Fatal("returned an unconfirmed receipt")
	}
}

// writebackReceiptReadReplies models Owner authorization and the receipt
// lookup in the same snapshot, without modifying the project.
func writebackReceiptReadReplies(in storage.TaskWritebackReport, stored taskResultReceipt) []bson.D {
	return []bson.D{
		findTasksReply(credentialCollection, bson.M{"actor": "owner", "channel": "both"}),
		findTasksReply(agentCollection, bson.M{"owner": true}),
		findTasksReply(projectCollection, projectState{ID: keyForProject(in.ProjectKey), LeaseClock: claimTime}),
		findTasksReply(receiptCollection, stored),
	}
}

// TestMongoReadWritebackReceiptReturnsSnapshotWithoutCommit verifies that
// looking up a committed receipt does not depend on another commit response.
func TestMongoReadWritebackReceiptReturnsSnapshotWithoutCommit(t *testing.T) {
	// given
	in, _, _, _ := writebackFixture()
	want := storage.TaskWritebackReceipt{Acknowledged: 1, Outcome: in.Outcome, FileSHA256: in.FileSHA256, RecordedAt: claimTime}
	body, err := json.Marshal(storage.TaskWritebackRecord{Report: in, Receipt: want})
	if err != nil {
		t.Fatal(err)
	}
	stored := taskResultReceipt{ID: writebackReceiptID(writebackPlanID(in.TaskWritebackAccess), in.ConfirmationID),
		Fingerprint: digestCredential(string(body)), Count: 1, Body: body}
	failedCommit := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture cannot confirm a new commit"}}
	store, commands := mockTaskStore(t, append(writebackReceiptReadReplies(in, stored), failedCommit)...)
	store.writeAdmission = true

	// when
	record, err := store.ReadWritebackReceipt(t.Context(), in.TaskWritebackAccess, in.ConfirmationID)

	// then
	var names []string
	for _, command := range *commands {
		names = append(names, command.CommandName)
	}
	if err != nil || record.Receipt != want || record.Report.Credential != "" {
		t.Fatalf("expected original receipt from the read snapshot: %+v (%v), commands: %v", record.Receipt, err, names)
	}
	if !slices.Equal(names, []string{"find", "find", "find", "find", "abortTransaction"}) {
		t.Fatalf("expected read snapshot cleanup without a new commit, got %v", names)
	}
}

func TestMongoWritebackConflictPreservesIntentAndRejectsStaleProof(t *testing.T) {
	in, row, intent, repo := writebackFixture()
	in.Outcome = "conflict"
	in.Mismatches = []storage.TaskWritebackMismatch{{TaskID: row.ID.Task, Reason: "edited", Line: 6,
		ObservedFingerprint: strings.Repeat("f", 64)}}
	ok := mongoWriteAccepted()
	replies := append(writebackReportReplies(in, repo), findTasksReply(taskCollection, row), findTasksReply(writebackCollection, intent),
		ok, ok, ok, ok, ok)
	store, commands := mockTaskStore(t, replies...)
	receipt, err := store.RecordWriteback(t.Context(), in)
	if err != nil || receipt.Outcome != "conflict" {
		t.Fatalf("conflict update failed: %+v (%v)", receipt, err)
	}
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[10].Command)
	if event.Value.Kind != "spec_sync_conflict" {
		t.Fatal("writeback conflict did not produce the expected event")
	}
	for _, cmd := range *commands {
		if cmd.CommandName == "delete" {
			t.Fatal("a conflict removed the pending writeback")
		}
	}
	t.Run("edited source digest", func(t *testing.T) {
		stale := in
		item := in.Tasks[0]
		source := *item.Source
		source.SourceSHA256 = strings.Repeat("e", 64)
		item.Source = &source
		stale.Tasks = []storage.ApprovedTask{item}
		bad, seen := mockTaskStore(t, append(replies[:6:6], ok)...)
		_, err := bad.RecordWriteback(t.Context(), stale)
		assertClaimFault(t, err, "CONFLICT")
		if (*seen)[6].CommandName != "abortTransaction" {
			t.Fatal("a stale source was not rejected before task updates")
		}
	})
	t.Run("one stale task in a batch", func(t *testing.T) {
		stale := in
		another := in.Tasks[0]
		another.TaskID, another.SpecKey = "task-b", "1.3"
		stale.Tasks = []storage.ApprovedTask{in.Tasks[0], another}
		bad, seen := mockTaskStore(t, append(replies[:8:8], ok)...)
		_, err := bad.RecordWriteback(t.Context(), stale)
		assertClaimFault(t, err, "CONFLICT")
		if (*seen)[8].CommandName != "abortTransaction" {
			t.Fatal("a stale batch item caused updates to a different item")
		}
	})
}
