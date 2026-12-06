// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// TestMongoHandoffReplaysCommittedSubmissionAfterInterruptedContinuation checks both transaction phases.
func TestMongoHandoffReplaysCommittedSubmissionAfterInterruptedContinuation(t *testing.T) {
	lease, row := leaseFixture()
	row.Recovery = &taskRecovery{Digest: digestCredential("prior-recovery"), Agent: "agent", Generation: lease.LeaseGeneration}
	in := storage.TaskHandoff{ActiveTaskLease: lease, ToStatus: "review", Note: "Ready for review", RequestID: "handoff-1",
		Snapshot: &storage.TaskSnapshot{NextStep: "Verify the patch"}, ClaimNext: true}
	ok := mongoWriteAccepted()
	first := append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok, ok, ok, ok, ok, ok)
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected lost continuation commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	next := claimFixtureRow("task-b", "todo")
	followup := append(claimFenceReplies(), findTasksReply(receiptCollection), findTasksReply(taskCollection), findTasksReply(taskCollection, next),
		findTasksReply(dependencyCollection), findTasksReply(taskCollection, next), ok, ok, ok, ok, unknown)
	rejected := append(append(append([]bson.D{}, first...), followup...), ok)
	store, commands := mockTaskStore(t, append(rejected, missingWorkerReceiptReplies()...)...)
	out, err := store.Handoff(t.Context(), in)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if out.TaskID != "" || out.Next != nil {
		t.Fatal("returned an unconfirmed continuation")
	}
	if len(*commands) < 28 || (*commands)[12].CommandName != "commitTransaction" || (*commands)[27].CommandName != "commitTransaction" ||
		(*commands)[13].CommandName != "findAndModify" || !(*commands)[13].Command.Lookup("startTransaction").Boolean() {
		seen := make([]string, 0, len(*commands))
		for _, command := range *commands {
			seen = append(seen, command.CommandName)
		}
		t.Fatalf("original handoff did not commit before the separate continuation: %v", seen)
	}
	assertReadOnlyWorkerReceiptLookup(t, *commands, 28)
	updates, err := (*commands)[10].Command.Lookup("updates").Array().Values()
	if err != nil || len(updates) != 1 {
		t.Fatal("expected one authoritative handoff update")
	}
	update := updates[0].Document().Lookup("u").Document()
	if update.Lookup("$set", "value", "status").StringValue() != "review" ||
		update.Lookup("$set", "value", "revision").AsInt64() != 1 ||
		update.Lookup("$set", "value", "checkpoint", "version").AsInt64() != 1 ||
		update.Lookup("$set", "submission", "agent").StringValue() != "agent" ||
		update.Lookup("$set", "submission", "credential_digest").StringValue() != digestCredential(lease.Credential) ||
		update.Lookup("$unset", "claim_digest").Type == 0 || update.Lookup("$unset", "recovery").Type == 0 {
		t.Fatal("handoff lost its checkpoint, submission provenance or lease retirement")
	}
	firstReceipt := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[11].Command)
	nextReceipt := handoffReceiptFromInsert[claimReceipt](t, (*commands)[26].Command)
	if firstReceipt.ID.Kind != handoffKind || nextReceipt.ID.Kind != handoffNextKind ||
		firstReceipt.ID.Request != nextReceipt.ID.Request || firstReceipt.Fingerprint != nextReceipt.Fingerprint ||
		bytes.Contains(firstReceipt.Body, []byte(lease.ClaimToken)) || bytes.Contains(firstReceipt.Body, []byte(lease.Credential)) {
		t.Fatal("handoff and continuation did not store independent receipts without plaintext credentials")
	}
	readContinuationTask(t, &next, in, nextReceipt)

	firstReplay := append(claimFenceReplies(), findTasksReply(receiptCollection, firstReceipt), ok)
	followupReplay := append(claimFenceReplies(), findTasksReply(receiptCollection, nextReceipt), findTasksReply(taskCollection, next), ok)
	store, commands = mockTaskStore(t, append(append([]bson.D{}, firstReplay...), followupReplay...)...)
	recovered, err := store.Handoff(t.Context(), in)
	if err != nil || recovered.TaskID != row.ID.Task || recovered.SubmissionRevision != 1 || recovered.Status != "review" ||
		recovered.Next == nil || recovered.Next.TaskID != next.ID.Task || recovered.NextLeaseLost ||
		digestCredential(recovered.Next.Token) != next.ClaimDigest {
		t.Fatalf("original submission or continuation did not reconcile: %v", err)
	}
	for _, command := range *commands {
		if command.CommandName == "insert" || command.CommandName == "update" {
			t.Fatal("replay made another task, note or receipt")
		}
	}
	next.Value.Generation++
	lost := append(claimFenceReplies(), findTasksReply(receiptCollection, nextReceipt), findTasksReply(taskCollection, next), ok)
	store, _ = mockTaskStore(t, append(append([]bson.D{}, firstReplay...), lost...)...)
	recovered, err = store.Handoff(t.Context(), in)
	if err != nil || recovered.TaskID != row.ID.Task || !recovered.NextLeaseLost || recovered.Next != nil {
		t.Fatalf("replay failed to preserve the handoff while withholding an old continuation: %v", err)
	}

	// The first transaction may have committed before the next phase began.
	missingContinuation := append(append([]bson.D{}, followup[:len(followup)-1]...), ok)
	store, commands = mockTaskStore(t, append(append([]bson.D{}, firstReplay...), missingContinuation...)...)
	recovered, err = store.Handoff(t.Context(), in)
	if err != nil || recovered.TaskID != row.ID.Task || recovered.Next == nil || recovered.Next.TaskID != next.ID.Task {
		t.Fatalf("replay failed to resolve a continuation with no saved receipt: %v", err)
	}
	if (*commands)[6].CommandName != "commitTransaction" ||
		(*commands)[7].CommandName != "findAndModify" ||
		(*commands)[len(*commands)-1].CommandName != "commitTransaction" {
		t.Fatal("replay did not resolve the previously unstarted continuation independently")
	}
}

// handoffReceiptFromInsert reads back the captured durable BSON instead of building a duplicate receipt.
func handoffReceiptFromInsert[T any](t *testing.T, command bson.Raw) T {
	t.Helper()
	var result T
	docs, err := command.Lookup("documents").Array().Values()
	if err != nil || len(docs) != 1 {
		t.Fatal("expected one receipt insert")
	}
	if err := bson.Unmarshal(docs[0].Document(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

// readContinuationTask reconstructs the simulated persisted lease for the next backend response.
func readContinuationTask(t *testing.T, task *taskDocument, in storage.TaskHandoff, prior claimReceipt) {
	t.Helper()
	key := storage.CommandKey{Project: in.Project, Principal: "agent", Kind: handoffNextKind, RequestID: in.RequestID}
	aead, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(in.Credential))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := aead.Open(nil, nil, prior.Body, storage.ClaimReceiptCoordinates(in.Tenant, key))
	if err != nil {
		t.Fatal(err)
	}
	defer clear(raw)
	var response storage.TaskLease
	if err := json.Unmarshal(raw, &response); err != nil || response.TaskID != task.ID.Task || response.LeaseGeneration != 1 {
		t.Fatalf("continuation did not seal its original lease: %v", err)
	}
	task.Value.Generation, task.Value.Holder, task.Value.Status, task.Value.LeaseUntil = response.LeaseGeneration, response.AgentID, "doing", &response.LeaseUntil
	task.ClaimDigest = digestCredential(response.Token)
}

// TestMongoHandoffFencesScopedCredentialAndAbortsRejectedReceipt covers permission and rollback boundaries.
func TestMongoHandoffFencesScopedCredentialAndAbortsRejectedReceipt(t *testing.T) {
	lease, row := leaseFixture()
	in := storage.TaskHandoff{ActiveTaskLease: lease, ToStatus: "blocked", Note: "Cannot proceed", RequestID: "handoff-blocked"}
	ok := mongoWriteAccepted()
	token := bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"actor": "agent", "project": "demo", "channel": "both",
		"policy": `[{"resource":"task","resource_id":"task-a","action":"handoff","channel":"both"}]`}}}
	for _, attempted := range []storage.TaskHandoff{
		{ActiveTaskLease: lease, ToStatus: in.ToStatus, Note: in.Note, RequestID: in.RequestID, ClaimNext: true},
		{ActiveTaskLease: lease, ToStatus: in.ToStatus, Note: in.Note, RequestID: in.RequestID, Snapshot: &storage.TaskSnapshot{NextStep: "Inspect"}},
	} {
		store, commands := mockTaskStore(t, token, ok)
		_, err := store.Handoff(t.Context(), attempted)
		assertClaimFault(t, err, "FORBIDDEN")
		if (*commands)[1].CommandName != "abortTransaction" {
			t.Fatal("an over-scoped handoff reached the task")
		}
	}
	fence := claimFenceReplies()
	fence[0] = token
	reject := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "injected handoff receipt rejection"}}
	store, commands := mockTaskStore(t, append(fence, findTasksReply(receiptCollection), findTasksReply(taskCollection, row),
		ok, ok, ok, reject, ok)...)
	out, err := store.Handoff(t.Context(), in)
	if err == nil || out.TaskID != "" || (*commands)[11].CommandName != "abortTransaction" {
		t.Fatal("a rejected handoff receipt did not roll back the associated event and task changes")
	}
}
