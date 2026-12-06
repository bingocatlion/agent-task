// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// ownerReviewFence supplies an Owner, its distinct Agent record, and the serialized project.
func ownerReviewFence() []bson.D {
	return []bson.D{
		{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"actor": "owner", "channel": "both"}}},
		{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"owner": true}}},
		claimFenceReplies()[3],
	}
}

// reviewFixture represents the task document created by the native handoff.
func reviewFixture(verdict string) (storage.TaskReview, taskDocument) {
	task := claimFixtureRow("task-a", "review")
	task.Value.Revision = 3
	task.Submission = &taskSubmission{Agent: "agent", CredentialDigest: digestCredential("fixture-worker"), Revision: task.Value.Revision}
	in := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: claimProject, TaskID: task.ID.Task, Credential: "fixture-owner"},
		Verdict: verdict, Note: "Reviewed", Revision: task.Value.Revision, RequestID: "review-1"}
	return in, task
}

// TestMongoReviewApprovalCommitsWritebackAndReplays checks the durable intent and the exact review receipt.
func TestMongoReviewApprovalCommitsWritebackAndReplays(t *testing.T) {
	in, row := reviewFixture("approve")
	row.Value.Source, row.Value.Change, row.Value.Key = "openspec", "feature", "1.2"
	row.Fingerprint = strings.Repeat("a", 64)
	ok := mongoWriteAccepted()
	mock := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok, ok, ok, ok,
		findTasksReply(dependencyCollection), ok, ok)
	store, seen := mockTaskStore(t, mock...)
	out, err := store.Review(t.Context(), in)
	if err != nil || out.Task == nil || out.Status != "done" || out.Task.SyncStatus != "pending" ||
		out.Version != row.Value.Version+1 || out.Revision != row.Value.Revision {
		t.Fatalf("expected approved task and pending writeback: %v", err)
	}
	intent := handoffReceiptFromInsert[writebackIntent](t, (*seen)[5].Command)
	if (*seen)[5].Command.Lookup("insert").StringValue() != writebackCollection ||
		intent.ID.Scope != keyForProject(in.ProjectKey) || intent.ID.Change != "feature" || intent.ID.Task != in.TaskID ||
		intent.Revision != in.Revision || intent.SpecKey != "1.2" {
		t.Fatal("approval did not enqueue the exact approved submission")
	}
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[10].Command)
	if receipt.ID.Kind != reviewKind || bytes.Contains(receipt.Body, []byte(row.Submission.CredentialDigest)) ||
		(*seen)[5].Command.Lookup("txnNumber").AsInt64() != (*seen)[10].Command.Lookup("txnNumber").AsInt64() ||
		(*seen)[11].CommandName != "commitTransaction" {
		t.Fatal("review receipt and outbox were not atomic or leaked submission credentials")
	}
	peer, replay := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, receipt), ok)...)
	again, err := peer.Review(t.Context(), in)
	if err != nil || again.Task == nil || again.Version != out.Version || len(*replay) != 5 || (*replay)[4].CommandName != "commitTransaction" {
		t.Fatalf("same review request produced another update: %v", err)
	}
	changed := in
	changed.Note = "different"
	peer, _ = mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, receipt), ok)...)
	_, err = peer.Review(t.Context(), changed)
	assertClaimFault(t, err, "CONFLICT")
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected unknown commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	recovery := []bson.D{
		findTasksReply(credentialCollection, credentialAuthority{Actor: "owner", Channel: "both"}),
		findTasksReply(agentCollection, bson.M{"owner": true}),
		findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject), UnblockOn: "done", LeaseClock: claimTime}),
		findTasksReply(receiptCollection), ok,
	}
	replies := append(mock[:11:11], unknown, ok)
	peer, replay = mockTaskStore(t, append(replies, recovery...)...)
	unconfirmed, err := peer.Review(t.Context(), in)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.Task != nil {
		t.Fatal("an unconfirmed review returned a task")
	}
	want := []string{"abortTransaction", "find", "find", "find", "find", "abortTransaction"}
	recoveryCommands := (*replay)[12:]
	if len(recoveryCommands) != len(want) {
		t.Fatalf("expected %d recovery commands, got %d", len(want), len(recoveryCommands))
	}
	for i, command := range recoveryCommands {
		if command.CommandName != want[i] {
			t.Fatalf("unexpected recovery command %d: %s", i, command.CommandName)
		}
	}
	rejected := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 121}, {Key: "errmsg", Value: "injected review receipt failure"}}
	peer, failure := mockTaskStore(t, append(mock[:10:10], rejected, ok)...)
	if unconfirmed, err := peer.Review(t.Context(), in); unconfirmed.Task != nil || err == nil ||
		(*failure)[11].CommandName != "abortTransaction" {
		t.Fatal("receipt failure did not abort the review and writeback transaction")
	}
}

// TestMongoReviewRejectPreservesDependentLease checks return-for-rework and downstream notification.
func TestMongoReviewRejectPreservesDependentLease(t *testing.T) {
	in, row := reviewFixture("reject")
	lease, child := leaseFixture()
	child.ID.Task, child.Value.ID = "child", "child"
	child.ClaimDigest = digestCredential(lease.ClaimToken)
	edge := dependencyEdge{ID: dependencyID{TaskRef: child.ID, Prerequisite: row.ID.Task}}
	ok := mongoWriteAccepted()
	mock := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row),
		findTasksReply(dependencyCollection, edge), findTasksReply(taskCollection, child), ok, ok, ok, ok, ok, ok,
		findTasksReply(dependencyCollection), ok, ok)
	store, seen := mockTaskStore(t, mock...)
	out, err := store.Review(t.Context(), in)
	if err != nil || out.Status != "todo" || out.Task == nil || out.Task.Notes[0].Kind != "review_reject" {
		t.Fatalf("expected a returned task with reviewer feedback: %v", err)
	}
	for index, expect := range map[int]struct{ Task, Kind string }{8: {"child", "dependency_reopened"}, 11: {"task-a", "review_reject"}} {
		event := handoffReceiptFromInsert[eventDocument](t, (*seen)[index].Command)
		if event.Value.TaskID != expect.Task || event.Value.Kind != expect.Kind {
			t.Fatalf("expected %s on %s", expect.Kind, expect.Task)
		}
	}
	childUpdate := mongoUpdateFields(t, (*seen)[9].Command)
	if childUpdate.Lookup("$set", "claim_digest").StringValue() != child.ClaimDigest ||
		childUpdate.Lookup("$set", "value", "generation").AsInt64() != lease.LeaseGeneration {
		t.Fatal("reopening the dependency invalidated a downstream lease")
	}
	upstream := mongoUpdateFields(t, (*seen)[12].Command)
	var pref taskPreference
	if err := bson.Unmarshal(upstream.Lookup("$set", "preference").Document(), &pref); err != nil ||
		pref.Agent != row.Submission.Agent || !pref.Until.Equal(claimTime.Add(storage.DefaultTaskPreference)) {
		t.Fatalf("expected submitter to receive the original rework window: %v", err)
	}
}

// TestMongoReviewBatchUsesIndependentRevisions checks one success and one conflict in input order.
func TestMongoReviewBatchUsesIndependentRevisions(t *testing.T) {
	in, row := reviewFixture("approve")
	ok := mongoWriteAccepted()
	preflight := append(ownerReviewFence(), ok)
	approved := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok, ok, ok,
		findTasksReply(dependencyCollection), ok, ok)
	conflict := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok)
	store, _ := mockTaskStore(t, append(append(preflight, approved...), conflict...)...)
	result, err := store.ReviewBatch(t.Context(), storage.TaskReviewBatch{ProjectKey: in.ProjectKey, Credential: in.Credential,
		Items: []storage.TaskReviewItem{
			{TaskID: in.TaskID, Verdict: in.Verdict, Revision: in.Revision, RequestID: in.RequestID},
			{TaskID: in.TaskID, Verdict: in.Verdict, Revision: in.Revision - 1, RequestID: "stale"},
		}})
	if err != nil || len(result) != 2 || result[0].Decision == nil || result[0].Decision.Status != "done" ||
		result[1].Error == nil || result[1].Error.Code != "CONFLICT" {
		t.Fatalf("did not retain the successful item independently of the stale review: %v", err)
	}
}

// TestMongoReviewerCannotReviewOwnSubmission checks role validation against submitted identity.
func TestMongoReviewerCannotReviewOwnSubmission(t *testing.T) {
	in, row := reviewFixture("approve")
	in.Credential = "fixture-worker"
	reviewer := claimFenceReplies()
	reviewer[2] = bson.D{{Key: "ok", Value: 1}, {Key: "value", Value: bson.M{"scope": "write", "reviewer": true}}}
	ok := mongoWriteAccepted()
	store, seen := mockTaskStore(t, append(reviewer, findTasksReply(receiptCollection), findTasksReply(taskCollection, row), ok)...)
	_, err := store.Review(t.Context(), in)
	assertClaimFault(t, err, "FORBIDDEN")
	if (*seen)[7].CommandName != "abortTransaction" {
		t.Fatal("self-review reached a business write")
	}
}

// TestMongoReworkPreferenceRequiresCurrentTaskPermission verifies that another credential must be eligible for this task.
func TestMongoReworkPreferenceRequiresCurrentTaskPermission(t *testing.T) {
	task := claimFixtureRow("task-a", "todo")
	task.Preference = &taskPreference{Agent: "agent", Until: claimTime.Add(time.Hour)}
	project := projectState{ID: keyForProject(claimProject), LeaseClock: claimTime}
	active := findTasksReply(agentCollection, bson.M{"name": "Worker"})
	grant := findTasksReply(grantCollection, bson.M{"scope": "write"})
	other := bson.M{"channel": "mcp", "policy": `[{"resource":"task","resource_id":"task-b","action":"claim","channel":"mcp"}]`}
	allowed := bson.M{"channel": "mcp", "policy": `[{"resource":"task","resource_id":"task-a","action":"claim","channel":"mcp"}]`}
	for _, sample := range []struct {
		credentials bson.D
		want        bool
	}{
		{findTasksReply(credentialCollection, other), false},
		{findTasksReply(credentialCollection, other, allowed), true},
	} {
		store, seen := mockTaskStore(t, active, grant, sample.credentials)
		got, err := store.reservedForAnotherWorker(t.Context(), project, task, "peer")
		if err != nil || got != sample.want {
			t.Fatalf("rework availability did not match current credential eligibility: %v", err)
		}
		filter := (*seen)[2].Command.Lookup("filter").Document()
		if filter.Lookup("_id.tenant").StringValue() != claimProject.Tenant ||
			filter.Lookup("project").StringValue() != claimProject.Project || filter.Lookup("actor").StringValue() != task.Preference.Agent {
			t.Fatal("rework check queried credentials outside its scope")
		}
	}
}

// mongoUpdateFields returns the one update document recorded by the mocked driver.
func mongoUpdateFields(t *testing.T, command bson.Raw) bson.Raw {
	t.Helper()
	rows, err := command.Lookup("updates").Array().Values()
	if err != nil || len(rows) != 1 {
		t.Fatal("expected one MongoDB document update")
	}
	return rows[0].Document().Lookup("u").Document()
}
