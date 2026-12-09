// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

const runnerFixturePlatform = "https://runner.example"

func runnerFixtureBinding() runnerBinding {
	return runnerBinding{ID: runnerBindingID{Scope: keyForProject(claimProject), Binding: "binding-a"},
		Value: storage.DispatchBinding{ID: "binding-a", Project: claimProject.Project, BaseURL: runnerFixturePlatform, PlatformProject: "platform",
			WorkflowID: "workflow", RunnerID: "runner", Enabled: true, Version: 3}}
}

func TestMongoRunnerBindingPinsCurrentVersion(t *testing.T) {
	ok := mongoWriteAccepted()
	binding := runnerFixtureBinding()
	in := binding.Value
	in.ID, in.Version = "", 0
	store, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(runnerBindingCollection), ok, ok, ok, ok)...)
	first, err := store.PutRunnerBinding(t.Context(), claimProject, "fixture-owner", in)
	if err != nil || first.ID == "" || first.Version != 1 || first.BaseURL != in.BaseURL {
		t.Fatalf("Runner binding not stored: %+v (%v)", first, err)
	}
	stored := handoffReceiptFromInsert[runnerBinding](t, (*commands)[4].Command)
	if stored.Value != first || (*commands)[7].CommandName != "commitTransaction" {
		t.Fatal("Runner binding did not commit its target with the event")
	}
	in.RunnerID = "runner-updated"
	store, _ = mockTaskStore(t, append(ownerReviewFence(), findTasksReply(runnerBindingCollection, stored), ok, ok, ok, ok)...)
	changed, err := store.PutRunnerBinding(t.Context(), claimProject, "fixture-owner", in)
	if err != nil || changed.ID != first.ID || changed.Version != 2 || changed.RunnerID != in.RunnerID {
		t.Fatalf("Runner binding update failed: %+v (%v)", changed, err)
	}
}

func TestMongoRunnerReservationCommitsLeaseOutboxAndReplays(t *testing.T) {
	task := claimFixtureRow("task-a", "todo")
	task.Value.Title = "Check the project"
	target := runnerFixtureBinding()
	in := storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: claimProject, TaskID: task.ID.Task,
		RequestID: "dispatch-1", Credential: "fixture-worker"},
		BaseURL: target.Value.BaseURL, PlatformProject: target.Value.PlatformProject, WorkflowID: target.Value.WorkflowID,
		BindingID: target.Value.ID, BindingVersion: target.Value.Version}
	ok := mongoWriteAccepted()
	start := append(claimFenceReplies(), findTasksReply(runnerDispatchCollection), findTasksReply(receiptCollection), findTasksReply(runnerBindingCollection, target))
	replies := append(start[:8:8], findTasksReply(taskCollection), findTasksReply(taskCollection, task), findTasksReply(dependencyCollection),
		ok, ok, ok, ok, ok)
	store, commands := mockTaskStore(t, replies...)
	first, err := store.ReserveRunnerDispatch(t.Context(), in)
	if err != nil || first == nil || !first.Start || !first.KeyedCreation() || first.Attempt != 1 || first.Status != "submitting" ||
		first.Target == nil || *first.Target != target.Value {
		t.Fatalf("unexpected Runner reservation: %+v (%v)", first, err)
	}
	occupancy := mongoUpdateFields(t, (*commands)[11].Command).Lookup("$set", "runner_occupation").Document()
	selected := handoffReceiptFromInsert[runnerDispatch](t, (*commands)[14].Command)
	if occupancy.Lookup("request").StringValue() != in.RequestID || occupancy.Lookup("generation").AsInt64() != selected.Generation ||
		selected.ID.Scope != task.ID.Scope || selected.Work == nil || !selected.Work.Until.Equal(claimTime) ||
		selected.CredentialDigest != digestCredential(in.Credential) || bytes.Contains((*commands)[14].Command, []byte(in.Credential)) ||
		(*commands)[15].CommandName != "commitTransaction" {
		t.Fatal("Runner reservation did not atomically publish safe task occupation, dispatch and work")
	}
	for _, index := range []int{11, 12, 13, 14, 15} {
		if (*commands)[index].Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatal("Runner reservation writes escaped the transaction")
		}
	}
	store, commands = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(runnerDispatchCollection, selected), ok)...)
	replay, err := store.ReserveRunnerDispatch(t.Context(), in)
	if err != nil || replay == nil || replay.Start || replay.Key != first.Key || (*commands)[6].CommandName != "commitTransaction" {
		t.Fatalf("reservation replay did not reuse the saved execution key: %+v (%v)", replay, err)
	}
	in.BindingVersion++
	store, commands = mockTaskStore(t, append(start[:8:8], ok)...)
	_, err = store.ReserveRunnerDispatch(t.Context(), in)
	assertClaimFault(t, err, "CONFLICT")
	if (*commands)[8].CommandName != "abortTransaction" {
		t.Fatal("a stale binding proceeded to task selection")
	}
	in.BindingVersion--
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	unknownReplies := append(replies[:15:15], unknown, ok)
	unknownReplies = append(unknownReplies,
		findTasksReply(credentialCollection, credentialAuthority{Actor: "agent", Project: claimProject.Project, Channel: "both"}),
		findTasksReply(agentCollection, bson.M{"name": "Worker"}),
		findTasksReply(grantCollection, bson.M{"scope": "write"}),
		findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject), LeaseClock: claimTime}),
		claimFenceReplies()[4], findTasksReply(runnerDispatchCollection), findTasksReply(receiptCollection), ok)
	store, commands = mockTaskStore(t, unknownReplies...)
	unconfirmed, err := store.ReserveRunnerDispatch(t.Context(), in)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed != nil || len(*commands) != len(unknownReplies) || (*commands)[16].CommandName != "abortTransaction" ||
		(*commands)[len(*commands)-1].CommandName != "abortTransaction" {
		t.Fatal("an unknown commit did not finish a read-only check of the unconfirmed dispatch")
	}
	for _, command := range (*commands)[17 : len(*commands)-1] {
		if command.CommandName != "find" {
			t.Fatalf("the receipt lookup issued a %s command", command.CommandName)
		}
	}
}

func runnerExecutionFixture() (storage.RunnerDispatchRef, runnerDispatch, storage.ActiveTaskLease, taskDocument) {
	lease, task := leaseFixture()
	ref := storage.RunnerDispatchRef{ProjectKey: claimProject, RequestID: "dispatch-1"}
	target := runnerFixtureBinding().Value
	row := runnerDispatch{ID: runnerRefID(ref), Agent: task.Value.Holder, CredentialDigest: digestCredential(lease.Credential),
		Fingerprint: digestCredential("request"), Generation: task.Value.Generation, Work: &runnerWork{Until: claimTime},
		Value: storage.Dispatch{TaskID: task.ID.Task, Attempt: int(task.Value.Attempt), Key: "d1_fixture", Target: &target, Status: "submitting"}}
	task.Runner = &runnerOccupation{Request: ref.RequestID, Attempt: task.Value.Attempt, Generation: task.Value.Generation}
	return ref, row, lease, task
}

func runnerAuthorizedReplies(row runnerDispatch) []bson.D {
	return append([]bson.D{findTasksReply(runnerDispatchCollection, row)}, claimFenceReplies()...)
}

func replaceDocument[T any](t *testing.T, command bson.Raw) T {
	t.Helper()
	var result T
	if err := bson.Unmarshal(mongoUpdateFields(t, command), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestMongoRunnerOutboxRelease_ConfirmsMajoritySnapshot_WhenCommitReplyIsLost(t *testing.T) {
	// given
	ref := storage.RunnerDispatchRef{ProjectKey: claimProject, RequestID: "release-request"}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the commit reply"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	store, commands := mockTaskStore(t, mongoWriteAccepted(), unknown, mongoWriteAccepted(), findTasksReply(runnerDispatchCollection), mongoWriteAccepted())

	// when
	err := store.ReleaseRunnerDispatch(t.Context(), ref, "outbox_previous_worker")

	// then
	if err != nil || len(*commands) < 4 {
		t.Fatalf("committed release did not recover: %v", err)
	}
	read := (*commands)[3]
	if read.CommandName != "find" || read.Command.Lookup("readConcern", "level").StringValue() != "snapshot" ||
		read.Command.Lookup("autocommit").Type != 0 {
		t.Fatalf("release recovery used a transactional snapshot instead of a majority-committed read: %s", read.CommandName)
	}
	if len(*commands) != 4 {
		t.Fatalf("release recovery issued commands after its snapshot read: %d", len(*commands))
	}
}

func TestMongoRunnerOutboxRelease_RechecksSnapshot_WhenMajorityVisibilityLags(t *testing.T) {
	// given
	ref := storage.RunnerDispatchRef{ProjectKey: claimProject, RequestID: "release-request"}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the commit reply"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	stale := findTasksReply(runnerDispatchCollection, bson.M{"work": bson.M{"claim_digest": "still-visible"}})
	stale[1].Value = append(stale[1].Value.(bson.D), bson.E{Key: "atClusterTime", Value: bson.Timestamp{T: 123, I: 4}})
	store, commands := mockTaskStore(t, mongoWriteAccepted(), unknown, mongoWriteAccepted(),
		stale, findTasksReply(runnerDispatchCollection))

	// when
	err := store.ReleaseRunnerDispatch(t.Context(), ref, "outbox_previous_worker")

	// then
	if err != nil {
		t.Fatalf("release was not confirmed after the majority snapshot advanced: %v", err)
	}
	if len(*commands) != 5 || (*commands)[3].CommandName != "find" || (*commands)[4].CommandName != "find" ||
		(*commands)[4].Command.Lookup("readConcern", "atClusterTime").Type != 0 {
		t.Fatal("release retry must read a fresh snapshot without issuing another write")
	}
}

func TestMongoRunnerOutboxRejectsOldWorkerAndKeepsUnresolvedOccupation(t *testing.T) {
	ref, row, _, task := runnerExecutionFixture()
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(runnerAuthorizedReplies(row), findTasksReply(taskCollection, task), ok, ok)...)
	first, err := store.ClaimRunnerDispatch(t.Context(), runnerFixturePlatform, ref)
	if err != nil || first.ClaimID == "" || !first.CanAdvance {
		t.Fatalf("could not claim Runner outbox: %+v (%v)", first, err)
	}
	claimed := replaceDocument[runnerDispatch](t, (*commands)[7].Command)
	if claimed.Work == nil || claimed.Work.ClaimDigest != digestCredential(first.ClaimID) ||
		!claimed.Work.Until.Equal(claimTime.Add(runnerOutboxLease)) || bytes.Contains((*commands)[7].Command, []byte(first.ClaimID)) {
		t.Fatal("outbox claim was not sealed with the primary deadline")
	}
	store, commands = mockTaskStore(t, append(runnerAuthorizedReplies(claimed), ok)...)
	duplicate, err := store.ClaimRunnerDispatch(t.Context(), runnerFixturePlatform, ref)
	if err != nil || duplicate.ClaimID != "" || !duplicate.Dispatch.Reconciling || (*commands)[6].CommandName != "commitTransaction" {
		t.Fatalf("an overlapping worker could steal Runner work: %+v (%v)", duplicate, err)
	}
	store, _ = mockTaskStore(t, append(runnerAuthorizedReplies(claimed), ok)...)
	canStart, err := store.MayStartRunnerDispatch(t.Context(), runnerFixturePlatform, ref, "outbox_stale")
	if err != nil || canStart {
		t.Fatalf("a stale worker could start a Runner: %v (%v)", canStart, err)
	}
	store, _ = mockTaskStore(t, append(runnerAuthorizedReplies(claimed), findTasksReply(runnerBindingCollection, runnerFixtureBinding()),
		findTasksReply(taskCollection, task), ok)...)
	canStart, err = store.MayStartRunnerDispatch(t.Context(), runnerFixturePlatform, ref, first.ClaimID)
	if err != nil || !canStart {
		t.Fatalf("active worker could not confirm start authority: %v (%v)", canStart, err)
	}
	store, commands = mockTaskStore(t, append(runnerAuthorizedReplies(claimed), findTasksReply(taskCollection, task), ok, ok)...)
	unknown, err := store.ObserveRunnerDispatch(t.Context(), ref, first.ClaimID, storage.RunnerObservation{Status: "unresolved"})
	updated := replaceDocument[runnerDispatch](t, (*commands)[7].Command)
	if err != nil || unknown.Status != "unresolved" || updated.Work == nil || updated.Value.ReleasePending ||
		(*commands)[7].Command.Lookup("update").StringValue() != runnerDispatchCollection {
		t.Fatalf("unknown execution did not retain its outbox and task occupation: %+v (%v)", unknown, err)
	}
}
