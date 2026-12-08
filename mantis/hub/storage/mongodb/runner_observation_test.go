// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRunnerOutcome_ConfirmsFreshMajoritySnapshot_WhenCommitReplyIsLost(t *testing.T) {
	// given
	ref, row, _, task := runnerExecutionFixture()
	const claim = "outbox_current"
	row.Value.Status, row.Value.RunID = "running", "run-a"
	row.Work = &runnerWork{ClaimDigest: digestCredential(claim), Until: claimTime.Add(runnerOutboxLease)}
	in := storage.RunnerObservation{Status: "succeeded", RunID: row.Value.RunID, Evidence: "Verified output"}
	settled := row
	settled.Work, settled.Value.Status = nil, in.Status
	settled.ResultDigest = digestCredential(in.Evidence)
	ok := mongoWriteAccepted()
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "lost commit reply"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	first := findTasksReply(runnerDispatchCollection, row)
	first[1].Value = append(first[1].Value.(bson.D), bson.E{Key: "atClusterTime", Value: bson.Timestamp{T: 123, I: 4}})
	prefix := runnerAuthorizedReplies(row)
	store, commands := mockTaskStore(t, append(prefix[:6:6], findTasksReply(taskCollection, task), ok, ok, ok, ok,
		unknown, ok, first, findTasksReply(runnerDispatchCollection, settled), ok)...)

	// when
	out, err := store.ObserveRunnerDispatch(t.Context(), ref, claim, in)

	// then
	if err != nil || out.Status != in.Status || out.RunID != in.RunID {
		t.Fatalf("the terminal receipt was not recovered after the majority snapshot advanced: %+v (%v)", out, err)
	}
	if len(*commands) != 15 || (*commands)[11].CommandName != "commitTransaction" {
		t.Fatalf("expected one original commit and two recovery reads, got %d commands", len(*commands))
	}
	for _, command := range (*commands)[13:] {
		level, _ := command.Command.Lookup("readConcern", "level").StringValueOK()
		if command.CommandName != "find" || level != "snapshot" || command.Command.Lookup("autocommit").Type != 0 ||
			command.Command.Lookup("readConcern", "atClusterTime").Type != 0 {
			t.Fatalf("each recovery read must start a fresh majority snapshot, got %s", command.CommandName)
		}
	}
}

func TestMongoRunnerOutcome_ReadsOnlyExistingReceipt_WhenTenantIsFrozen(t *testing.T) {
	ref, row, _, _ := runnerExecutionFixture()
	in := storage.RunnerObservation{Status: "succeeded", RunID: "run-a", Evidence: "Verified output"}
	row.Value.Status, row.Value.RunID = in.Status, in.RunID
	row.Work, row.ResultDigest = nil, digestCredential(in.Evidence)
	id := tenantWriteLane(keyForProject(ref.ProjectKey))
	denied := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}, {Key: "nModified", Value: 0}}
	freeze := findTasksReply(tenantWriteCollection, mongoWriteLane{ID: id, Phase: tenantWriteFrozen, Epoch: 2, Operation: "freeze-runner", Revision: 1})
	for _, tc := range []struct {
		name  string
		reply bson.D
		found bool
	}{
		{name: "original terminal receipt", reply: findTasksReply(runnerDispatchCollection, row), found: true},
		{name: "no committed receipt", reply: findTasksReply(runnerDispatchCollection)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, commands := mockTaskStore(t, denied, freeze, mongoWriteAccepted(), tc.reply)
			store.writeAdmission = true
			out, err := store.ObserveRunnerDispatch(t.Context(), ref, "outbox_previous", in)
			if tc.found {
				if err != nil || out.Status != in.Status || out.RunID != in.RunID {
					t.Fatalf("frozen tenant could not return the original receipt: %+v (%v)", out, err)
				}
			} else {
				assertClaimFault(t, err, "STORAGE_FROZEN")
			}
			if len(*commands) != 4 || (*commands)[2].CommandName != "abortTransaction" || (*commands)[3].CommandName != "find" ||
				(*commands)[3].Command.Lookup("autocommit").Type != 0 {
				t.Fatal("frozen tenant must use a single read-only snapshot after rejecting the write")
			}
		})
	}
}

func TestMongoRunnerVerifiedSuccessPublishesOnlyTheMatchingAttempt(t *testing.T) {
	ref, row, _, task := runnerExecutionFixture()
	ok := mongoWriteAccepted()
	const claim = "outbox_current"
	row.Value.Status, row.Value.RunID = "running", "run-a"
	row.Work = &runnerWork{ClaimDigest: digestCredential(claim), Until: claimTime.Add(runnerOutboxLease)}
	in := storage.RunnerObservation{Status: "succeeded", RunID: row.Value.RunID, Evidence: "Verified output"}
	prefix := runnerAuthorizedReplies(row)
	store, commands := mockTaskStore(t, append(prefix[:6:6], findTasksReply(taskCollection, task), ok, ok, ok, ok, ok)...)
	out, err := store.ObserveRunnerDispatch(t.Context(), ref, claim, in)
	if err != nil || out.Status != "succeeded" || out.ReleasePending {
		t.Fatalf("verified Runner result did not settle: %+v (%v)", out, err)
	}
	write := mongoUpdateFields(t, (*commands)[9].Command)
	rowDocument := write.Lookup("$set", "value").Document()
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[8].Command)
	settled := replaceDocument[runnerDispatch](t, (*commands)[10].Command)
	if rowDocument.Lookup("status").StringValue() != "review" || rowDocument.Lookup("revision").AsInt64() != task.Value.Revision+1 ||
		write.Lookup("$set", "submission", "credential_digest").StringValue() != row.CredentialDigest ||
		write.Lookup("$unset", "runner_occupation").Type == 0 || event.Value.Kind != "task_handoff" ||
		event.Value.TaskID != task.ID.Task || settled.Work != nil || settled.Evidence != in.Evidence ||
		(*commands)[11].CommandName != "commitTransaction" {
		t.Fatal("verified result did not simultaneously publish review provenance, clear occupancy, and close outbox work")
	}
	store, commands = mockTaskStore(t, append(runnerAuthorizedReplies(settled), ok)...)
	replay, err := store.ObserveRunnerDispatch(t.Context(), ref, "outbox_previous", in)
	if err != nil || replay.Status != out.Status || (*commands)[6].CommandName != "commitTransaction" {
		t.Fatalf("terminal replay added another outcome: %+v (%v)", replay, err)
	}
	other := in
	other.RunID = "run-other"
	store, commands = mockTaskStore(t, append(prefix[:6:6], ok)...)
	_, err = store.ObserveRunnerDispatch(t.Context(), ref, claim, other)
	assertClaimFault(t, err, "CONFLICT")
	if (*commands)[6].CommandName != "abortTransaction" {
		t.Fatal("a different upstream execution could publish a result")
	}
	other = in
	other.Evidence = "Another output for the same run"
	store, commands = mockTaskStore(t, append(runnerAuthorizedReplies(settled), ok)...)
	_, err = store.ObserveRunnerDispatch(t.Context(), ref, claim, other)
	assertClaimFault(t, err, "CONFLICT")
	if (*commands)[6].CommandName != "abortTransaction" {
		t.Fatal("changed terminal evidence did not abort")
	}
}

func TestMongoRunnerLateResultKeepsOccupationUntilVerifiedOwnerRelease(t *testing.T) {
	ref, row, _, task := runnerExecutionFixture()
	ok := mongoWriteAccepted()
	const claim = "outbox_current"
	row.Value.Status, row.Value.RunID = "running", "run-a"
	row.Work = &runnerWork{ClaimDigest: digestCredential(claim), Until: claimTime.Add(runnerOutboxLease)}
	in := storage.RunnerObservation{Status: "failed", RunID: row.Value.RunID, Evidence: "Late verified evidence"}
	store, commands := mockTaskStore(t, findTasksReply(runnerDispatchCollection, row), reflectMongoValue(nil), claimFenceReplies()[3],
		findTasksReply(taskCollection, task), ok, ok, ok, ok, ok)
	out, err := store.ObserveRunnerDispatch(t.Context(), ref, claim, in)
	if err != nil || out.Status != "failed" || !out.ReleasePending {
		t.Fatalf("late Runner result did not preserve current occupancy: %+v (%v)", out, err)
	}
	updated := mongoUpdateFields(t, (*commands)[6].Command).Lookup("$set").Document()
	recorded := replaceDocument[runnerDispatch](t, (*commands)[7].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[5].Command)
	if updated.Lookup("value", "status").StringValue() != "doing" || updated.Lookup("runner_occupation", "request").StringValue() != ref.RequestID ||
		event.Value.Kind != "dispatch_stale_result" || recorded.Work != nil || !recorded.Value.ReleasePending {
		t.Fatal("late evidence changed the task lease or left executable outbox work")
	}
	verified := out
	verified.Key = "d1_wrong"
	start := append(ownerReviewFence(), findTasksReply(runnerDispatchCollection, recorded))
	store, commands = mockTaskStore(t, append(start[:4:4], ok)...)
	_, err = store.ApplySettledRunnerControl(t.Context(), ref, "fixture-owner", "release", verified)
	assertClaimFault(t, err, "CONFLICT")
	if (*commands)[4].CommandName != "abortTransaction" {
		t.Fatal("unmatched platform verification reached task release")
	}
	store, commands = mockTaskStore(t, append(start[:4:4], findTasksReply(taskCollection, task), ok, ok, ok, ok, ok)...)
	released, err := store.ApplySettledRunnerControl(t.Context(), ref, "fixture-owner", "release", out)
	if err != nil || released.ReleasePending {
		t.Fatalf("verified Owner release failed: %+v (%v)", released, err)
	}
	fields := mongoUpdateFields(t, (*commands)[5].Command)
	if fields.Lookup("$unset", "runner_occupation").Type == 0 || fields.Lookup("$set", "value", "status").StringValue() != "blocked" ||
		!fields.Lookup("$set", "runner_retry_required").Boolean() {
		t.Fatal("verified release bypassed the separate retry control")
	}
}

func TestMongoRunnerOccupationFencesClaimReapAndManualRelease(t *testing.T) {
	ref, _, lease, task := runnerExecutionFixture()
	ok := mongoWriteAccepted()
	expired := claimTime.Add(-runnerOutboxLease)
	task.Value.LeaseUntil = &expired
	store, commands := mockTaskStore(t, claimFenceReplies()[3], findTasksReply(taskCollection), ok)
	count, err := store.Reap(t.Context(), ref.ProjectKey, 1)
	if err != nil || count != 0 || (*commands)[1].Command.Lookup("filter", "runner_occupation", "$exists").Boolean() ||
		(*commands)[2].CommandName != "commitTransaction" {
		t.Fatalf("reaper did not exclude unresolved Runner work: %d (%v)", count, err)
	}
	store, commands = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection), findTasksReply(taskCollection, task), ok)...)
	claimed, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: ref.ProjectKey, TaskID: task.ID.Task, Credential: lease.Credential})
	assertClaimFault(t, err, "NOT_CLAIMABLE")
	if claimed != nil || (*commands)[7].CommandName != "abortTransaction" {
		t.Fatal("ordinary claim could take occupied Runner work")
	}
	release := storage.RuntimeTaskRelease{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: ref.ProjectKey,
		TaskID: task.ID.Task, Credential: "fixture-owner"}, LeaseGeneration: task.Value.Generation},
		ExpectedVersion: task.Value.Version, RequestID: "release-occupied", InputSHA256: strings.Repeat("a", 64), Reason: "Owner inspected lease"}
	store, commands = mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, task), ok)...)
	_, err = store.ReleaseRuntimeTask(t.Context(), release)
	assertClaimFault(t, err, "NOT_CLAIMABLE")
	if (*commands)[5].CommandName != "abortTransaction" {
		t.Fatal("Owner force release bypassed verified Runner reconciliation")
	}
}

func TestMongoRunnerCancelIntentFencesNewStarts(t *testing.T) {
	ref, row, _, _ := runnerExecutionFixture()
	ok := mongoWriteAccepted()
	const claim = "outbox_current"
	row.Work = &runnerWork{ClaimDigest: digestCredential(claim), Until: claimTime.Add(runnerOutboxLease)}
	store, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(runnerDispatchCollection, row), ok, ok, ok, ok)...)
	out, err := store.BeginRunnerControl(t.Context(), ref, "fixture-owner", runnerFixturePlatform, true)
	if err != nil || !out.CancelRequested {
		t.Fatalf("cancel request did not persist: %+v (%v)", out, err)
	}
	cancelled := replaceDocument[runnerDispatch](t, (*commands)[4].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[6].Command)
	if !cancelled.Value.CancelRequested || event.Value.Kind != "dispatch_cancel_requested" {
		t.Fatal("cancel intent and its audit event were not saved")
	}
	store, commands = mockTaskStore(t, append(runnerAuthorizedReplies(cancelled), ok)...)
	allowed, err := store.MayStartRunnerDispatch(t.Context(), runnerFixturePlatform, ref, claim)
	if err != nil || allowed || (*commands)[6].CommandName != "commitTransaction" {
		t.Fatalf("queued cancellation allowed execution creation: %v (%v)", allowed, err)
	}
}

func TestMongoRunnerRetryRequiresSettledMatchingAttempt(t *testing.T) {
	ref, row, _, task := runnerExecutionFixture()
	ok := mongoWriteAccepted()
	row.Value.Status, row.Value.RunID, row.Work = "failed", "run-a", nil
	task.Value.Status, task.Value.Holder, task.Value.LeaseUntil = "blocked", "", nil
	task.Runner, task.ClaimDigest, task.RunnerRetry = nil, "", true
	prefix := append(ownerReviewFence(), findTasksReply(runnerDispatchCollection, row), findTasksReply(taskCollection, task))
	store, commands := mockTaskStore(t, append(prefix[:5:5], ok, ok, ok, ok)...)
	if _, err := store.ApplySettledRunnerControl(t.Context(), ref, "fixture-owner", "retry", row.Value); err != nil {
		t.Fatal(err)
	}
	update := mongoUpdateFields(t, (*commands)[5].Command)
	if update.Lookup("$set", "value", "status").StringValue() != "todo" || update.Lookup("$unset", "runner_retry_required").Type == 0 {
		t.Fatal("verified retry did not restore queue eligibility")
	}
	task.Value.Generation++
	store, commands = mockTaskStore(t, append(prefix[:4:4], findTasksReply(taskCollection, task), ok)...)
	_, err := store.ApplySettledRunnerControl(t.Context(), ref, "fixture-owner", "retry", row.Value)
	assertClaimFault(t, err, "CONFLICT")
	if (*commands)[5].CommandName != "abortTransaction" {
		t.Fatal("retry could change a newer lease generation")
	}
}
