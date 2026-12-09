// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaArchiveHistoryPreservesOriginalCommandResponsesAndSnapshots(t *testing.T) {
	// given
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	create := taskBatch(key, testAgentBearer, "create-original")
	create.Drafts = append(create.Drafts, storage.RuntimeTaskDraft{Ref: "after", Title: "Verify", DependsRefs: []string{"task"}})
	db.loseCASReply = true
	created, err := source.CreateRuntimeTasks(ctx, create)
	if err != nil || len(created) != 2 {
		t.Fatalf("could not confirm task creation: %v", err)
	}
	task := created[0]
	claim, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || claim == nil {
		t.Fatalf("could not claim fixture task: %v", err)
	}
	lease := storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer},
		ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration}
	checkpoint := storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease,
		Snapshot: storage.TaskSnapshot{NextStep: "Retest", Summary: "Initial progress"}, RequestID: "checkpoint", InputSHA256: strings.Repeat("b", 64)}
	first, err := source.SaveRuntimeTaskCheckpoint(ctx, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	handoff := storage.TaskHandoff{ActiveTaskLease: lease, RequestID: "handoff", ToStatus: "review", Note: "Ready",
		Snapshot: &storage.TaskSnapshot{NextStep: "Review", Summary: "Handoff progress"}}
	submitted, err := source.Handoff(ctx, handoff)
	if err != nil {
		t.Fatal(err)
	}
	review := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testOwnerBearer},
		RequestID: "review", Revision: submitted.SubmissionRevision, Verdict: "approve"}
	reviewed, err := source.Review(ctx, review)
	if err != nil {
		t.Fatal(err)
	}
	archive := runtimeExecutionTestArchive(t, source, key)

	// when
	projected, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || len(projected.History.CommandReceipts) != 4 || len(projected.History.Checkpoints) != 2 || len(projected.History.Submissions) != 1 {
		t.Fatalf("archive lost command history or checkpoint data: %v", err)
	}
	results := make(map[string][]byte)
	for _, receipt := range projected.History.CommandReceipts {
		if receipt.Project != key.Project || !validNodeRef(receipt.Fingerprint) {
			t.Fatal("archive changed original request coordinates")
		}
		results[receipt.RequestID] = receipt.Response
	}
	for id, original := range map[string]any{create.RequestID: created, checkpoint.RequestID: first, handoff.RequestID: submitted, review.RequestID: reviewed} {
		raw, err := json.Marshal(original)
		if err != nil || string(raw) != string(results[id]) {
			t.Fatalf("command %s lost its original result: %v", id, err)
		}
	}
	if projected.History.Checkpoints[0].Checkpoint.Version != 1 || projected.History.Checkpoints[1].Checkpoint.Version != 2 ||
		projected.History.Submissions[0].Author != "agent" || projected.History.Submissions[0].Revision != submitted.SubmissionRevision {
		t.Fatal("checkpoint history or submission authorship changed")
	}
	dst := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := dst.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	replayed, err := dst.CreateRuntimeTasks(ctx, create)
	if err != nil || !reflect.DeepEqual(replayed, created) {
		t.Fatalf("restored batch did not return original tasks: %v", err)
	}
	again, err := dst.Review(ctx, review)
	if err != nil || !reflect.DeepEqual(again, reviewed) {
		t.Fatalf("restored review did not replay: %v", err)
	}
	saved, err := dst.SaveRuntimeTaskCheckpoint(ctx, checkpoint)
	if err != nil || !reflect.DeepEqual(saved, first) {
		t.Fatalf("restored checkpoint command did not replay: %v", err)
	}
	moved, err := dst.Handoff(ctx, handoff)
	if err != nil || !reflect.DeepEqual(moved, submitted) {
		t.Fatalf("restored handoff did not replay: %v", err)
	}
}

func TestScyllaArchiveHistoryRejectsIncompleteOrMismatchedCommandHistory(t *testing.T) {
	// given
	_, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	create := taskBatch(key, testAgentBearer, "create-history")
	create.Drafts = append(create.Drafts, storage.RuntimeTaskDraft{Ref: "second", Title: "Second task"})
	tasks, err := source.CreateRuntimeTasks(ctx, create)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: tasks[0].ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("could not claim: %v", err)
	}
	in := storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: tasks[0].ID,
		Credential: testAgentBearer}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		RequestID: "handoff-history", ToStatus: "review", Note: "Ready",
		Snapshot: &storage.TaskSnapshot{NextStep: "Review"}}
	handoff, err := source.Handoff(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	archive := runtimeExecutionTestArchive(t, source, key)
	createKey := "receipt/create-task/" + key.Project + "/agent/" + create.RequestID
	checkpoint := *handoff.Checkpoint
	invalidSnapshot := checkpoint
	invalidSnapshot.Snapshot.NextStep = ""
	inconsistentSnapshot := checkpoint
	inconsistentSnapshot.Snapshot.NextStep = "Different history"
	handoff.Next = &storage.TaskLease{TaskID: tasks[0].ID}
	wrongCredential := runtimeSubmission{Actor: "agent", CredentialKey: credentialKey(testOwnerBearer), Revision: handoff.SubmissionRevision}
	for _, test := range []struct {
		name   string
		change Mutation
	}{
		{"missing batch response", Mutation{Key: createKey + "/0", Delete: true}},
		{"orphan batch response", Mutation{Key: createKey, Delete: true}},
		{"extra batch response", Mutation{Key: createKey + "/2", Value: runtimeExecutionTestJSON(t, tasks[0])}},
		{"missing checkpoint version", Mutation{Key: checkpointKey(key.Project, tasks[0].ID, 1), Delete: true}},
		{"checkpoint version differs from stored coordinates", Mutation{Key: checkpointKey(key.Project, tasks[0].ID, 2), Value: runtimeExecutionTestJSON(t, checkpoint)}},
		{"checkpoint has no next step", Mutation{Key: checkpointKey(key.Project, tasks[0].ID, 1), Value: runtimeExecutionTestJSON(t, invalidSnapshot)}},
		{"latest checkpoint disagrees with task", Mutation{Key: checkpointKey(key.Project, tasks[0].ID, 1), Value: runtimeExecutionTestJSON(t, inconsistentSnapshot)}},
		{"batch exceeds source limit", Mutation{Key: createKey, Value: runtimeExecutionTestJSON(t, taskReceipt{Count: storage.MaxTaskBatch + 1, ContentDigest: strings.Repeat("a", 64)})}},
		{"missing submission", Mutation{Key: submissionKey(key.Project, tasks[0].ID), Delete: true}},
		{"submission from different credential", Mutation{Key: submissionKey(key.Project, tasks[0].ID), Value: runtimeExecutionTestJSON(t, wrongCredential)}},
		{"plaintext continuation", Mutation{Key: handoffKey(in, "agent"), Value: runtimeExecutionTestJSON(t, runtimeHandoffReceipt{Fingerprint: strings.Repeat("a", 64), Result: handoff})}},
	} {
		t.Run(test.name, func(t *testing.T) {
			assertRuntimeArchiveRejected(t, archive, key, test.change)
		})
	}
}

func TestScyllaArchivePreservesBothSingleTaskReceiptLayouts(t *testing.T) {
	for _, layout := range []string{"inline", "split"} {
		t.Run(layout, func(t *testing.T) {
			_, store, key, _ := runtimeFixture(t)
			ctx := t.Context()
			input := taskBatch(key, testAgentBearer, "single-history")
			first, err := store.CreateRuntimeTasks(ctx, input)
			if err != nil || len(first) != 1 {
				t.Fatalf("could not create task: %v", err)
			}
			view, err := store.Read(ctx, key.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			receiptKey := taskCreationReceiptKey(input, "agent")
			receipt, found, err := record[taskReceipt](ctx, view, receiptKey)
			if err != nil || !found || receipt.Single == nil || !reflect.DeepEqual(*receipt.Single, first[0]) {
				t.Fatalf("the receipt did not contain the original task: %v", err)
			}
			if _, found, err := view.Get(ctx, receiptKey+"/0"); err != nil || found {
				t.Fatalf("the inline receipt unexpectedly had a fragment: %v", err)
			}
			if layout == "split" {
				receipt.Single = nil
				if _, err := view.Apply(ctx, []Mutation{
					{Key: receiptKey, Value: runtimeExecutionTestJSON(t, receipt)},
					{Key: receiptKey + "/0", Value: runtimeExecutionTestJSON(t, first[0])},
				}); err != nil {
					t.Fatal(err)
				}
			}
			lease, err := store.Claim(ctx, storage.TaskClaimCommand{
				ProjectKey: key, TaskID: first[0].ID, Credential: testAgentBearer,
			})
			if err != nil || lease == nil {
				t.Fatalf("could not advance the task: %v", err)
			}
			archive := runtimeExecutionTestArchive(t, store, key)
			projected, err := ProjectRuntimeArchive(ctx, archive)
			if err != nil || len(projected.History.CommandReceipts) != 1 {
				t.Fatalf("archive did not preserve the receipt: %v", err)
			}
			if got := projected.History.CommandReceipts[0].Response; string(got) != string(runtimeExecutionTestJSON(t, first)) {
				t.Fatal("archive changed the original task response")
			}
			dst := &TenantStore{db: newMemoryTenantBackend()}
			if _, err := dst.RestoreTenantArchive(ctx, archive); err != nil {
				t.Fatal(err)
			}
			replayed, err := dst.CreateRuntimeTasks(ctx, input)
			if err != nil || !reflect.DeepEqual(replayed, first) {
				t.Fatalf("restored request did not return the original task: %v", err)
			}
		})
	}
}
