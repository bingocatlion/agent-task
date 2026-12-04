// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaHandoffSavesEvidenceAndReleasesLease(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	active := storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		LeaseGeneration: lease.LeaseGeneration, ClaimToken: lease.Token}
	ticket, err := store.PrepareResume(t.Context(), active.TaskAccess, active.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	peer := &TenantStore{db: db}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		row, err := peer.ReadRuntimeTask(t.Context(), active.TaskAccess)
		if err != nil || row.Status != "doing" || row.Checkpoint != nil || len(row.Notes) != 0 || row.LeaseUntil == nil {
			t.Fatalf("staged handoff changed the published task: %+v %v", row, err)
		}
	}
	db.loseCASReply = true
	result, err := store.Handoff(t.Context(), storage.TaskHandoff{ActiveTaskLease: active, ToStatus: "review", Note: "Build verified", RequestID: "handoff",
		Snapshot: &storage.TaskSnapshot{NextStep: "Review the build"}})
	if err != nil || result.Status != "review" || result.SubmissionRevision != 1 || result.Checkpoint == nil {
		t.Fatalf("handoff: %+v %v", result, err)
	}
	_, err = store.Heartbeat(t.Context(), storage.TaskHeartbeat{ActiveTaskLease: active})
	assertRuntimeFault(t, err, "LEASE_LOST")
	_, err = peer.Resume(t.Context(), active.TaskAccess, ticket.Token)
	assertRuntimeFault(t, err, "LEASE_LOST")
	snap, err := peer.Read(t.Context(), project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	submission, found, err := record[runtimeSubmission](t.Context(), snap, submissionKey(project.Project, task.ID))
	if err != nil || !found || submission.Revision != result.SubmissionRevision || submission.Actor != "agent" {
		t.Fatalf("handoff did not record review provenance: %+v %v", submission, err)
	}
	row, err := peer.ReadRuntimeTask(t.Context(), active.TaskAccess)
	if err != nil || row.Status != "review" || row.LeaseUntil != nil || row.Holder != "" || len(row.Notes) != 1 ||
		row.Notes[0].Body != "Build verified" || row.Checkpoint == nil {
		t.Fatalf("handoff did not atomically publish evidence and clear lease: %+v %v", row, err)
	}

}

func TestScyllaHandoffNextResumesAfterOnlyFirstCommit(t *testing.T) {
	db, first, project, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	original := createLeaseTask(t, first, project)
	more, err := first.CreateRuntimeTasks(t.Context(), taskBatch(project, testOwnerBearer, "next-task"))
	if err != nil || len(more) != 1 {
		t.Fatalf("next task: %+v %v", more, err)
	}
	lease, err := first.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: original.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	handoff := storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{
		ProjectKey: project, TaskID: original.ID, Credential: testAgentBearer}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		ToStatus: "review", Note: "Check integration", RequestID: "handoff-with-next", ClaimNext: true}
	// Let the handoff commit, then interrupt the separate continuation.
	db.beforeCAS = func() {
		db.beforeCAS = func() {
			db.beforeCAS = nil
			db.failBeforeCAS = true
		}
	}
	_, err = first.Handoff(t.Context(), handoff)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	row, err := peer.ReadRuntimeTask(t.Context(), handoff.TaskAccess)
	if err != nil || row.Status != "review" || row.Revision != 1 {
		t.Fatalf("continuation failure rolled back the handoff: %+v %v", row, err)
	}
	nextAccess := storage.TaskAccess{ProjectKey: project, TaskID: more[0].ID, Credential: testAgentBearer}
	nextRow, err := peer.ReadRuntimeTask(t.Context(), nextAccess)
	if err != nil || nextRow.Status != "todo" {
		t.Fatalf("unconfirmed continuation changed the next task: %+v %v", nextRow, err)
	}

	type handoffCall struct {
		out storage.TaskHandoffResult
		err error
	}
	results := make(chan handoffCall, 2)
	for _, store := range []*TenantStore{first, peer} {
		go func() {
			out, err := store.Handoff(t.Context(), handoff)
			results <- handoffCall{out, err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.out.Next == nil || a.out.Next.TaskID != nextAccess.TaskID ||
		a.out.Next.LeaseGeneration != 1 || !reflect.DeepEqual(a.out, b.out) {
		t.Fatalf("parallel continuations did not share one sealed receipt: %v %v", a.err, b.err)
	}
	page, err := peer.ReadRuntimeProjectEvents(t.Context(), project, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 5 || page.Items[3].Kind != "task_handoff" || page.Items[4].Kind != "task_claimed" {
		t.Fatalf("handoff retry duplicated events: %+v %v", page, err)
	}
	changed := handoff
	changed.Note = "Changed instructions"
	_, err = peer.Handoff(t.Context(), changed)
	assertRuntimeFault(t, err, "CONFLICT")

	db.leaseNow = a.out.Next.LeaseUntil.Add(leaseClockMargin)
	if count, err := first.Reap(t.Context(), project, 1); err != nil || count != 1 {
		t.Fatalf("expected continuation to expire: %d %v", count, err)
	}
	replayed, err := peer.Handoff(t.Context(), handoff)
	if err != nil || replayed.TaskID != original.ID || replayed.Next != nil || !replayed.NextLeaseLost {
		t.Fatalf("stale continuation was renewed: %+v %v", replayed, err)
	}
	nextRow, err = peer.ReadRuntimeTask(t.Context(), nextAccess)
	if err != nil || nextRow.Status != "todo" || nextRow.Attempt != 1 {
		t.Fatalf("handoff replay silently reclaimed expired work: %+v %v", nextRow, err)
	}
}

func TestScyllaHandoffChecksSnapshotAndQueuePermissions(t *testing.T) {
	_, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := json.Marshal([]storage.CredentialPermission{{Resource: "task", ResourceID: task.ID, Action: storage.CredentialTaskHandoff,
		Channel: storage.CredentialChannelMCP}})
	if err != nil {
		t.Fatal(err)
	}
	credential := storage.RuntimeCredentialChange{Tenant: project.Tenant, Project: project.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-handoff-only-credential", Lifetime: time.Hour, Channel: storage.CredentialChannelMCP, PermissionPolicy: string(policy)}
	if _, err := store.IssueRuntimeCredential(t.Context(), credential); err != nil {
		t.Fatal(err)
	}
	ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
	in := storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID,
		Credential: credential.NewCredential}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		ToStatus: "review", Note: "Scope test", RequestID: "handoff-scope"}
	in.Snapshot = &storage.TaskSnapshot{NextStep: "Next"}
	_, err = store.Handoff(ctx, in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	in.Snapshot, in.ClaimNext = nil, true
	_, err = store.Handoff(ctx, in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	in.ClaimNext = false
	out, err := store.Handoff(ctx, in)
	if err != nil || out.Status != "review" || out.Checkpoint != nil {
		t.Fatalf("exact handoff permission did not allow the specified action: %+v %v", out, err)
	}
}

func TestScyllaHandoffNextKeepsEmptyResultAfterQueueChanges(t *testing.T) {
	_, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	in := storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: project,
		TaskID: task.ID, Credential: testAgentBearer}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		ToStatus: "blocked", Note: "Waiting for environment", RequestID: "handoff-empty", ClaimNext: true}
	first, err := store.Handoff(t.Context(), in)
	if err != nil || first.Next != nil || first.NextLeaseLost {
		t.Fatalf("expected an empty continuation: %+v %v", first, err)
	}
	if _, err := store.CreateRuntimeTasks(t.Context(), taskBatch(project, testOwnerBearer, "newly-eligible")); err != nil {
		t.Fatal(err)
	}
	replayed, err := store.Handoff(t.Context(), in)
	if err != nil || !reflect.DeepEqual(first, replayed) {
		t.Fatalf("continuation drew a task on replay: %+v %v", replayed, err)
	}
}
