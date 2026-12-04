// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaIndependentReviewApprovesInspectedSubmission(t *testing.T) {
	_, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	submitted := submitForReview(t, store, project, task.ID, "first-submission")
	decision, err := store.Review(t.Context(), storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer},
		Verdict: "approve", Revision: submitted.SubmissionRevision, RequestID: "approve"})
	if err != nil || decision.Status != "done" || decision.Task == nil || decision.Revision != submitted.SubmissionRevision {
		t.Fatalf("unexpected review result: %+v %v", decision, err)
	}
}

func submitForReview(t *testing.T, store *TenantStore, project storage.ProjectKey, id, request string) storage.TaskHandoffResult {
	t.Helper()
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: id, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	out, err := store.Handoff(t.Context(), storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{
		ProjectKey: project, TaskID: id, Credential: testAgentBearer}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		RequestID: request, ToStatus: "review", Note: "Verification complete"})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestScyllaIndependentReviewChecksRoleRevisionAndReceipts(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	submitted := submitForReview(t, store, project, task.ID, "submit")
	if _, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
		ID: "reviewer", Name: "Reviewer", Scope: "read", Reviewer: true, Credential: testReviewerBearer}); err != nil {
		t.Fatal(err)
	}
	_, err := store.PutRuntimeProjectGrant(t.Context(), storage.RuntimeCredentialChange{Tenant: project.Tenant, Project: project.Project,
		AgentID: "agent", OwnerCredential: testOwnerBearer}, storage.AgentProjectGrant{Scope: "read", Reviewer: true, Enabled: true}, 1)
	if err != nil {
		t.Fatal(err)
	}
	in := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		Verdict: "approve", Revision: submitted.SubmissionRevision, RequestID: "approve"}
	_, err = store.Review(t.Context(), in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	in.Credential = testReviewerBearer
	in.Revision++
	_, err = store.Review(t.Context(), in)
	assertRuntimeFault(t, err, "CONFLICT")
	in.Revision = submitted.SubmissionRevision
	db.loseCASReply = true
	first, err := store.Review(t.Context(), in)
	if err != nil || first.Status != "done" || first.Task == nil || first.Task.Notes[len(first.Task.Notes)-1].Author != "reviewer" {
		t.Fatalf("authorized review did not reconcile: %+v %v", first, err)
	}
	peer := &TenantStore{db: db}
	replayed, err := peer.Review(t.Context(), in)
	if err != nil || !reflect.DeepEqual(first, replayed) {
		t.Fatalf("same review did not return the original outcome: %+v %v", replayed, err)
	}
	in.Note = "changed review"
	_, err = peer.Review(t.Context(), in)
	assertRuntimeFault(t, err, "CONFLICT")
}

const testReviewerBearer = "fixture-independent-reviewer"

func TestScyllaRejectReopensDownstreamAndReservesRework(t *testing.T) {
	db := newMemoryTenantBackend()
	store := &TenantStore{db: db}
	project := storage.ProjectKey{Tenant: "tenant", Project: "review-gate"}
	if err := store.BootstrapRuntimeOwner(t.Context(), project.Tenant, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateRuntimeProject(t.Context(), project, testOwnerBearer, "review"); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, bearer string }{{"agent", testAgentBearer}, {"other", secondWorkerBearer}} {
		if _, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
			ID: item.id, Name: item.id, Scope: "write", Credential: item.bearer}); err != nil {
			t.Fatal(err)
		}
	}
	batch := taskBatch(project, testOwnerBearer, "create")
	batch.Drafts = []storage.RuntimeTaskDraft{{Ref: "upstream", Title: "Upstream"},
		{Ref: "downstream", Title: "Downstream", DependsRefs: []string{"upstream"}},
		{Ref: "unrelated", Title: "Unrelated", Priority: 999}}
	rows, err := store.CreateRuntimeTasks(t.Context(), batch)
	if err != nil {
		t.Fatal(err)
	}
	submitted := submitForReview(t, store, project, rows[0].ID, "first")
	if _, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: rows[1].ID, Credential: secondWorkerBearer}); err != nil {
		t.Fatal(err)
	}
	reject := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: rows[0].ID, Credential: testOwnerBearer},
		Verdict: "reject", Note: "Add coverage", Revision: submitted.SubmissionRevision, RequestID: "reject"}
	first, err := store.Review(t.Context(), reject)
	if err != nil || first.Status != "todo" {
		t.Fatalf("reject failed: %+v %v", first, err)
	}
	child, err := store.ReadRuntimeTask(t.Context(), storage.TaskAccess{ProjectKey: project, TaskID: rows[1].ID, Credential: secondWorkerBearer})
	if err != nil || child.Status != "doing" || len(child.Dependencies) != 1 || child.Dependencies[0].Satisfied ||
		len(child.Notes) != 1 || child.Notes[0].Kind != "dependency_reopened" {
		t.Fatalf("downstream did not observe reopened dependency: %+v %v", child, err)
	}
	_, err = store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: rows[0].ID, Credential: secondWorkerBearer})
	assertRuntimeFault(t, err, "NOT_CLAIMABLE")
	rework, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer})
	if err != nil || rework == nil || rework.TaskID != rows[0].ID {
		t.Fatalf("reserved rework did not take queue priority: %+v %v", rework, err)
	}
	out, err := store.Handoff(t.Context(), storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{
		ProjectKey: project, TaskID: rework.TaskID, Credential: testAgentBearer}, ClaimToken: rework.Token, LeaseGeneration: rework.LeaseGeneration},
		ToStatus: "review", Note: "Coverage added", RequestID: "resubmit"})
	if err != nil || out.SubmissionRevision != 2 {
		t.Fatalf("resubmit: %+v %v", out, err)
	}
	stale := reject
	stale.RequestID, stale.Verdict = "stale-approve", "approve"
	_, err = store.Review(t.Context(), stale)
	assertRuntimeFault(t, err, "CONFLICT")
	replay, err := store.Review(t.Context(), reject)
	if err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatalf("original rejection did not replay: %+v %v", replay, err)
	}
}

func TestScyllaReworkReservationEndsForDisabledWorkerOrAtTimeout(t *testing.T) {
	for _, disable := range []bool{true, false} {
		name := "expires"
		if disable {
			name = "disabled"
		}
		t.Run(name, func(t *testing.T) {
			db, store, project, _ := runtimeFixture(t)
			task := createLeaseTask(t, store, project)
			if _, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
				ID: "standby", Name: "Standby", Scope: "write", Credential: secondWorkerBearer}); err != nil {
				t.Fatal(err)
			}
			submitted := submitForReview(t, store, project, task.ID, "first")
			db.leaseNow = time.Now().UTC().Truncate(time.Millisecond)
			in := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer},
				Verdict: "reject", Note: "Redo", RequestID: "reject", Revision: submitted.SubmissionRevision}
			if _, err := store.Review(t.Context(), in); err != nil {
				t.Fatal(err)
			}
			cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: secondWorkerBearer}
			_, err := store.Claim(t.Context(), cmd)
			assertRuntimeFault(t, err, "NOT_CLAIMABLE")
			if disable {
				if err := store.RevokeRuntimeAgent(t.Context(), project.Tenant, testOwnerBearer, "agent"); err != nil {
					t.Fatal(err)
				}
			} else {
				db.leaseNow = db.leaseNow.Add(storage.DefaultTaskPreference)
			}
			lease, err := store.Claim(t.Context(), cmd)
			if err != nil || lease == nil || lease.AgentID != "standby" {
				t.Fatalf("reservation did not end: %+v %v", lease, err)
			}
		})
	}
}

func TestScyllaReviewBatchKeepsSuccessfulItems(t *testing.T) {
	_, store, project, _ := runtimeFixture(t)
	in := taskBatch(project, testOwnerBearer, "two")
	in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: "extra", Title: "Extra"})
	rows, err := store.CreateRuntimeTasks(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	first := submitForReview(t, store, project, rows[0].ID, "first")
	second := submitForReview(t, store, project, rows[1].ID, "second")
	batch := storage.TaskReviewBatch{ProjectKey: project, Credential: testOwnerBearer, Items: []storage.TaskReviewItem{
		{TaskID: rows[0].ID, Verdict: "approve", Revision: first.SubmissionRevision, RequestID: "review-first"},
		{TaskID: rows[1].ID, Verdict: "approve", Revision: second.SubmissionRevision + 1, RequestID: "review-second"},
		{TaskID: rows[1].ID, Verdict: "reject", Note: "Test more", Revision: second.SubmissionRevision, RequestID: "reject-second"},
	}}
	results, err := store.ReviewBatch(t.Context(), batch)
	if err != nil || len(results) != 3 || results[0].Decision == nil || results[0].Decision.Status != "done" ||
		results[1].Error == nil || results[1].Error.Code != "CONFLICT" || results[2].Decision == nil || results[2].Decision.Status != "todo" {
		t.Fatalf("mixed batch lost a valid result: %+v %v", results, err)
	}
	replay, err := store.ReviewBatch(t.Context(), batch)
	if err != nil || !reflect.DeepEqual(replay, results) {
		t.Fatalf("review batch did not preserve per-item receipts: %+v %v", replay, err)
	}
}

func TestScyllaReviewPublishesWritebackIntentWithApprovedRevision(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	row := createLeaseTask(t, store, project)
	// Seed the source coordinates while the native plan importer is pending.
	row.Source, row.Change, row.Key = "openspec", "verify-pipeline", "status-check"
	_, err := runRuntimeMutation(t.Context(), store, project.Tenant, func(tx *runtimeMutation) (bool, error) {
		return true, tx.put(taskRecordKey(project.Project, row.ID), row)
	})
	if err != nil {
		t.Fatal(err)
	}
	submission := submitForReview(t, store, project, row.ID, "submit-open")
	req := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: row.ID, Credential: testOwnerBearer},
		Verdict: "approve", Revision: submission.SubmissionRevision, RequestID: "approve-open"}
	key := reviewWritebackKey(project.Project, row.Change, row.ID)
	peer := &TenantStore{db: db}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		snap, err := peer.Read(t.Context(), project.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := record[reviewWritebackIntent](t.Context(), snap, key); err != nil || found {
			t.Fatalf("staged approval queued writeback: %t %v", found, err)
		}
	}
	out, err := store.Review(t.Context(), req)
	if err != nil || out.Task == nil || out.Status != "done" || out.Task.SyncStatus != "pending" {
		t.Fatalf("approval did not mark source pending: %+v %v", out, err)
	}
	snap, err := peer.Read(t.Context(), project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	intent, found, err := record[reviewWritebackIntent](t.Context(), snap, key)
	if err != nil || !found || intent.TaskID != row.ID || intent.SpecKey != row.Key || intent.Revision != out.Revision || intent.Change != row.Change {
		t.Fatalf("wrong writeback coordinates: %+v %t %v", intent, found, err)
	}
}

func TestScyllaReworkReservationAcceptsAnotherCurrentCredential(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	if _, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
		ID: "standby", Name: "Standby", Scope: "write", Credential: secondWorkerBearer}); err != nil {
		t.Fatal(err)
	}
	issued, err := store.IssueRuntimeCredential(t.Context(), storage.RuntimeCredentialChange{Tenant: project.Tenant, Project: project.Project,
		AgentID: "agent", OwnerCredential: testOwnerBearer, NewCredential: secondaryBearer, Lifetime: time.Minute, Channel: storage.CredentialChannelBoth})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: secondaryBearer})
	if err != nil {
		t.Fatal(err)
	}
	out, err := store.Handoff(t.Context(), storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{
		ProjectKey: project, TaskID: task.ID, Credential: secondaryBearer}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		ToStatus: "review", Note: "Ready", RequestID: "handoff"})
	if err != nil {
		t.Fatal(err)
	}
	db.leaseNow = issued.Expires
	if _, err := store.Review(t.Context(), storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer},
		Verdict: "reject", Note: "Redo", Revision: out.SubmissionRevision, RequestID: "reject"}); err != nil {
		t.Fatal(err)
	}
	_, err = store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: secondWorkerBearer})
	assertRuntimeFault(t, err, "NOT_CLAIMABLE")
	lease, err = store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || lease == nil || lease.AgentID != "agent" {
		t.Fatalf("active replacement credential lost rework reservation: %+v %v", lease, err)
	}
}
