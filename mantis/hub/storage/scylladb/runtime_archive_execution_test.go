// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaArchiveExecutionPreservesLeaseAndSealedClaimAcrossLostResponse(t *testing.T) {
	// given
	db, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	task := createLeaseTask(t, source, key)
	db.loseCASReply = true
	lease, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID,
		RequestID: "claimed-once", Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("fixture lost original claim: %v", err)
	}
	ticket, err := source.PrepareResume(ctx, storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer}, lease.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	view, err := source.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// when
	projection, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || len(projection.Execution.Leases) != 1 || len(projection.Execution.ClaimReceipts) != 1 ||
		len(projection.Execution.RecoveryTickets) != 1 {
		t.Fatalf("execution projection incomplete: %v", err)
	}
	row, receipt, recovery := projection.Execution.Leases[0], projection.Execution.ClaimReceipts[0], projection.Execution.RecoveryTickets[0]
	if row.TaskID != lease.TaskID || row.Holder != lease.AgentID || row.Generation != lease.LeaseGeneration || !row.Expires.Equal(lease.LeaseUntil) ||
		receipt.RequestID != "claimed-once" || receipt.Project != key.Project || receipt.Kind != "claim-task" || recovery.TaskID != row.TaskID ||
		recovery.Generation != row.Generation || !recovery.Expires.Equal(ticket.ExpiresAt) || recovery.Result != nil {
		t.Fatal("claim or recovery coordinates changed")
	}
	cipher, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(testAgentBearer))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := cipher.Open(nil, nil, receipt.Receipt.Body, storage.ClaimReceiptCoordinates(key.Tenant, receipt.CommandKey))
	defer clear(raw)
	var replay storage.TaskLease
	if err != nil || json.Unmarshal(raw, &replay) != nil || replay.Token != lease.Token || replay.LeaseGeneration != lease.LeaseGeneration {
		t.Fatalf("original claim can no longer be authenticated: %v", err)
	}
	report, err := json.Marshal(projection)
	if err != nil || strings.Contains(string(report), lease.Token) || strings.Contains(string(report), row.Digest) ||
		strings.Contains(string(report), ticket.Token) || strings.Contains(string(report), recovery.Digest) {
		t.Fatalf("execution output disclosed a token or digest: %v", err)
	}
	restarted := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := restarted.RestoreTenantArchive(ctx, archive); err != nil {
		t.Fatal(err)
	}
	original, err := restarted.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID,
		RequestID: "claimed-once", Credential: testAgentBearer})
	if err != nil || original == nil || original.Token != lease.Token || original.Attempt != lease.Attempt ||
		original.LeaseGeneration != lease.LeaseGeneration {
		t.Fatalf("restored claim did not replay its original generation: %v", err)
	}
}

func TestScyllaArchiveExecutionPreservesPendingAndAcknowledgedWritebacks(t *testing.T) {
	// given
	_, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := checklistImport(t, key, "deploy", "- [ ] 1.1 Deploy\n", false)
	tasks, err := source.ImportRuntimePlan(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	submitted := submitForReview(t, source, key, tasks[0].ID, "submit")
	if _, err := source.Review(ctx, storage.TaskReview{
		TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: tasks[0].ID, Credential: testOwnerBearer},
		Revision:   submitted.SubmissionRevision, Verdict: "approve", RequestID: "approve",
	}); err != nil {
		t.Fatal(err)
	}
	access := storage.TaskWritebackAccess{ProjectKey: key, Change: in.Change, Credential: testOwnerBearer}
	pending, err := source.PendingWriteback(ctx, access)
	if err != nil || len(pending) != 1 {
		t.Fatalf("fixture writeback was not pending: %v", err)
	}
	archive := runtimeExecutionTestArchive(t, source, key)

	// when
	projected, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || len(projected.Execution.PendingWritebacks) != 1 || len(projected.Execution.Writebacks) != 0 {
		t.Fatalf("pending writeback lost: %v", err)
	}
	intent := projected.Execution.PendingWritebacks[0]
	if intent.TaskID != pending[0].TaskID || intent.Fingerprint != pending[0].Fingerprint || intent.Revision != pending[0].Revision {
		t.Fatal("pending writeback lost its source fingerprint or revision")
	}
	intentKey := reviewWritebackKey(key.Project, in.Change, intent.TaskID)
	wrongRevision := runtimeExecutionTestJSON(t, reviewWritebackIntent{TaskID: intent.TaskID, Change: in.Change, SpecKey: intent.SpecKey, Revision: intent.Revision + 1})
	for _, change := range []Mutation{
		{Key: intentKey, Delete: true},
		{Key: intentKey, Value: wrongRevision},
		{Key: checklistTaskKey(key.Project, in.Change, intent.SpecKey), Delete: true},
	} {
		assertRuntimeArchiveRejected(t, archive, key, change)
	}
	report := storage.TaskWritebackReport{TaskWritebackAccess: access, Tasks: pending,
		ConfirmationID: "confirmed-once", Outcome: "confirmed", FileSHA256: strings.Repeat("c", 64)}
	saved, err := source.RecordWriteback(ctx, report)
	if err != nil {
		t.Fatal(err)
	}
	projected, err = ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, source, key))
	if err != nil || len(projected.Execution.PendingWritebacks) != 0 || len(projected.Execution.Writebacks) != 1 {
		t.Fatalf("writeback confirmation did not supersede the pending item: %v", err)
	}
	receipt := projected.Execution.Writebacks[0]
	if receipt.ConfirmationID != report.ConfirmationID || !validNodeRef(receipt.Fingerprint) || receipt.Record.Receipt != saved {
		t.Fatal("idempotent writeback coordinates changed")
	}
	wrongFingerprint := runtimeWritebackReceipt{Fingerprint: strings.Repeat("f", 64), Record: receipt.Record}
	wrongAdapter := runtimeWritebackReceipt{Fingerprint: receipt.Fingerprint, Record: receipt.Record}
	wrongAdapter.Record.SQLiteFingerprint = true
	confirmedArchive := runtimeExecutionTestArchive(t, source, key)
	for _, corrupt := range []runtimeWritebackReceipt{wrongFingerprint, wrongAdapter} {
		assertRuntimeArchiveRejected(t, confirmedArchive, key,
			Mutation{Key: writebackReceiptKey(access, report.ConfirmationID), Value: runtimeExecutionTestJSON(t, corrupt)})
	}
	restarted := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := restarted.RestoreTenantArchive(ctx, confirmedArchive); err != nil {
		t.Fatal(err)
	}
	original, err := restarted.RecordWriteback(ctx, report)
	if err != nil || original != saved {
		t.Fatalf("restored writeback did not replay the original confirmation: %v", err)
	}
}

func runtimeExecutionTestArchive(t *testing.T, store *TenantStore, key storage.ProjectKey) TenantArchive {
	t.Helper()
	view, err := store.Read(t.Context(), key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return archive
}

func TestScyllaArchiveExecutionRetainsConsumedRecoveryWithoutClaimToken(t *testing.T) {
	// given
	_, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	task := createLeaseTask(t, source, key)
	lease, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("could not claim fixture task: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer}
	ticket, err := source.PrepareResume(ctx, access, lease.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := source.Resume(ctx, access, ticket.Token)
	if err != nil || resumed == nil {
		t.Fatalf("fixture lease recovery failed: %v", err)
	}

	// when
	projected, err := ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, source, key))

	// then
	if err != nil || len(projected.Execution.RecoveryTickets) != 1 || len(projected.Execution.Leases) != 1 {
		t.Fatalf("consumed recovery disappeared: %v", err)
	}
	recovery := projected.Execution.RecoveryTickets[0]
	if recovery.Result == nil || recovery.Result.Token != "" || recovery.Result.LeaseGeneration != resumed.LeaseGeneration ||
		projected.Execution.Leases[0].Generation != resumed.LeaseGeneration {
		t.Fatal("recovery result disclosed a token or lost its generation")
	}
}

func TestScyllaArchiveExecutionRejectsMissingLeaseAndForeignReceipt(t *testing.T) {
	// given
	_, source, key, other := runtimeFixture(t)
	ctx := t.Context()
	task := createLeaseTask(t, source, key)
	request := storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer, RequestID: "claim"}
	lease, err := source.Claim(ctx, request)
	if err != nil || lease == nil {
		t.Fatalf("could not claim fixture: %v", err)
	}
	view, err := source.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive := runtimeExecutionTestArchive(t, source, key)
	secretKey := storage.CommandKey{Project: key.Project, Principal: lease.AgentID, RequestID: request.RequestID, Kind: "claim-task"}
	receipt, present, err := view.Get(ctx, claimReceiptKey(secretKey))
	if err != nil || !present {
		t.Fatalf("fixture receipt missing: %t %v", present, err)
	}
	secretKey.Project = other.Project
	for _, test := range []struct {
		name   string
		change Mutation
	}{
		{"missing lease", Mutation{Key: leaseKey(key.Project, task.ID), Delete: true}},
		{"invalid claim digest", Mutation{Key: leaseKey(key.Project, task.ID), Value: []byte("\"corrupt\"")}},
		{"cross-project claim receipt", Mutation{Key: claimReceiptKey(secretKey), Value: receipt}},
		{"orphan active lease", Mutation{Key: leaseKey(other.Project, task.ID), Value: []byte("\"placeholder\"")}},
		{"missing project", Mutation{Key: leaseKey("absent-project", task.ID), Value: []byte("\"placeholder\"")}},
		{"receipt missing request ID", Mutation{Key: "receipt/claim-task/" + key.Project + "/" + lease.AgentID, Value: receipt}},
	} {
		t.Run(test.name, func(t *testing.T) {
			assertRuntimeArchiveRejected(t, archive, key, test.change)
		})
	}
}

func runtimeExecutionTestJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func assertRuntimeArchiveRejected(t *testing.T, archive TenantArchive, key storage.ProjectKey, change Mutation) {
	t.Helper()
	ctx := t.Context()
	dst := &TenantStore{db: newMemoryTenantBackend()}
	base, err := dst.RestoreTenantArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{change}); err != nil {
		t.Fatal(err)
	}
	_, err = ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, dst, key))
	if !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("inconsistent execution record survived: %v", err)
	}
}
