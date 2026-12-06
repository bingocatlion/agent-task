// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestMongoRecoveryRotatesLeaseAndReplaysOnce tests a ticket through issue, consume and replay.
func TestMongoRecoveryRotatesLeaseAndReplaysOnce(t *testing.T) {
	lease, row := leaseFixture()
	ok := mongoWriteAccepted()
	epoch := findTasksReply(grantCollection, bson.M{"credential_epoch": int64(3)})
	store, writes := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, row), epoch, ok, ok)...)
	ticket, err := store.PrepareResume(t.Context(), lease.TaskAccess, lease.LeaseGeneration)
	if err != nil || ticket.Token == "" || !ticket.ExpiresAt.Equal(*row.Value.LeaseUntil) {
		t.Fatalf("expected a recovery ticket bounded by the lease: %v", err)
	}
	updates, err := (*writes)[7].Command.Lookup("updates").Array().Values()
	if err != nil || len(updates) != 1 || bytes.Contains((*writes)[7].Command, []byte(ticket.Token)) {
		t.Fatal("expected a single update containing only the ticket digest")
	}
	var saved taskRecovery
	if err := bson.Unmarshal(updates[0].Document().Lookup("u", "$set", "recovery").Document(), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Digest != digestCredential(ticket.Token) || saved.GrantEpoch != 3 || saved.Generation != lease.LeaseGeneration {
		t.Fatal("ticket is not bound to the original lease and grant")
	}
	row.Recovery = &saved
	store, writes = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, row), epoch,
		ok, ok, ok, ok, ok)...)
	out, err := store.Resume(t.Context(), lease.TaskAccess, ticket.Token)
	if err != nil || out == nil || out.Token == lease.ClaimToken || out.Token == "" || out.LeaseGeneration != lease.LeaseGeneration+1 ||
		out.Attempt != row.Value.Attempt || out.Version != row.Value.Version+1 {
		t.Fatalf("recovery did not rotate one generation: %v", err)
	}
	if len(*writes) != 12 || bytes.Contains((*writes)[7].Command, []byte(out.Token)) || bytes.Contains((*writes)[7].Command, []byte(ticket.Token)) {
		t.Fatal("recovery persisted a credential or used an unexpected transaction")
	}
	updated, err := (*writes)[7].Command.Lookup("updates").Array().Values()
	if err != nil || len(updated) != 1 {
		t.Fatal("expected one task mutation")
	}
	var consumed taskRecovery
	if err := bson.Unmarshal(updated[0].Document().Lookup("u", "$set", "recovery").Document(), &consumed); err != nil ||
		consumed.Result == nil || consumed.Result.Token != "" {
		t.Fatalf("expected a redacted recovery receipt: %v", err)
	}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "injected unknown commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	rejected := append(claimFenceReplies(), findTasksReply(taskCollection, row), epoch, ok, ok, ok, ok, unknown)
	readback := append(workerReceiptAuthorityReplies(), findTasksReply(taskCollection, row), ok)
	store, writes = mockTaskStore(t, append(append(rejected, ok), readback...)...)
	lost, err := store.Resume(t.Context(), lease.TaskAccess, ticket.Token)
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	assertReadOnlyWorkerReceiptLookup(t, *writes, len(rejected))
	if lost != nil {
		t.Fatal("returned an unconfirmed rotated lease")
	}
	row.Recovery = &consumed
	row.Value.Generation, row.Value.Version, row.Value.LeaseUntil = out.LeaseGeneration, out.Version, &out.LeaseUntil
	row.ClaimDigest = digestCredential(out.Token)
	store, writes = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, row), epoch, ok)...)
	replayed, err := store.Resume(t.Context(), lease.TaskAccess, ticket.Token)
	if err != nil || replayed == nil || replayed.Token != out.Token || replayed.LeaseGeneration != out.LeaseGeneration ||
		len(*writes) != 8 || (*writes)[7].CommandName != "commitTransaction" {
		t.Fatalf("recovery replay changed state or returned the wrong lease: %v", err)
	}
	changedGrant := findTasksReply(grantCollection, bson.M{"credential_epoch": int64(4)})
	store, _ = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, row), changedGrant, ok)...)
	_, err = store.Resume(t.Context(), lease.TaskAccess, ticket.Token)
	assertClaimFault(t, err, "LEASE_LOST")

	row.Recovery.Expires = claimTime
	store, _ = mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, row), ok)...)
	_, err = store.Resume(t.Context(), lease.TaskAccess, ticket.Token)
	assertClaimFault(t, err, "LEASE_LOST")
}

// TestMongoRecoveryTicketCannotOutliveAgentCredential checks the tighter cutoff and backward-compatible epoch.
func TestMongoRecoveryTicketCannotOutliveAgentCredential(t *testing.T) {
	lease, row := leaseFixture()
	expires := claimTime.Add(5 * time.Second)
	replies := claimFenceReplies()
	replies[4] = findTasksReply(credentialCollection, bson.M{"expires_at": expires})
	ok := mongoWriteAccepted()
	store, _ := mockTaskStore(t, append(replies, findTasksReply(taskCollection, row), findTasksReply(grantCollection, bson.M{}), ok, ok)...)
	ticket, err := store.PrepareResume(t.Context(), lease.TaskAccess, lease.LeaseGeneration)
	if err != nil || !ticket.ExpiresAt.Equal(expires) {
		t.Fatalf("ticket did not respect the credential deadline: %v", err)
	}
}
