// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

// TestScyllaReapConfirmsOnlyPublishedBatch verifies a lost reply does not consume another batch.
func TestScyllaReapConfirmsOnlyPublishedBatch(t *testing.T) {
	db, writer, project, _ := runtimeFixture(t)
	ctx := t.Context()
	input := taskBatch(project, testOwnerBearer, "lease-expiry-batch")
	input.Drafts = append(input.Drafts, storage.RuntimeTaskDraft{Ref: "next", Title: "Next"})
	rows, err := writer.CreateRuntimeTasks(ctx, input)
	if err != nil || len(rows) != 2 {
		t.Fatalf("could not create two tasks: %v", err)
	}
	var expiry time.Time
	for _, row := range rows {
		lease, err := writer.Claim(ctx, storage.TaskClaimCommand{
			ProjectKey: project, TaskID: row.ID, Credential: testAgentBearer,
		})
		if err != nil || lease == nil {
			t.Fatalf("could not acquire fixture lease: %v", err)
		}
		expiry = lease.LeaseUntil
	}
	db.leaseNow = expiry.Add(leaseClockMargin)
	db.failBeforeCAS = true
	if count, err := writer.Reap(ctx, project, 1); count != 0 || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("unpublished batch counted %d: %v", count, err)
	}
	db.loseCASReply = true
	if count, err := writer.Reap(ctx, project, 1); count != 1 || err != nil {
		t.Fatalf("published batch counted %d, want 1: %v", count, err)
	}
	peer := &TenantStore{db: db}
	if count, err := peer.Reap(ctx, project, 2); count != 1 || err != nil {
		t.Fatalf("another worker could not recover the remaining lease: %d, %v", count, err)
	}
	if count, err := peer.Reap(ctx, project, 2); count != 0 || err != nil {
		t.Fatalf("the two leases already expired: %d, %v", count, err)
	}
}

// TestScyllaRegistrationExpiryConfirmsOnlyPublishedBatch distinguishes a lost response from an uncommitted sweep.
func TestScyllaRegistrationExpiryConfirmsOnlyPublishedBatch(t *testing.T) {
	db, writer, project, _ := runtimeFixture(t)
	ctx := t.Context()
	in := testScyllaRegistration(t, writer, project, "registration-expiry-batch")
	if _, err := writer.BeginRuntimeRegistration(ctx, in); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	head := db.heads[project.Tenant]
	head.committedAt = head.committedAt.Add(storage.EnrollmentLifetime + time.Minute)
	db.heads[project.Tenant] = head
	db.mu.Unlock()
	db.failBeforeCAS = true
	if count, err := writer.ExpireRuntimeRegistrations(ctx, project.Tenant); count != 0 || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("unpublished registration expiry counted %d: %v", count, err)
	}
	db.loseCASReply = true
	if count, err := writer.ExpireRuntimeRegistrations(ctx, project.Tenant); count != 1 || err != nil {
		t.Fatalf("published registration expiry counted %d, want 1: %v", count, err)
	}
	peer := &TenantStore{db: db}
	if count, err := peer.ExpireRuntimeRegistrations(ctx, project.Tenant); count != 0 || err != nil {
		t.Fatalf("registration expired more than once: %d, %v", count, err)
	}
}
