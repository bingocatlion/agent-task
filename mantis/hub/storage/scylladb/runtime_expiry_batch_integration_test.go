//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

// expiryBeforePublication lets a peer publish while the writer's CAS returns an uncertain result.
type expiryBeforePublication struct {
	*stagedHeadBackend
	interrupt func() error
}

func (b *expiryBeforePublication) compareHead(ctx context.Context, tenant string, previous, next tenantHead) (bool, error) {
	if interrupt := b.interrupt; interrupt != nil {
		b.interrupt = nil
		return false, interrupt()
	}
	return b.stagedHeadBackend.compareHead(ctx, tenant, previous, next)
}

// TestLiveScyllaTenantReconcilesReapBatchAfterTakeover verifies the original expiry count after a peer changes the task.
func TestLiveScyllaTenantReconcilesReapBatchAfterTakeover(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	input := taskBatch(project, testOwnerBearer, "live-lease-expiry-batch")
	input.Drafts = append(input.Drafts, storage.RuntimeTaskDraft{Ref: "next", Title: "Next"})
	tasks, err := writer.CreateRuntimeTasks(ctx, input)
	if err != nil || len(tasks) != 2 {
		t.Fatalf("could not create the fixture tasks: %v", err)
	}
	for _, row := range tasks {
		lease, err := writer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: row.ID, Credential: testAgentBearer})
		if err != nil || lease == nil {
			t.Fatalf("could not acquire fixture lease: %v", err)
		}
	}
	now, err := writer.db.leaseTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	due := now.Add(-leaseClockMargin - time.Second)
	_, err = runRuntimeMutation(ctx, writer, project.Tenant, func(tx *runtimeMutation) (struct{}, error) {
		for _, task := range tasks {
			row, err := loadTaskRecord(ctx, tx.snapshot, project.Project, task.ID)
			if err != nil {
				return struct{}{}, err
			}
			row.LeaseUntil = &due
			if err := tx.putLeasedTask(row); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cursor := liveProjectCursor(t, peer, project)
	faults.interruptResult = func() error {
		page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
		if err != nil || len(page.Items) != 1 || page.Items[0].Kind != "lease_expired" {
			t.Fatalf("expected one expiry before takeover: %+v, %v", page, err)
		}
		lease, err := peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: page.Items[0].TaskID,
			Credential: testAgentBearer, RequestID: "expiry-batch-takeover"})
		if err != nil || lease == nil || lease.LeaseGeneration != 2 {
			t.Fatalf("peer could not publish a newer lease generation: %v", err)
		}
		return context.DeadlineExceeded
	}
	if count, err := writer.Reap(ctx, project, 1); count != 1 || err != nil {
		t.Fatalf("could not recover original batch count after takeover: %d, %v", count, err)
	}
	before := &expiryBeforePublication{stagedHeadBackend: faults, interrupt: func() error {
		if count, err := peer.Reap(ctx, project, 1); count != 1 || err != nil {
			t.Fatalf("peer did not publish the remaining expiry: %d, %v", count, err)
		}
		return context.DeadlineExceeded
	}}
	writer.db = before
	if count, err := writer.Reap(ctx, project, 1); count != 0 || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("another worker's expiry confirmed the original attempt: %d, %v", count, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil || len(page.Items) != 3 || page.Items[0].Kind != "lease_expired" || page.Items[1].Kind != "task_claimed" ||
		page.Items[2].Kind != "lease_expired" || page.Items[0].TaskID == page.Items[2].TaskID || page.Next != cursor+3 {
		t.Fatalf("expected exactly two expiries and one takeover: %+v, %v", page, err)
	}
}

// TestLiveScyllaTenantReconcilesRegistrationExpiryAfterAnotherSweep checks two distinct project batches.
func TestLiveScyllaTenantReconcilesRegistrationExpiryAfterAnotherSweep(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	first, second := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	for _, key := range []storage.ProjectKey{first, second} {
		submission := testScyllaRegistration(t, writer, key, "live-expiry-"+key.Project)
		if _, err := writer.BeginRuntimeRegistration(ctx, submission); err != nil {
			t.Fatal(err)
		}
		_, err := runRuntimeMutation(ctx, writer, key.Tenant, func(tx *runtimeMutation) (struct{}, error) {
			row, found, err := readRegistration(ctx, tx.snapshot, submission.ID)
			if err != nil || !found {
				t.Fatalf("fixture registration is missing: %v", err)
			}
			row.Expires = tx.snapshot.observedTime().Add(-time.Minute)
			row.Created = row.Expires.Add(-storage.EnrollmentLifetime)
			return struct{}{}, tx.saveRegistration(ctx, row)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	faults.interruptResult = func() error {
		if count, err := peer.ExpireRuntimeRegistrations(ctx, first.Tenant); err != nil || count != 1 {
			t.Fatalf("peer did not expire the other project: %d, %v", count, err)
		}
		return context.DeadlineExceeded
	}
	if count, err := writer.ExpireRuntimeRegistrations(ctx, first.Tenant); count != 1 || err != nil {
		t.Fatalf("original registration expiry could not be recovered: %d, %v", count, err)
	}
	for _, key := range []storage.ProjectKey{first, second} {
		items, err := peer.ListRuntimeRegistrations(ctx, key, testOwnerBearer)
		page, eventsErr := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
		if err != nil || len(items) != 1 || items[0].State != registrationExpired || eventsErr != nil ||
			len(page.Items) != 2 || page.Items[1].Kind != "registration_expired" || page.Items[1].Actor != items[0].ID {
			t.Fatalf("expected one historical registration and expiry per project: %+v, %+v, %v, %v", items, page, err, eventsErr)
		}
	}
	if count, err := peer.ExpireRuntimeRegistrations(ctx, first.Tenant); err != nil || count != 0 {
		t.Fatalf("the two registrations have already expired: %d, %v", count, err)
	}
}
