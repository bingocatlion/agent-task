//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"io"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresExpiryWorkerReconcilesOriginalBatch(t *testing.T) {
	writer, peer := openPostgresCutoverReceiptFixtureAt(t, os.Getenv("MANTIS_POSTGRES_EXPIRY_TEST_DSN"), "mantis_test_expiry")
	t.Run("leases", func(t *testing.T) { verifyPostgresLeaseExpiryBatch(t, writer, peer) })
	t.Run("registrations", func(t *testing.T) { verifyPostgresRegistrationExpiryBatch(t, writer, peer) })
}

func verifyPostgresLeaseExpiryBatch(t *testing.T, writer, peer *Schema) {
	t.Helper()
	ctx := t.Context()
	const owner = "fixture-postgres-expiry-owner-for-live-reconciliation"
	const tenant = "lease-expiry-team"
	if err := writer.BootstrapRuntimeOwner(ctx, tenant, owner); err != nil {
		t.Fatal(err)
	}
	fixture := newPostgresRunnerReadback(t, writer, tenant, owner, "lease-expiry")
	key := fixture.key
	worker := fixture.worker
	claim := func(task string) {
		t.Helper()
		lease, err := writer.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task, Credential: worker})
		if err != nil || lease == nil {
			t.Fatalf("could not claim fixture task %q: %v", task, err)
		}
	}
	expire := func(task string) {
		t.Helper()
		if _, err := writer.pool.Exec(ctx, `UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second'
			WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, key.Tenant, key.Project, task); err != nil {
			t.Fatal(err)
		}
	}
	claim(fixture.task)
	expire(fixture.task)
	calls := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		input := postgresTaskCreationInput(t, key, owner, "peer-batch",
			storage.RuntimeTaskDraft{Ref: "first", Title: "First later lease"},
			storage.RuntimeTaskDraft{Ref: "second", Title: "Second later lease"})
		rows, err := peer.CreateRuntimeTasks(ctx, input)
		if err != nil || len(rows) != 2 {
			t.Fatalf("could not seed later leases: %v", err)
		}
		for _, row := range rows {
			claim(row.ID)
		}
		for _, row := range rows {
			expire(row.ID)
		}
		count, err := peer.TaskClaims().Reap(ctx, key, 64)
		if err != nil || count != 2 {
			t.Fatalf("later worker reaped %d leases (%v)", count, err)
		}
	}}
	count, err := (&taskStore{pool: writer.pool}).reapOn(ctx, calls, key, 64)
	if err != nil || count != 1 {
		t.Fatalf("original reaper batch after committed reply loss: count=%d error=%v", count, err)
	}
	assertPostgresReadbackEvents(t, peer, key, "lease_expired", 3)
}

func verifyPostgresRegistrationExpiryBatch(t *testing.T, writer, peer *Schema) {
	t.Helper()
	ctx := t.Context()
	const owner = "fixture-postgres-registration-expiry-owner"
	key := storage.ProjectKey{Tenant: "registration-expiry-team", Project: "registrations"}
	if err := writer.BootstrapRuntimeOwner(ctx, key.Tenant, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	register := func(id string) {
		t.Helper()
		code := credentialDigest(id + "-invitation")
		if _, err := peer.CreateRuntimeEnrollment(ctx, storage.RuntimeEnrollmentDraft{
			ProjectKey: key, OwnerCredential: owner, Scope: "write", Code: code, Approval: true,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := peer.BeginRuntimeRegistration(ctx, storage.RuntimeRegistrationSubmission{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
			Tenant: key.Tenant, ID: id, Name: "Fixture Applicant", Code: code, Proof: credentialDigest(id + "-proof"),
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := peer.pool.Exec(ctx, `UPDATE mantis.agent_registrations SET created_at=clock_timestamp()-interval '2 seconds',
			expires_at=clock_timestamp()-interval '1 second'
			WHERE tenant_id=$1 AND project_id=$2 AND registration_id=$3`, key.Tenant, key.Project, id); err != nil {
			t.Fatal(err)
		}
	}
	register("original")
	fault := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		register("later")
		register("second-later")
		count, err := peer.ExpireRuntimeRegistrations(ctx, key.Tenant)
		if err != nil || count != 2 {
			t.Fatalf("later worker expired %d registrations (%v)", count, err)
		}
	}}
	count, err := writer.expireRuntimeRegistrationsOn(ctx, fault, key.Tenant)
	if err != nil || count != 1 {
		t.Fatalf("original registration batch after committed reply loss: count=%d error=%v", count, err)
	}
	assertPostgresReadbackEvents(t, peer, key, "registration_expired", 3)

	register("rollback")
	rollback := expiryRollback{transactionStarter: writer.pool, afterRollback: func() {
		count, err := peer.ExpireRuntimeRegistrations(ctx, key.Tenant)
		if err != nil || count != 1 {
			t.Fatalf("the peer should expire the original registration after rollback: count=%d error=%v", count, err)
		}
	}}
	count, err = writer.expireRuntimeRegistrationsOn(ctx, rollback, key.Tenant)
	if count != 0 {
		t.Fatalf("the rolled-back batch returned %d confirmations", count)
	}
	assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
	assertPostgresReadbackEvents(t, peer, key, "registration_expired", 4)

	register("canceled-after-commit")
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	count, err = writer.expireRuntimeRegistrationsOn(canceled, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: cancel}, key.Tenant)
	if count != 0 {
		t.Fatalf("the canceled request returned %d unconfirmed results", count)
	}
	assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
	assertPostgresReadbackEvents(t, peer, key, "registration_expired", 5)
	if count, err := peer.ExpireRuntimeRegistrations(ctx, key.Tenant); err != nil || count != 0 {
		t.Fatalf("worker retry after cancellation reprocessed the registration: count=%d error=%v", count, err)
	}
}

type expiryRollback struct {
	transactionStarter
	afterRollback func()
}

func (f expiryRollback) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	tx, err := f.transactionStarter.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return expiryRolledBackTx{Tx: tx, afterRollback: f.afterRollback}, nil
}

type expiryRolledBackTx struct {
	pgx.Tx
	afterRollback func()
}

func (tx expiryRolledBackTx) Commit(ctx context.Context) error {
	if err := tx.Rollback(ctx); err != nil {
		return err
	}
	tx.afterRollback()
	return io.ErrUnexpectedEOF
}
