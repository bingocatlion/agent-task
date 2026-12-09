// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

func verifyClaimReceiptBatch(t *testing.T, ctx context.Context, db *pgx.Conn, a, b *Schema, key storage.ProjectKey, credential string) {
	t.Helper()
	const taskID, requestID = "claim-receipt-batch-task", "claim-receipt-batch-request"
	if _, err := db.Exec(ctx, `INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
		VALUES ($1,$2,$3,'claim-batch','1','Claim batch','fixture','manual',9,'todo')`, key.Tenant, key.Project, taskID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO mantis.task_checkpoints(tenant_id,project_id,task_id,author_id,payload,saved_at)
		VALUES ($1,$2,$3,'a','{"next_step":"Resume from the last checkpoint"}'::jsonb,'2026-01-01 08:00:00+08')`,
		key.Tenant, key.Project, taskID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE FUNCTION mantis.hold_fixture_claim_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(22916629); RETURN NEW; END $$;
		CREATE TRIGGER fixture_hold_claim_receipt BEFORE INSERT ON mantis.command_receipts
		FOR EACH ROW WHEN (NEW.request_id='claim-receipt-batch-request') EXECUTE FUNCTION mantis.hold_fixture_claim_receipt()`); err != nil {
		t.Fatal(err)
	}
	tracer := &runtimeQueryCount{}
	config := a.pool.Config()
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	traced := &taskStore{pool: pool}

	barrier, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = barrier.Rollback(context.Background()) }()
	if _, err := barrier.Exec(ctx, "SELECT pg_advisory_xact_lock(22916629)"); err != nil {
		t.Fatal(err)
	}
	input := storage.TaskClaimCommand{ProjectKey: key, TaskID: taskID, Credential: credential, RequestID: requestID}
	type result struct {
		lease *storage.TaskLease
		err   error
	}
	first, replay := make(chan result, 1), make(chan result, 1)
	go func() {
		lease, err := traced.Claim(ctx, input)
		first <- result{lease, err}
	}()
	waitForPostgresLock(t, ctx, a.pool, "INSERT INTO mantis.command_receipts%")
	timing := &storage.PostgresClaimTiming{}
	go func() {
		lease, err := b.TaskClaims().Claim(storage.WithPostgresClaimTiming(ctx, timing), input)
		replay <- result{lease, err}
	}()
	waitForPostgresLock(t, ctx, a.pool, "WITH heartbeat_lock_clock%FOR NO KEY UPDATE OF p%")
	if _, err := barrier.Exec(ctx, "SELECT pg_sleep(0.06)"); err != nil {
		t.Fatal(err)
	}
	if err := barrier.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	original, repeated := <-first, <-replay
	if original.err != nil || original.lease == nil || repeated.err != nil || repeated.lease == nil ||
		original.lease.Token != repeated.lease.Token || original.lease.LeaseGeneration != repeated.lease.LeaseGeneration ||
		original.lease.Attempt != 1 || original.lease.Version != repeated.lease.Version {
		t.Fatalf("waiting claim failed to replay the committed receipt: %v, %v", original.err, repeated.err)
	}
	saved, replayed := original.lease.Checkpoint, repeated.lease.Checkpoint
	if saved == nil || replayed == nil || saved.Snapshot.NextStep != "Resume from the last checkpoint" ||
		saved.Author != "a" || saved.SavedAt.Format(time.RFC3339) != "2026-01-01T00:00:00Z" ||
		replayed.Snapshot.NextStep != saved.Snapshot.NextStep || !replayed.SavedAt.Equal(saved.SavedAt) {
		t.Fatalf("point claim and receipt did not retain the latest checkpoint: %+v, %+v", saved, replayed)
	}
	var events, receipts int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='task_claimed'),
		(SELECT count(*) FROM mantis.command_receipts WHERE tenant_id=$1 AND project_id=$2 AND request_id=$4 AND kind='claim-task')`,
		key.Tenant, key.Project, taskID, requestID).Scan(&events, &receipts); err != nil || events != 1 || receipts != 1 {
		t.Fatalf("claim and its replay committed %d events and %d receipts: %v", events, receipts, err)
	}
	if queries := tracer.count.Load(); queries != 3 {
		t.Fatalf("keyed point claim used %d database operations, expected three including begin and commit", queries)
	}
	if !timing.ObservedProjectLock || timing.ProjectLock < 55*time.Millisecond ||
		timing.ProjectLock > timing.Mutation || timing.ReceiptCommit <= 0 {
		t.Fatalf("receipt reconciliation did not measure the held project lock and commit: %+v", timing)
	}
	t.Log("Waiting claim observed the committed receipt after the project lock and published one lease, event and receipt in three driver operations")

	t.Run("lost commit reply recovers while the project is locked", func(t *testing.T) {
		input.TaskID, input.RequestID = "claim-after-lost-reply", "claim-after-lost-reply"
		if _, err := db.Exec(ctx, `INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
			VALUES ($1,$2,$3,'claim-batch','3','Claim reply lost','fixture','manual',11,'todo')`, key.Tenant, key.Project, input.TaskID); err != nil {
			t.Fatal(err)
		}
		tracer.count.Store(0)
		var lock pgx.Tx
		var lockErr error
		defer func() {
			if lock != nil {
				_ = lock.Rollback(context.Background())
			}
		}()
		lease, err := traced.claimOn(ctx, input, func(tx pgx.Tx) pgx.Tx {
			return taskCommitReplyLoss{Tx: tx, afterCommit: func() {
				lock, lockErr = db.Begin(ctx)
				if lockErr == nil {
					_, _, lockErr = lockTaskProject(ctx, lock, key)
				}
			}}
		})
		if lock == nil || lockErr != nil {
			t.Fatalf("could not hold the project lock after commit: %v", lockErr)
		}
		if err != nil || lease == nil || lease.TaskID != input.TaskID || lease.Attempt != 1 {
			t.Fatalf("commit reply loss did not recover the original lease: %+v (%v)", lease, err)
		}
		if calls := tracer.count.Load(); calls != 7 {
			t.Fatalf("claim and recovery used %d driver operations, want three for the write and four for recovery", calls)
		}
		replay, err := b.TaskClaims().Claim(ctx, input)
		if err != nil || replay == nil || replay.Token != lease.Token || replay.LeaseGeneration != lease.LeaseGeneration {
			t.Fatalf("the other pool did not read back the same lease: %+v (%v)", replay, err)
		}
		var events int
		if err := lock.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
			WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='task_claimed'`,
			key.Tenant, key.Project, input.TaskID).Scan(&events); err != nil || events != 1 {
			t.Fatalf("expected one committed claim event, got %d: %v", events, err)
		}
	})
}

func verifyKeyedPointClaimExpiry(t *testing.T, ctx context.Context, db *pgx.Conn, a, b *Schema, key storage.ProjectKey) {
	t.Helper()
	const taskID, credential = "point-claim-expiry", "postgres-expiring-claim-fixture"
	if _, err := db.Exec(ctx, `INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
		VALUES ($1,$2,$3,'claim-batch','2','Expiring claim','fixture','manual',10,'todo')`, key.Tenant, key.Project, taskID); err != nil {
		t.Fatal(err)
	}
	// A database error would expose an attempted write before the Go callback
	// returned UNAUTHORIZED, even if the transaction eventually rolled back.
	if _, err := db.Exec(ctx, `ALTER TABLE mantis.tasks ADD CONSTRAINT reject_expired_fixture_claim
		CHECK (id<>'point-claim-expiry' OR status='todo')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `WITH enrolled AS (
			INSERT INTO mantis.agents(tenant_id,id,name,home_project)
			VALUES ($1,'point-claim-expiry','Point claim expiry',$2) RETURNING tenant_id,id
		)
		INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope)
		SELECT tenant_id,$2,id,'write' FROM enrolled`, key.Tenant, key.Project); err != nil {
		t.Fatal(err)
	}
	var expires time.Time
	if err := db.QueryRow(ctx, `INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,expires_at,project_id)
		VALUES ($1,'point-claim-expiry','point-claim-expiry',$2,clock_timestamp()+interval '2 seconds',$3) RETURNING expires_at`,
		key.Tenant, credentialDigest(credential), key.Project).Scan(&expires); err != nil {
		t.Fatal(err)
	}
	barrier, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = barrier.Rollback(context.Background()) }()
	if _, _, err := lockTaskProject(ctx, barrier, key); err != nil {
		t.Fatal(err)
	}
	request := storage.TaskClaimCommand{ProjectKey: key, TaskID: taskID, Credential: credential, RequestID: "point-expiry"}
	result := make(chan error, 1)
	go func() {
		_, err := b.TaskClaims().Claim(ctx, request)
		result <- err
	}()
	waitForPostgresLock(t, ctx, a.pool, "%SELECT deps_unblock_on FROM mantis.projects%")
	deadline := time.NewTimer(time.Until(expires))
	defer deadline.Stop()
	select {
	case <-deadline.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := barrier.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var fault *storage.TaskClaimError
	if err := <-result; !errors.As(err, &fault) || fault.Code != "UNAUTHORIZED" {
		t.Fatalf("expired waiting credential was not rejected before issuing the lease: %v", err)
	}
}
