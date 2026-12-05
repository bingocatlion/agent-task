// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"testing"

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
	go func() {
		lease, err := b.TaskClaims().Claim(ctx, input)
		replay <- result{lease, err}
	}()
	waitForPostgresLock(t, ctx, a.pool, "%SELECT deps_unblock_on FROM mantis.projects%")
	if err := barrier.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	original, repeated := <-first, <-replay
	if original.err != nil || original.lease == nil || repeated.err != nil || repeated.lease == nil ||
		original.lease.Token != repeated.lease.Token || original.lease.LeaseGeneration != repeated.lease.LeaseGeneration ||
		original.lease.Attempt != 1 || original.lease.Version != repeated.lease.Version {
		t.Fatalf("waiting claim failed to replay the committed receipt: %v, %v", original.err, repeated.err)
	}
	var events, receipts int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='task_claimed'),
		(SELECT count(*) FROM mantis.command_receipts WHERE tenant_id=$1 AND project_id=$2 AND request_id=$4 AND kind='claim-task')`,
		key.Tenant, key.Project, taskID, requestID).Scan(&events, &receipts); err != nil || events != 1 || receipts != 1 {
		t.Fatalf("claim and its replay committed %d events and %d receipts: %v", events, receipts, err)
	}
	if queries := tracer.count.Load(); queries != 7 {
		t.Fatalf("keyed point claim used %d database operations, expected seven including begin and commit", queries)
	}
	t.Log("Waiting claim observed the committed receipt after the project lock and published one lease, event and receipt")
}
