// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

func verifyReviewHandoffBatch(t *testing.T, ctx context.Context, db *pgx.Conn, a, b *Schema, key storage.ProjectKey, credential string) {
	t.Helper()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Reproduce the authenticated target record left by a completed MongoDB activation.
	exec(`WITH coordinates AS (SELECT gen_random_uuid() AS target,
		(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()) AS database_oid)
		INSERT INTO mantis.cutover_target_stage(id,tenant_id,source_cutover_id,source_epoch,source_sha256,copied,deferred,
			target_id,target_database_oid,activated_target_id,source_sealed_at,activated_at,activated_by,
			mongo_source_id,mongo_tenant_sha256,mongo_catalog_version,mongo_seal)
		SELECT 1,$1,'handoff-batch-fixture',2,repeat('a',64),'{}','{}',target,database_oid,target,
			clock_timestamp(),clock_timestamp(),session_user,repeat('b',32),repeat('c',64),30,'{"sealed_epoch":3}'
		FROM coordinates`, key.Tenant)
	const taskID, requestID = "handoff-batch-task", "handoff-batch-request"
	exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
		VALUES ($1,$2,$3,'work','6','Handoff batch','6','manual',6,'todo')`, key.Tenant, key.Project, taskID)
	lease, err := a.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: taskID, Credential: credential})
	if err != nil || lease == nil {
		t.Fatalf("claim handoff fixture: %v", err)
	}
	in := storage.TaskHandoff{
		ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: taskID, Credential: credential},
			LeaseGeneration: lease.LeaseGeneration, ClaimToken: lease.Token},
		ToStatus: "review", Note: "Native review", RequestID: requestID, Snapshot: &storage.TaskSnapshot{NextStep: "Review the native handoff"},
	}
	state := func(wantStatus, wantToken string, wantRevision, wantWrites int) {
		t.Helper()
		var status, token string
		var revision, checkpoints, events, notes, provenance, receipts int
		err := db.QueryRow(ctx, `SELECT t.status,t.submission_revision,COALESCE((SELECT p.token_id FROM mantis.scylla_task_credential_provenance p
			WHERE p.tenant_id=t.tenant_id AND p.project_id=t.project_id AND p.task_id=t.id AND p.kind='submission'
			AND p.submission_revision=t.submission_revision),''),
			(SELECT count(*) FROM mantis.task_checkpoints c WHERE c.tenant_id=t.tenant_id AND c.project_id=t.project_id AND c.task_id=t.id),
			(SELECT count(*) FROM mantis.project_events e WHERE e.tenant_id=t.tenant_id AND e.project_id=t.project_id AND e.task_id=t.id AND e.kind='task_handoff'),
			(SELECT count(*) FROM mantis.task_note_timeline n WHERE n.tenant_id=t.tenant_id AND n.project_id=t.project_id AND n.task_id=t.id AND n.kind='handoff'),
			(SELECT count(*) FROM mantis.scylla_task_credential_provenance p WHERE p.tenant_id=t.tenant_id AND p.project_id=t.project_id AND p.task_id=t.id),
			(SELECT count(*) FROM mantis.command_receipts r WHERE r.tenant_id=t.tenant_id AND r.project_id=t.project_id AND r.kind='task-handoff' AND r.request_id=$4)
			FROM mantis.tasks t WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3`, key.Tenant, key.Project, taskID, requestID).
			Scan(&status, &revision, &token, &checkpoints, &events, &notes, &provenance, &receipts)
		if err != nil || status != wantStatus || token != wantToken || revision != wantRevision || checkpoints != wantWrites ||
			events != wantWrites || notes != wantWrites || provenance != wantWrites || receipts != wantWrites {
			t.Fatalf("handoff state %s revision=%d token=%q checkpoint=%d events=%d notes=%d provenance=%d receipts=%d: %v",
				status, revision, token, checkpoints, events, notes, provenance, receipts, err)
		}
	}
	// Read Committed must observe the lease again after the project lock wait.
	blocker, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback(context.Background()) }()
	if _, _, err := lockTaskProject(ctx, blocker, key); err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.Exec(ctx, `UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second'
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, key.Tenant, key.Project, taskID); err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	go func() {
		_, err := b.TaskLeases().Handoff(ctx, in)
		waiting <- err
	}()
	waitForPostgresLock(t, ctx, a.pool, "SELECT id FROM mantis.projects%FOR NO KEY UPDATE")
	if err := blocker.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertPostgresReviewFault(t, <-waiting, "LEASE_LOST")
	state("doing", "", 0, 0)
	exec(`UPDATE mantis.tasks SET lease_until=clock_timestamp()+interval '10 minutes'
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, key.Tenant, key.Project, taskID)

	for _, rejection := range []struct{ table, check string }{
		{"scylla_task_credential_provenance", "kind <> 'submission'"},
		{"command_receipts", "request_id <> 'handoff-batch-request'"},
	} {
		exec("ALTER TABLE mantis." + rejection.table + " ADD CONSTRAINT reject_fixture_handoff CHECK (" + rejection.check + ") NOT VALID")
		_, err := a.TaskLeases().Handoff(ctx, in)
		var databaseError *pgconn.PgError
		if !errors.As(err, &databaseError) || databaseError.ConstraintName != "reject_fixture_handoff" {
			t.Fatalf("expected injected %s failure: %v", rejection.table, err)
		}
		state("doing", "", 0, 0)
		exec("ALTER TABLE mantis." + rejection.table + " DROP CONSTRAINT reject_fixture_handoff")
	}

	exec(`CREATE FUNCTION mantis.fixture_skip_handoff_provenance() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER fixture_skip_handoff_provenance BEFORE INSERT ON mantis.scylla_task_credential_provenance
		FOR EACH ROW WHEN (NEW.task_id='handoff-batch-task' AND NEW.kind='submission')
		EXECUTE FUNCTION mantis.fixture_skip_handoff_provenance();`)
	_, err = b.TaskLeases().Handoff(ctx, in)
	var missing *pgconn.PgError
	if !errors.As(err, &missing) || missing.Code != "23502" || missing.TableName != "command_receipts" || missing.ColumnName != "body" {
		t.Fatalf("missing provenance did not abort the entire handoff: %v", err)
	}
	state("doing", "", 0, 0)
	exec(`DROP TRIGGER fixture_skip_handoff_provenance ON mantis.scylla_task_credential_provenance;
		DROP FUNCTION mantis.fixture_skip_handoff_provenance();`)

	tracer := &runtimeQueryCount{}
	config := a.pool.Config()
	config.ConnConfig.Tracer = tracer
	config.ConnConfig.RuntimeParams["timezone"] = "Asia/Kolkata"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	traced := &taskStore{pool: pool}
	result, err := traced.Handoff(ctx, in)
	if err != nil || result.TaskID != taskID || result.SubmissionRevision != 1 ||
		result.Checkpoint == nil || result.Checkpoint.Snapshot.NextStep != in.Snapshot.NextStep || result.Checkpoint.SavedAt.Location() != time.UTC {
		t.Fatalf("review handoff did not reach its original checkpoint: %+v (%v)", result, err)
	}
	if queries := tracer.count.Load(); queries != 2 {
		t.Fatalf("review handoff used %d database operations, expected two including begin and commit", queries)
	}
	state("review", "a", 1, 1)
	replay, err := b.TaskLeases().Handoff(ctx, in)
	originalJSON, originalErr := json.Marshal(result)
	replayedJSON, replayErr := json.Marshal(replay)
	if err != nil || originalErr != nil || replayErr != nil || string(replayedJSON) != string(originalJSON) {
		t.Fatalf("second pool did not replay the original handoff: %v, %v, %v", err, originalErr, replayErr)
	}
	state("review", "a", 1, 1)
	changed := in
	changed.Note = "Same key with different review evidence"
	_, err = b.TaskLeases().Handoff(ctx, changed)
	assertPostgresReviewFault(t, err, "CONFLICT")
	state("review", "a", 1, 1)
	t.Log("Review provenance and receipt failures rolled back the handoff; original revision, token, UTC checkpoint and two database operations verified")
}
