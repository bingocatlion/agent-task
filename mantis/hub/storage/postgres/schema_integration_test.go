// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresSchema_ConcurrentMigrationAndPreparedStageRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("MANTIS_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Fatal("MANTIS_POSTGRES_TEST_DSN is required for the true PostgreSQL migration test")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid isolated PostgreSQL fixture configuration")
	}
	observe, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		t.Fatal("connect to the isolated PostgreSQL fixture", err)
	}
	t.Cleanup(func() { _ = observe.Close(context.Background()) })
	var database string
	var empty, tls bool
	err = observe.QueryRow(ctx, `SELECT current_database(), to_regnamespace('mantis') IS NULL,
		(SELECT ssl FROM pg_catalog.pg_stat_ssl WHERE pid=pg_backend_pid())`).Scan(&database, &empty, &tls)
	if err != nil || !strings.HasPrefix(database, "mantis_test_") || !empty || !tls {
		t.Fatalf("the fixture needs a fresh mantis_test_* database and TLS, got db=%q empty=%v tls=%v err=%v", database, empty, tls, err)
	}
	a, err := Open(ctx, dsn, Options{InstanceID: "hub-a"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := Open(ctx, dsn, Options{InstanceID: "hub-b"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	allScripts := a.scripts
	// Exercise interruption and recovery on the released two-version schema.
	a.scripts, b.scripts = a.scripts[:readyIndexVersion], b.scripts[:readyIndexVersion]
	before, err := a.Audit(ctx)
	if err != nil || before.Version != 0 || before.TargetVersion != 2 || len(before.History) != 0 {
		t.Fatalf("blank audit = %+v, %v", before, err)
	}

	if err := observe.QueryRow(ctx, "SELECT to_regnamespace('mantis') IS NULL").Scan(&empty); err != nil || !empty {
		t.Fatalf("read-only schema audit created PostgreSQL objects: %v", err)
	}

	if _, err := observe.Exec(ctx, "SELECT pg_advisory_lock($1)", migrationLock); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 150*time.Millisecond)
	_, err = b.Migrate(short)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("another instance should wait for the session lock until cancellation, got %v", err)
	}
	if _, err := observe.Exec(ctx, "SELECT pg_advisory_unlock($1)", migrationLock); err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		status storage.MigrationStatus
		err    error
	}
	replies := make(chan outcome, 2)
	var workers sync.WaitGroup
	for _, instance := range []*Schema{a, b} {
		workers.Go(func() {
			status, err := instance.Migrate(ctx)
			replies <- outcome{status, err}
		})
	}
	workers.Wait()
	first, second := <-replies, <-replies
	if first.err != nil || second.err != nil || first.status.Version != 2 || second.status.Version != 2 ||
		!slices.Equal(first.status.History, second.status.History) || len(first.status.Recorded)+len(second.status.Recorded) != 2 {
		t.Fatalf("startup should converge once on the same SQL ledger: %+v (%v) / %+v (%v)",
			first.status, first.err, second.status, second.err)
	}
	identity, err := a.Identity(ctx)
	if err != nil || identity.Engine != "postgres" || identity.SchemaVersion != 2 || identity.EngineVersion == "" {
		t.Fatalf("PostgreSQL identity = %+v, %v", identity, err)
	}

	var originalIndex uint32
	if err := observe.QueryRow(ctx, `SELECT 'mantis.tasks_ready_order'::regclass::oid`).Scan(&originalIndex); err != nil {
		t.Fatal(err)
	}
	resetPrepared := func() {
		t.Helper()
		if _, err := observe.Exec(ctx, `UPDATE mantis.schema_migrations SET state='prepared', applied_by=NULL, applied_at=NULL, applied_batch=NULL WHERE version=2`); err != nil {
			t.Fatal(err)
		}
	}
	resetPrepared()
	paused, err := a.Audit(ctx)
	if err != nil || paused.Version != 1 || len(paused.History) != 1 || len(paused.Pending) != 1 || paused.Pending[0].State != "prepared" {
		t.Fatalf("audit published an unconfirmed external stage: %+v, %v", paused, err)
	}
	recovered, err := b.Migrate(ctx)
	if err != nil || recovered.Version != 2 || len(recovered.Recorded) != 1 || recovered.Recorded[0].Version != 2 {
		t.Fatalf("recovery did not confirm the physical index: %+v, %v", recovered, err)
	}
	var recoveredIndex uint32
	if err := observe.QueryRow(ctx, `SELECT 'mantis.tasks_ready_order'::regclass::oid`).Scan(&recoveredIndex); err != nil || originalIndex != recoveredIndex {
		t.Fatalf("recovery rebuilt the completed index: OIDs %d and %d (%v)", originalIndex, recoveredIndex, err)
	}
	if _, err := observe.Exec(ctx, "DROP INDEX mantis.tasks_ready_order"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Audit(ctx); err == nil || !strings.Contains(err.Error(), "tasks_ready_order") {
		t.Fatalf("intact ledger concealed the missing Postgres index: %v", err)
	}

	resetPrepared()
	writer, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	cancelConcurrentIndexBuild(t, ctx, a, observe, writer, "tasks", tasksReadyIndex)
	if state, err := tasksReadyIndex.inspect(ctx, observe); err != nil || !state.exists || state.valid {
		t.Fatalf("cancelled operation did not leave the expected invalid index: %+v, %v", state, err)
	}
	if state, err := b.Migrate(ctx); err != nil || state.Version != readyIndexVersion || len(state.Pending) != 0 {
		t.Fatalf("could not repair the cancelled external DDL: %+v, %v", state, err)
	}

	t.Run("task note index upgrades the previous schema and repairs an interrupted build", func(t *testing.T) {
		a.scripts = allScripts[:expiryBatchVersion]
		previous, err := a.Migrate(ctx)
		if err != nil || previous.Version != expiryBatchVersion {
			t.Fatalf("prepare previous schema: %+v (%v)", previous, err)
		}
		if _, err := observe.Exec(ctx, `
			INSERT INTO mantis.tenants(id) VALUES('notes');
			INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on,event_cursor)
				VALUES('notes','project','done',3);
			INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
				VALUES ('notes','project','target','fixture','1','Target','target','manual',1,'todo'),
				       ('notes','project','other','fixture','2','Other','other','manual',2,'todo');
			INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind) VALUES
				('notes','project',1,'target','owner','task_note_added'),
				('notes','project',2,'other','owner','task_note_added');
			INSERT INTO mantis.task_notes(tenant_id,project_id,event_cursor,task_id,author,kind,body,created_at) VALUES
				('notes','project',1,'target','owner','handoff','Keep the original note',clock_timestamp()),
				('notes','project',2,'other','owner','handoff','Unrelated note',clock_timestamp());
			INSERT INTO mantis.imported_task_notes(tenant_id,project_id,note_id,task_id,author,kind,body,created_at)
				VALUES('notes','project',3,'target','owner','decision','Keep the imported note',clock_timestamp())`); err != nil {
			t.Fatal(err)
		}
		verifyNoteOrder := func() {
			t.Helper()
			err := pgx.BeginFunc(ctx, observe, func(tx pgx.Tx) error {
				in := storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: "notes", Project: "project"}, TaskID: "target"}
				notes, err := runtimeTaskNotes(ctx, tx, in, 2)
				if err == nil && (len(notes) != 2 || notes[0].Body != "Keep the original note" || notes[1].Body != "Keep the imported note") {
					t.Errorf("unexpected task note order: %+v", notes)
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		verifyNoteOrder()
		a.scripts, b.scripts = allScripts, allScripts
		cancelConcurrentIndexBuild(t, ctx, a, observe, writer, "task_notes", taskNotesCursorIndex)
		pending, err := b.Audit(ctx)
		if err != nil || pending.Version != expiryBatchVersion || len(pending.Pending) != 1 ||
			pending.Pending[0].Version != taskNoteCursorIndexVersion || pending.Pending[0].Origin != "out-of-transaction" {
			t.Fatalf("interrupted note index should remain pending: %+v (%v)", pending, err)
		}
		installed, err := b.Migrate(ctx)
		if err != nil || installed.Version != latestSchemaVersion || len(installed.Recorded) != latestSchemaVersion-expiryBatchVersion ||
			installed.Recorded[0].Version != taskNoteCursorIndexVersion ||
			len(installed.Pending) != 0 || !slices.Equal(installed.History[:expiryBatchVersion], previous.History) {
			t.Fatalf("the notes index did not converge or changed the migration ledger: %+v (%v)", installed, err)
		}
		verifyNoteOrder()
		if _, err := observe.Exec(ctx, `DROP INDEX mantis.task_notes_task_cursor;
			CREATE INDEX task_notes_task_cursor ON mantis.task_notes(tenant_id,project_id,event_cursor)`); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Audit(ctx); err == nil || !strings.Contains(err.Error(), "mantis.task_notes_task_cursor has an unexpected definition") {
			t.Fatalf("startup audit accepted a wrong notes index definition: %v", err)
		}
		if _, err := observe.Exec(ctx, `DROP INDEX mantis.task_notes_task_cursor;
			CREATE INDEX task_notes_task_cursor ON mantis.task_notes(tenant_id,project_id,task_id,event_cursor)`); err != nil {
			t.Fatal(err)
		}
	})

	if _, err := observe.Exec(ctx, `UPDATE mantis.schema_migrations SET sha256=repeat('0',64) WHERE version=2`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Audit(ctx); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("modified PostgreSQL migration checksum was accepted: %v", err)
	}
}

func cancelConcurrentIndexBuild(t *testing.T, ctx context.Context, schema *Schema, observe, writer *pgx.Conn,
	table string, index migrationIndex,
) {
	t.Helper()
	tx, err := writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, "LOCK TABLE "+pgx.Identifier{"mantis", table}.Sanitize()+" IN ROW EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	interrupted := make(chan error, 1)
	go func() {
		_, migrateErr := schema.Migrate(ctx)
		interrupted <- migrateErr
	}()
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
	var builder int
	for builder == 0 {
		err := observe.QueryRow(ctx, `SELECT COALESCE((SELECT pid FROM pg_catalog.pg_stat_activity
			WHERE datname=current_database() AND state='active' AND query LIKE $1
			AND EXISTS(SELECT 1 FROM pg_catalog.pg_index i WHERE i.indexrelid=to_regclass($2) AND NOT i.indisvalid)
			LIMIT 1),0)`, "%CREATE INDEX CONCURRENTLY "+index.name+"%", "mantis."+index.name).Scan(&builder)
		if err != nil {
			t.Fatal(err)
		}
		if builder == 0 {
			select {
			case failure := <-interrupted:
				t.Fatalf("index command exited before cancellation could be injected: %v", failure)
			case <-ctx.Done():
				t.Fatalf("index command never reached the invalid-catalog phase: %v", ctx.Err())
			case <-poll.C:
			}
		}
	}
	var cancelled bool
	if err := observe.QueryRow(ctx, "SELECT pg_cancel_backend($1)", builder).Scan(&cancelled); err != nil || !cancelled {
		t.Fatalf("fixture could not interrupt the concurrent index build: %v", err)
	}
	select {
	case failure := <-interrupted:
		var queryFault *pgconn.PgError
		if !errors.As(failure, &queryFault) || queryFault.Code != "57014" {
			t.Fatalf("expected a PostgreSQL cancellation, got %v", failure)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}
