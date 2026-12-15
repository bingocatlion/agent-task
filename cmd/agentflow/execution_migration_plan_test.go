// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestMigrationPlanRequiresExplicitMySQLProjectAndPostgresTarget(t *testing.T) {
	for _, tt := range []struct {
		name string
		db   executionDatabase
		want string
	}{
		{"source driver", executionDatabase{driver: "postgres", migrationProject: "project-a"}, "requires -db-driver mysql"},
		{"explicit project", executionDatabase{driver: "mysql", migrationProject: " project-a"}, "exact project ID"},
		{"published target DSN", executionDatabase{driver: "mysql", migrationProject: "project-a", postgresMigration: "installer-only"}, "MANTIS_EXECUTION_POSTGRES_DSN"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			err := tt.db.administer(t.Context(), migrationPlanAction, &out)
			if err == nil || !strings.Contains(err.Error(), tt.want) || out.Len() != 0 {
				t.Fatalf("expected closed plan configuration matching %q: %v", tt.want, err)
			}
		})
	}
}

func testMySQLPostgresMigrationPlan(t *testing.T, source, target *sql.DB, project, root, child string) {
	t.Helper()
	mysqlDSN := os.Getenv("MANTIS_EXECUTION_TEST_MIGRATION_PLAN_MYSQL_READER_DSN")
	postgresDSN := os.Getenv("MANTIS_EXECUTION_TEST_MIGRATION_PLAN_POSTGRES_READER_DSN")
	if mysqlDSN == "" || postgresDSN == "" {
		t.Skip("requires separate SELECT-only MySQL and verified-TLS PostgreSQL fixture readers")
	}
	ctx := t.Context()
	cfg, err := mysql.ParseDSN(mysqlDSN)
	if err != nil {
		t.Fatal("invalid MySQL reader fixture DSN")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || host != "127.0.0.1" || cfg.Net != "tcp" || !strings.HasPrefix(cfg.DBName, "mantis_test_") {
		t.Fatal("requires a MySQL reader DSN for the isolated loopback fixture")
	}
	myRead, err := executionstorage.ConnectMySQL(ctx, mysqlDSN, false)
	if err != nil {
		t.Fatal("connect MySQL SELECT-only fixture role")
	}
	defer myRead.Close()
	pgRead := guardedPostgresReleaseConnection(t, postgresDSN)
	myExec := func(query string, args ...any) {
		t.Helper()
		if _, err := source.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	pgExec := func(query string, args ...any) {
		t.Helper()
		if _, err := target.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	var sourceDB, sourceOwner, sourceReader string
	if err := source.QueryRowContext(ctx, `SELECT DATABASE(), CURRENT_USER()`).Scan(&sourceDB, &sourceOwner); err != nil {
		t.Fatal(err)
	}
	if err := myRead.QueryRowContext(ctx, `SELECT CURRENT_USER()`).Scan(&sourceReader); err != nil || sourceReader == sourceOwner || cfg.DBName != sourceDB {
		t.Fatal("requires a different MySQL reader on the same source fixture")
	}
	var targetDB, targetOwner, readDB, targetReader string
	if err := target.QueryRowContext(ctx, `SELECT current_database(), current_user`).Scan(&targetDB, &targetOwner); err != nil {
		t.Fatal(err)
	}
	if err := pgRead.QueryRowContext(ctx, `SELECT current_database(), current_user`).Scan(&readDB, &targetReader); err != nil ||
		readDB != targetDB || targetReader == targetOwner {
		t.Fatal("requires a different PostgreSQL reader on the same target fixture")
	}
	role := pgx.Identifier{targetReader}.Sanitize()
	pgExec(`GRANT USAGE ON SCHEMA mantis_execution TO ` + role)
	pgExec(`GRANT SELECT ON ALL TABLES IN SCHEMA mantis_execution TO ` + role)
	// No-op DML cannot change fixture data even if grants were configured incorrectly.
	_, err = myRead.ExecContext(ctx, `UPDATE runs SET status = status WHERE 1 = 0`)
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1142 && mysqlErr.Number != 1143 {
		t.Fatalf("fixture requires MySQL SELECT-only grants: %v", err)
	}
	_, err = pgRead.ExecContext(ctx, `UPDATE mantis_execution.runs SET status = status WHERE FALSE`)
	var postgresErr *pgconn.PgError
	if !errors.As(err, &postgresErr) || postgresErr.Code != "42501" {
		t.Fatalf("fixture requires PostgreSQL SELECT-only grants: %v", err)
	}

	db := executionDatabase{driver: "mysql", mysql: mysqlDSN, postgres: postgresDSN,
		migrationProject: project, postgresMigration: "installer DSN must never be used"}
	const removed = "nested-family-removed"
	myExec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at)
		VALUES (?, 'plan_deleted', ?, ?, '2026-11-10 08:31:02.345')`, project, strings.Repeat("d", 64), removed)
	defer myExec(`DELETE FROM run_dispatch_keys WHERE project_id = ? AND dispatch_key = 'plan_deleted'`, project)

	read := func() (executionstorage.MySQLPostgresMigrationPlan, string) {
		t.Helper()
		var out bytes.Buffer
		if err := db.administer(ctx, migrationPlanAction, &out); err != nil {
			t.Fatal(err)
		}
		var plan executionstorage.MySQLPostgresMigrationPlan
		if err := json.Unmarshal(out.Bytes(), &plan); err != nil {
			t.Fatal(err)
		}
		return plan, out.String()
	}
	reject := func(want string) {
		t.Helper()
		var out bytes.Buffer
		err := db.administer(ctx, migrationPlanAction, &out)
		if err == nil || !strings.Contains(err.Error(), want) || out.Len() != 0 {
			t.Fatalf("expected refusal matching %q and no migration plan: %v", want, err)
		}
	}

	plan, first := read()
	want := executionstorage.MySQLPostgresMigrationPlanCounts{ProjectMembers: 1, WorkflowIDs: 3, PresentDispatches: 1,
		SealedDispatches: 1, DeletedDispatches: 1, UnkeyedRoots: 1, ChildRuns: 5, Nodes: 5, Logs: 7, Artifacts: 1}
	if plan.Kind != "mysql-postgres-migration-plan" || plan.Version != 1 || plan.ProjectID != project ||
		plan.Scope != "settled-project-run-history" || !plan.ReadOnly || plan.SourceWriterFreeze != "required-before-staging" ||
		plan.TargetActivation != "outside-preflight" || plan.SourceDigestFormat != "sha256/mysql-project-plan-v1" || plan.Counts != want {
		t.Fatalf("invalid read-only migration plan: %+v", plan)
	}
	if digest, err := hex.DecodeString(plan.SourceSHA256); err != nil || len(digest) != 32 {
		t.Fatal("migration plan is missing a SHA-256 source fingerprint")
	}
	for _, withheld := range []string{root, child, removed, "nested_root", "nested-stage-root-workflow", "fixture nested approval", "fixture-owner-secret", mysqlDSN, postgresDSN} {
		if strings.Contains(first, withheld) {
			t.Fatal("migration plan contained a private database value")
		}
	}
	checked, err := executionstorage.PlanMySQLFrozenProjectInPostgres(ctx, myRead, pgRead, project, func(ctx context.Context, tx *sql.Tx) error {
		var readOnly string
		if err := tx.QueryRowContext(ctx, `SHOW transaction_read_only`).Scan(&readOnly); err != nil {
			return err
		}
		if readOnly != "on" {
			return errors.New("migration plan target transaction was writable")
		}
		return repo.CheckPostgresExecutionCatalog(ctx, tx)
	})
	if err != nil || checked != plan {
		t.Fatalf("storage and CLI returned different read-only plans: %v", err)
	}
	if _, repeated := read(); repeated != first {
		t.Fatal("unchanged project produced a different machine receipt")
	}
	if err := db.administer(ctx, migrationPlanAction, auditShortWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("migration plan accepted a partial receipt write: %v", err)
	}
	myExec(`UPDATE run_logs SET payload = JSON_SET(payload, '$.message', 'private-plan-fixture-content') WHERE run_id = ? AND seq = 3`, child)
	changed, changedOutput := read()
	if changed.Counts != plan.Counts || changed.SourceSHA256 == plan.SourceSHA256 || strings.Contains(changedOutput, "private-plan-fixture-content") {
		t.Fatal("plan fingerprint did not detect a private source mutation at the same row count")
	}
	myExec(`UPDATE run_logs SET payload = JSON_REMOVE(payload, '$.message') WHERE run_id = ? AND seq = 3`, child)
	myExec(`UPDATE runs SET snapshot = JSON_SET(snapshot, '$.collaborationMode', 'group') WHERE id = ?`, child)
	reject("unsupported group or physical workspace binding")
	myExec(`UPDATE runs SET snapshot = JSON_REMOVE(snapshot, '$.collaborationMode') WHERE id = ?`, child)
	myExec(`INSERT INTO runs (id, status, quota_parent_run_id) VALUES ('outside-migration-plan', 'succeeded', ?)`, root)
	reject("external or inexact inbound parent or workspace reference")
	myExec(`DELETE FROM runs WHERE id = 'outside-migration-plan'`)
	myExec(`UPDATE runs SET status = 'running' WHERE id = ?`, child)
	reject("active or uncleared execution or cleanup work")
	myExec(`UPDATE runs SET status = 'succeeded' WHERE id = ?`, child)
	pgExec(`INSERT INTO mantis_execution.runs (id, execution_context)
		VALUES ('outside-migration-plan', jsonb_build_object('projectId', $1::text))`, project)
	reject("already contains history for the frozen source project")
	pgExec(`DELETE FROM mantis_execution.runs WHERE id = 'outside-migration-plan'`)
	pgExec(`INSERT INTO mantis_execution.runs (id) VALUES ($1)`, child)
	reject("already contains the source run")
	pgExec(`DELETE FROM mantis_execution.runs WHERE id = $1`, child)
	pgExec(`INSERT INTO mantis_execution.runs (id, quota_parent_run_id) VALUES ('outside-migration-plan', $1)`, child)
	reject("existing inbound run family reference")
	pgExec(`DELETE FROM mantis_execution.runs WHERE id = 'outside-migration-plan'`)
	if _, restored := read(); restored != first {
		t.Fatal("failed plans changed source evidence or target prerequisites")
	}
	for _, table := range []string{"runs", "run_dispatch_keys", "run_nodes", "run_events", "run_logs", "run_telemetry",
		"run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks", "runner_tasks"} {
		var count int
		if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.`+table+`
			WHERE to_jsonb(`+table+`)::text LIKE '%nested-family-%' OR to_jsonb(`+table+`)::text LIKE '%nested-stage-project%'`).Scan(&count); err != nil || count != 0 {
			t.Fatalf("preflight changed target %s: %d (%v)", table, count, err)
		}
	}
}
