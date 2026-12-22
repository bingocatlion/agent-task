// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	"github.com/jackc/pgx/v5"
)

func testPostgresMigrationStage(t *testing.T, source *sql.DB, actor int64, tail []byte) {
	t.Helper()
	config := executionDatabase{driver: "postgres",
		postgres:          os.Getenv("MANTIS_EXECUTION_TEST_STAGE_POSTGRES_RUNTIME_DSN"),
		postgresMigration: os.Getenv("MANTIS_EXECUTION_TEST_STAGE_POSTGRES_MIGRATOR_DSN"),
	}
	if config.postgres == "" || config.postgresMigration == "" {
		t.Skip("requires separate verified-TLS PostgreSQL fixture migrator/runtime DSNs")
	}
	ctx := t.Context()
	target := guardedPostgresReleaseConnection(t, config.postgresMigration)
	runtime := guardedPostgresReleaseConnection(t, config.postgres)
	var targetDB, migratorRole, runtimeDB, runtimeRole string
	if err := target.QueryRowContext(ctx, `SELECT current_database(), current_user`).Scan(&targetDB, &migratorRole); err != nil {
		t.Fatal(err)
	}
	if err := runtime.QueryRowContext(ctx, `SELECT current_database(), current_user`).Scan(&runtimeDB, &runtimeRole); err != nil {
		t.Fatal(err)
	}
	if targetDB != runtimeDB || runtimeRole == migratorRole {
		t.Fatal("stage fixture requires distinct roles on the same PostgreSQL database")
	}
	var initialized bool
	if err := target.QueryRowContext(ctx, `SELECT to_regnamespace('mantis_execution') IS NOT NULL`).Scan(&initialized); err != nil || initialized {
		t.Fatalf("PostgreSQL stage fixture must begin without an execution schema: %v", err)
	}
	if err := config.administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	pgExec := func(query string, args ...any) {
		t.Helper()
		if _, err := target.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	myExec := func(query string, args ...any) {
		t.Helper()
		if _, err := source.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	role := pgx.Identifier{runtimeRole}.Sanitize()
	pgExec(`GRANT USAGE ON SCHEMA mantis_execution TO ` + role)
	pgExec(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mantis_execution TO ` + role)
	pgExec(`GRANT USAGE ON ALL SEQUENCES IN SCHEMA mantis_execution TO ` + role)
	pgExec(`REVOKE INSERT, UPDATE, DELETE ON mantis_execution.mantis_execution_schema_history FROM ` + role)
	pgExec(`REVOKE ALL ON mantis_execution.execution_migration_batches FROM ` + role)
	pgExec(`REVOKE ALL ON mantis_execution.execution_migration_cutover FROM ` + role)
	pgExec(`GRANT EXECUTE ON FUNCTION mantis_execution.execution_migration_runtime_allowed() TO ` + role)
	for _, statement := range postgresFailureFixtureRuntimeGrants(role) {
		pgExec(statement)
	}
	pgExec(`INSERT INTO mantis_execution.users (id, login_name) VALUES ($1, 'fixture-owner-secret'), ($2, 'fixture-viewer-secret')`, actor, stageViewerID)
	pgExec(`INSERT INTO mantis_execution.projects (id, owner_user_id, payload) VALUES
		('stage-project', $1, '{"workflowId":"stage-workflow","id":"stage-project"}'::jsonb)`, actor)
	pgExec(`INSERT INTO mantis_execution.project_members (project_id, user_id, role) VALUES ('stage-project', $1, 'viewer')`, stageViewerID)
	pgExec(`INSERT INTO mantis_execution.issues (id, project_id, payload) VALUES ('stage-issue', 'stage-project', '{}'::jsonb)`)
	pgExec(`INSERT INTO mantis_execution.workflows (id, version, revision, status, payload) VALUES ('stage-workflow', 2, 2, 'published', $1::jsonb)`, stageCurrentWorkflow)
	pgExec(`INSERT INTO mantis_execution.definition_revisions (id, kind, entity_id, version, revision, payload) VALUES
		('stage-original-revision', 'workflow', 'stage-workflow', 1, 1, $1::jsonb)`, stageOriginalRevision)

	// The first binary part spans the native chunk size; the second preserves the
	// short original binary bytes used by the standalone source-reader fixture.
	firstChunk := bytes.Repeat([]byte{0, 0xa1, 0xff, 0x24}, runstore.ArtifactChunkBytes/4)
	actual := sha256.New()
	_, _ = actual.Write(firstChunk)
	_, _ = actual.Write(tail)
	digest := hex.EncodeToString(actual.Sum(nil))
	myExec(`UPDATE run_artifact_blobs SET size = ?, digest = ? WHERE run_id = 'stage-legacy-run' AND id = 'stage-blob'`, len(firstChunk)+len(tail), digest)
	myExec(`UPDATE run_artifact_blob_chunks SET data = ? WHERE run_id = 'stage-legacy-run' AND blob_id = 'stage-blob' AND sequence = 0`, firstChunk)
	myExec(`INSERT INTO run_artifact_blob_chunks (run_id, blob_id, sequence, data) VALUES ('stage-legacy-run', 'stage-blob', 1, ?)`, tail)

	stage := func() (executionstorage.PostgresMigrationStageReceipt, error) {
		return executionstorage.StageMySQLSettledRootInPostgres(ctx, source, target, "stage-project", "stage_original")
	}
	reject := func(want string) {
		t.Helper()
		receipt, err := stage()
		if err == nil || !strings.Contains(err.Error(), want) || receipt.RunID != "" {
			t.Fatalf("expected closed PostgreSQL stage matching %q with no committed receipt: %v", want, err)
		}
	}
	assertAbsent := func() {
		t.Helper()
		for _, table := range []string{"runs", "run_dispatch_keys", "run_nodes", "run_events", "run_logs", "run_telemetry", "run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks", "runner_tasks"} {
			var rows int
			if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.`+table).Scan(&rows); err != nil || rows != 0 {
				t.Fatalf("stage left rows in %s: %d (%v)", table, rows, err)
			}
		}
	}

	pgExec(`UPDATE mantis_execution.users SET login_name = 'fixture-wrong-owner' WHERE id = $1`, actor)
	reject("mismatched account ID, login, or platform role")
	pgExec(`UPDATE mantis_execution.users SET login_name = 'fixture-owner-secret' WHERE id = $1`, actor)
	pgExec(`UPDATE mantis_execution.project_members SET role = 'member' WHERE project_id = 'stage-project'`)
	reject("mismatched project membership")
	pgExec(`UPDATE mantis_execution.project_members SET role = 'viewer' WHERE project_id = 'stage-project'`)
	pgExec(`UPDATE mantis_execution.definition_revisions SET payload = jsonb_set(payload, '{payload,status}', '"archived"') WHERE id = 'stage-original-revision'`)
	reject("mismatched original workflow revision")
	pgExec(`UPDATE mantis_execution.definition_revisions SET payload = $1::jsonb WHERE id = 'stage-original-revision'`, stageOriginalRevision)
	pgExec(`UPDATE mantis_execution.issues SET project_id = 'unrelated' WHERE id = 'stage-issue'`)
	reject("mismatched linked issue scope")
	pgExec(`UPDATE mantis_execution.issues SET project_id = 'stage-project' WHERE id = 'stage-issue'`)
	pgExec(`INSERT INTO mantis_execution.runs (id, status, revision) VALUES ('stage-legacy-run', 'failed', 777)`)
	reject("already contains the source run")
	var originalRevision int
	if err := target.QueryRowContext(ctx, `SELECT revision FROM mantis_execution.runs WHERE id = 'stage-legacy-run'`).Scan(&originalRevision); err != nil || originalRevision != 777 {
		t.Fatalf("staging modified an existing PostgreSQL run: %v", err)
	}
	pgExec(`DELETE FROM mantis_execution.runs WHERE id = 'stage-legacy-run'`)
	assertAbsent()

	// This fixture CHECK rejects the second chunk after earlier rows and the
	// first chunk were inserted. PostgreSQL must roll all staged data back.
	pgExec(`ALTER TABLE mantis_execution.run_artifact_blob_chunks ADD CONSTRAINT fixture_stage_late_chunk CHECK (sequence <> 1)`)
	reject("insert verified PostgreSQL artifact chunk (PostgreSQL SQLSTATE 23514)")
	pgExec(`ALTER TABLE mantis_execution.run_artifact_blob_chunks DROP CONSTRAINT fixture_stage_late_chunk`)
	assertAbsent()

	// A nontransactional sequence used only by the fixture records both late
	// inserts even when the source's final InnoDB audit aborts the stage.
	pgExec(`CREATE SEQUENCE mantis_execution.fixture_stage_insert_probe`)
	pgExec(`CREATE FUNCTION mantis_execution.fixture_stage_chunk_probe() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF current_setting('transaction_isolation') <> 'serializable' THEN RAISE EXCEPTION 'fixture expected serializable staging'; END IF;
			IF (SELECT COUNT(*) FROM mantis_execution.run_logs WHERE run_id = NEW.run_id) <> 3 THEN RAISE EXCEPTION 'fixture expected staged run logs'; END IF;
			PERFORM nextval('mantis_execution.fixture_stage_insert_probe');
			RETURN NEW;
		END; $$`)
	pgExec(`CREATE TRIGGER fixture_stage_chunk_probe AFTER INSERT ON mantis_execution.run_artifact_blob_chunks
		FOR EACH ROW EXECUTE FUNCTION mantis_execution.fixture_stage_chunk_probe()`)
	myExec(`ALTER TABLE project_members ENGINE=MyISAM`)
	receipt, sourceErr := stage()
	myExec(`ALTER TABLE project_members ENGINE=InnoDB`)
	if sourceErr == nil || !strings.Contains(sourceErr.Error(), "InnoDB source tables") || receipt.RunID != "" {
		t.Fatalf("expected source snapshot refusal after staging target rows: %v", sourceErr)
	}
	var inserted int
	var called bool
	if err := target.QueryRowContext(ctx, `SELECT last_value, is_called FROM mantis_execution.fixture_stage_insert_probe`).Scan(&inserted, &called); err != nil || !called || inserted != 2 {
		t.Fatalf("source failure did not occur after both PostgreSQL chunk inserts: %d %t (%v)", inserted, called, err)
	}
	pgExec(`DROP TRIGGER fixture_stage_chunk_probe ON mantis_execution.run_artifact_blob_chunks`)
	pgExec(`DROP FUNCTION mantis_execution.fixture_stage_chunk_probe()`)
	pgExec(`DROP SEQUENCE mantis_execution.fixture_stage_insert_probe`)
	assertAbsent()
	var unchangedRun, unchangedFingerprint string
	if err := source.QueryRowContext(ctx, `SELECT run_id, fingerprint FROM run_dispatch_keys WHERE project_id = 'stage-project' AND dispatch_key = 'stage_original'`).
		Scan(&unchangedRun, &unchangedFingerprint); err != nil || unchangedRun != "stage-legacy-run" || unchangedFingerprint != strings.Repeat("c", 64) {
		t.Fatalf("failed staging altered the original source dispatch: %v", err)
	}

	receipt, err := stage()
	if err != nil || receipt.ProjectID != "stage-project" || receipt.DispatchKey != "stage_original" || receipt.RunID != "stage-legacy-run" ||
		receipt.Fingerprint != strings.Repeat("c", 64) || receipt.Nodes != 2 || receipt.Events != 1 || receipt.Logs != 3 || receipt.Telemetry != 1 || receipt.Artifacts != 2 {
		t.Fatalf("invalid committed stage receipt: %+v (%v)", receipt, err)
	}
	store, err := config.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	lookup, err := store.RunForDispatch(receipt.ProjectID, receipt.DispatchKey, "")
	if err != nil || lookup.ID != receipt.RunID || lookup.Status != "succeeded" || lookup.WorkflowSnapshot.Version != 1 || lookup.Nodes["legacy-gate"] == nil ||
		lookup.Nodes["legacy-gate"].Approval != nil || lookup.Nodes["structured-gate"] == nil || lookup.Nodes["structured-gate"].Approval == nil ||
		lookup.Nodes["structured-gate"].Approval.UserID != actor || lookup.Nodes["structured-gate"].Approval.Login != "fixture-original-actor" {
		t.Fatalf("normal dispatch lookup lost the original root or decisions: %v", err)
	}
	if replay, err := store.RunForDispatch(receipt.ProjectID, receipt.DispatchKey, receipt.Fingerprint); err != nil || replay.ID != receipt.RunID {
		t.Fatalf("original fingerprint did not replay the same PostgreSQL receipt: %v", err)
	}
	if _, err := store.RunForDispatch(receipt.ProjectID, receipt.DispatchKey, strings.Repeat("d", 64)); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("changed fingerprint was not rejected after stage: %v", err)
	}
	access, found, err := store.RunAccess(receipt.RunID)
	if err != nil || !found || access.ProjectID != receipt.ProjectID || access.ResponsibleUserID != actor {
		t.Fatalf("original linked-issue scope changed after stage: %+v (%v)", access, err)
	}
	state, exists := store.RunState(receipt.RunID)
	if !exists || len(state.Events) != 1 || state.Events[0].ID != "evt-original" {
		t.Fatal("ordinary run state did not retain the original event")
	}
	page, err := store.QueryRunTelemetry(receipt.RunID, "legacy-gate", "", 12, 0, true, false, 1)
	if err != nil || len(page.Events) != 1 || page.Sequence != 13 || page.NextAfter != 13 || page.NextBefore != 13 || page.HasMore {
		t.Fatalf("ordinary telemetry page lost the original cursor or row: rows=%d sequence=%d nextAfter=%d nextBefore=%d hasMore=%t (%v)",
			len(page.Events), page.Sequence, page.NextAfter, page.NextBefore, page.HasMore, err)
	}
	if event := page.Events[0]; event.ID != "obs-original" || event.RunID != receipt.RunID || event.NodeID != "legacy-gate" ||
		event.Sequence != 13 || event.Name != "gate.approved" {
		t.Fatal("ordinary telemetry page did not retain the original observation identity")
	}
	verifyPostgresMigrationLogPages(t, store, receipt.RunID)
	artifact, body, err := store.OpenArtifactContent(ctx, receipt.RunID, "stage-binary")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	fullDigest := sha256.New()
	n, err := io.Copy(fullDigest, body)
	if err != nil || n != int64(len(firstChunk)+len(tail)) || artifact.BlobID != "stage-blob" || artifact.SHA256 != digest || hex.EncodeToString(fullDigest.Sum(nil)) != digest {
		t.Fatalf("normal PostgreSQL artifact read changed the full blob: %v", err)
	}
	if _, err := body.Seek(int64(len(firstChunk)-1), io.SeekStart); err != nil {
		t.Fatal(err)
	}
	ranged, err := io.ReadAll(body)
	if err != nil || !bytes.Equal(ranged, append([]byte{firstChunk[len(firstChunk)-1]}, tail...)) {
		t.Fatalf("normal PostgreSQL artifact range changed across the chunk boundary: %v", err)
	}
	_, inline, err := store.OpenArtifactContent(ctx, receipt.RunID, "stage-inline")
	if err != nil {
		t.Fatal(err)
	}
	defer inline.Close()
	if contents, err := io.ReadAll(inline); err != nil || string(contents) != "fixture-deliverable-旧" {
		t.Fatalf("original inline artifact changed: %v", err)
	}
	reject("already contains the source run")
	var taskCount int
	if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.runner_tasks`).Scan(&taskCount); err != nil || taskCount != 0 {
		t.Fatalf("historical staging created target Runner work: %d (%v)", taskCount, err)
	}
	t.Run("frozen_project", func(t *testing.T) { testPostgresFrozenProjectMigrationStage(t, source, target, store, actor) })
	t.Run("nested_run_families", func(t *testing.T) { testPostgresFrozenRunFamilies(t, source, target, store, actor) })
}

func verifyPostgresMigrationLogPages(t *testing.T, timeline runstore.Timeline, runID string) {
	t.Helper()
	latest, err := timeline.QueryRunLogs(runID, "", 0, 0, false, false, 2)
	if err != nil || latest.Sequence != 31 || !latest.HasMore || latest.NextBefore != 17 || latest.NextAfter != 24 ||
		len(latest.Logs) != 2 || latest.Logs[0].Sequence != 17 || latest.Logs[0].ID != "old-log-17" ||
		latest.Logs[1].Sequence != 24 || latest.Logs[1].ID != "old-log-24" {
		t.Fatalf("normal PostgreSQL newest logs lost original rows or cursors: %v", err)
	}
	older, err := timeline.QueryRunLogs(runID, "", 0, latest.NextBefore, false, true, 2)
	if err != nil || older.Sequence != 31 || older.HasMore || older.NextBefore != 3 || older.NextAfter != 3 || len(older.Logs) != 1 {
		t.Fatalf("normal PostgreSQL backward logs page lost the historical gap: %v", err)
	}
	if log := older.Logs[0]; log.ID != "old-log-3" || log.Sequence != 3 || log.Body != "fixture old log body 旧" ||
		log.Context.RunID != "" || log.Context.ProjectID != "" || log.Context.NodeID != "legacy-gate" {
		t.Fatal("normal PostgreSQL backward page rewrote the retained legacy payload")
	}
	forward, err := timeline.QueryRunLogs(runID, "legacy-gate", older.NextAfter, 0, true, false, 2)
	if err != nil || forward.Sequence != 31 || forward.HasMore || forward.NextBefore != 24 || forward.NextAfter != 24 || len(forward.Logs) != 1 ||
		forward.Logs[0].ID != "old-log-24" || forward.Logs[0].Context.RunID != runID || forward.Logs[0].Context.ProjectID != "stage-project" ||
		forward.Logs[0].Context.NodeID != "legacy-gate" || forward.Logs[0].Body != "fixture newest retained log body" {
		t.Fatalf("normal PostgreSQL forward log page lost original filtered scope or payload: %v", err)
	}
	empty, err := timeline.QueryRunLogs(runID, "", forward.NextAfter, 0, true, false, 2)
	if err != nil || empty.Sequence != 31 || empty.HasMore || len(empty.Logs) != 0 {
		t.Fatalf("normal PostgreSQL log page changed the high-water mark after the last retained row: %v", err)
	}
}
