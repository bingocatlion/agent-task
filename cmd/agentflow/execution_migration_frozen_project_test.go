// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"database/sql"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
)

func testPostgresFrozenProjectMigrationStage(t *testing.T, source, target *sql.DB, store *repo.Store, actor int64) {
	t.Helper()
	ctx := t.Context()
	const project = "frozen-stage-project"
	const frozen = `{"id":"frozen-stage-workflow","projectId":"frozen-stage-project","version":1,"revision":1,"status":"published","nodes":[{"id":"root-step","type":"approval"}]}`
	const head = `{"id":"frozen-stage-workflow","projectId":"frozen-stage-project","version":2,"revision":2,"status":"published","nodes":[{"id":"root-step","type":"approval"}]}`
	const revision = `{"id":"frozen-stage-revision","kind":"workflow","entityId":"frozen-stage-workflow","version":1,"revision":1,"payload":` + frozen + `}`
	earlierFingerprint := strings.Repeat("e", 64)
	laterFingerprint := strings.Repeat("f", 64)
	deletedFingerprint := strings.Repeat("d", 64)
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
	myExec(`INSERT INTO projects (id, owner_user_id, payload) VALUES ('frozen-stage-project', ?, '{"id":"frozen-stage-project","workflowId":"frozen-stage-workflow"}')`, actor)
	myExec(`INSERT INTO project_members (project_id, user_id, role) VALUES ('frozen-stage-project', ?, 'viewer')`, stageViewerID)
	myExec(`INSERT INTO issues (id, project_id, payload) VALUES ('frozen-stage-issue', 'frozen-stage-project', '{}')`)
	myExec(`INSERT INTO workflows (id, version, revision, status, payload) VALUES ('frozen-stage-workflow', 2, 2, 'published', ?)`, head)
	myExec(`INSERT INTO definition_revisions (id, kind, entity_id, version, revision, payload) VALUES
		('frozen-stage-revision', 'workflow', 'frozen-stage-workflow', 1, 1, ?)`, revision)
	myExec(`INSERT INTO runs (id, workflow_id, status, admission_state, revision, snapshot, execution_context, log_sequence, created_at, updated_at) VALUES
		('frozen-earlier-root', 'frozen-stage-workflow', 'succeeded', 'released', 5, ?,
			JSON_OBJECT('projectId', 'frozen-stage-project', 'responsibleUserId', CAST(? AS SIGNED)), 7, '2026-11-02 01:10:01.123', '2026-11-02 02:15:02.450'),
		('frozen-later-root', 'frozen-stage-workflow', 'failed', 'released', 8, ?,
			JSON_OBJECT('issueId', 'frozen-stage-issue', 'responsibleUserId', CAST(? AS SIGNED)), 16, '2026-11-02 01:11:04.875', '2026-11-02 03:16:03.321')`, frozen, actor, frozen, actor)
	myExec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES
		('frozen-earlier-root', 'root-step', 'succeeded', 1, '{"nodeId":"root-step","status":"succeeded","attempt":1}'),
		('frozen-later-root', 'root-step', 'failed', 2, '{"nodeId":"root-step","status":"failed","attempt":2}')`)
	myExec(`INSERT INTO run_logs (run_id, seq, payload) VALUES
		('frozen-earlier-root', 3, '{"id":"frozen-log-3","sequence":3,"context":{"runId":"frozen-earlier-root","nodeId":"root-step"}}'),
		('frozen-later-root', 11, '{"id":"frozen-log-11","sequence":11,"context":{"runId":"frozen-later-root","projectId":"frozen-stage-project"}}')`)
	myExec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at) VALUES
		('frozen-stage-project', 'a_sealed', '', '', '2026-11-02 01:00:00.123'),
		('frozen-stage-project', 'b_deleted', ?, 'frozen-deleted-run', '2026-11-02 01:01:00.456'),
		('frozen-stage-project', 'c_earlier', ?, 'frozen-earlier-root', '2026-11-02 01:10:01.123'),
		('frozen-stage-project', 'z_later', ?, 'frozen-later-root', '2026-11-02 01:11:04.875')`, deletedFingerprint, earlierFingerprint, laterFingerprint)
	myExec(`INSERT INTO runs (id, workflow_id, status, quota_project_id, admission_state, revision, snapshot, execution_context,
		telemetry_sequence, log_sequence, created_at, updated_at) VALUES
		('frozen-original-unkeyed-direct', 'frozen-stage-workflow', 'cancelled', 'frozen-stage-project', 'released', 12, ?,
			JSON_OBJECT('projectId', 'frozen-stage-project', 'responsibleUserId', CAST(? AS SIGNED)), 1, 5, '2026-11-02 00:10:01.321', '2026-11-02 02:15:02.789'),
		('frozen-original-unkeyed-linked', 'frozen-stage-workflow', 'succeeded', 'frozen-stage-project', 'released', 15, ?,
			JSON_OBJECT('issueId', 'frozen-stage-issue', 'responsibleUserId', CAST(? AS SIGNED)), 0, 8, '2026-11-02 00:11:04.975', '2026-11-02 03:16:03.654')`,
		frozen, actor, frozen, actor)
	myExec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES
		('frozen-original-unkeyed-direct', 'root-step', 'succeeded', 2,
			JSON_OBJECT('nodeId', 'root-step', 'status', 'succeeded', 'attempt', 2,
				'approval', JSON_OBJECT('userId', CAST(? AS SIGNED), 'login', 'fixture-original-unkeyed-actor', 'attempt', 2, 'reworkCount', 0))),
		('frozen-original-unkeyed-linked', 'root-step', 'succeeded', 1, '{"nodeId":"root-step","status":"succeeded","attempt":1}')`, actor)
	myExec(`INSERT INTO run_events (run_id, seq, event_id, node_id, type, message, payload) VALUES
		('frozen-original-unkeyed-direct', 0, 'unkeyed-event', 'root-step', 'gate.approved', 'fixture approved',
			'{"id":"unkeyed-event","runId":"frozen-original-unkeyed-direct","nodeId":"root-step","type":"gate.approved","message":"fixture approved"}')`)
	myExec(`INSERT INTO run_telemetry (run_id, seq, payload) VALUES ('frozen-original-unkeyed-direct', 1,
		'{"id":"unkeyed-observation","runId":"frozen-original-unkeyed-direct","sequence":1,"name":"gate.approved"}')`)
	myExec(`INSERT INTO run_logs (run_id, seq, payload) VALUES
		('frozen-original-unkeyed-direct', 2, '{"id":"unkeyed-log-2","sequence":2}'),
		('frozen-original-unkeyed-linked', 5, '{"id":"unkeyed-log-5","sequence":5,"context":{"projectId":"frozen-stage-project"}}')`)
	myExec(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, blob_id, content) VALUES
		('frozen-original-unkeyed-artifact', 'frozen-original-unkeyed-direct', 'root-step', 2, 'decision', 'decision.md', 'text/markdown', '', 'fixture unkeyed approval')`)
	myExec(`INSERT INTO runs (id, workflow_id, status, quota_project_id, admission_state, revision, snapshot, execution_context,
		log_sequence, created_at, updated_at) VALUES
		('frozen-ownerless-absent', 'frozen-stage-workflow', 'succeeded', 'frozen-stage-project', 'released', 18, ?,
			JSON_OBJECT('projectId', 'frozen-stage-project'), 9, '2026-11-02 00:12:01.321', '2026-11-02 02:17:02.789'),
		('frozen-ownerless-null', 'frozen-stage-workflow', 'succeeded', 'frozen-stage-project', 'released', 19, ?,
			JSON_OBJECT('projectId', 'frozen-stage-project', 'responsibleUserId', NULL), 10, '2026-11-02 00:13:01.321', '2026-11-02 02:18:02.789'),
		('frozen-ownerless-zero', 'frozen-stage-workflow', 'succeeded', 'frozen-stage-project', 'released', 20, ?,
			JSON_OBJECT('issueId', 'frozen-stage-issue', 'responsibleUserId', 0), 11, '2026-11-02 00:14:01.321', '2026-11-02 02:19:02.789')`, frozen, frozen, frozen)
	myExec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES
		('frozen-ownerless-absent', 'root-step', 'succeeded', 1, '{"nodeId":"root-step","status":"succeeded","attempt":1}'),
		('frozen-ownerless-null', 'root-step', 'succeeded', 1, '{"nodeId":"root-step","status":"succeeded","attempt":1}'),
		('frozen-ownerless-zero', 'root-step', 'succeeded', 1, '{"nodeId":"root-step","status":"succeeded","attempt":1}')`)
	myExec(`INSERT INTO run_logs (run_id, seq, payload) VALUES
		('frozen-ownerless-absent', 2, '{"id":"absent-owner-log","sequence":2}'),
		('frozen-ownerless-null', 4, '{"id":"null-owner-log","sequence":4}'),
		('frozen-ownerless-zero', 6, '{"id":"zero-owner-log","sequence":6}')`)

	pgExec(`INSERT INTO mantis_execution.projects (id, owner_user_id, payload) VALUES
		('frozen-stage-project', $1, '{"workflowId":"frozen-stage-workflow","id":"frozen-stage-project"}'::jsonb)`, actor)
	pgExec(`INSERT INTO mantis_execution.project_members (project_id, user_id, role) VALUES ('frozen-stage-project', $1, 'viewer')`, stageViewerID)
	pgExec(`INSERT INTO mantis_execution.issues (id, project_id, payload) VALUES ('frozen-stage-issue', 'frozen-stage-project', '{}'::jsonb)`)
	pgExec(`INSERT INTO mantis_execution.workflows (id, version, revision, status, payload) VALUES ('frozen-stage-workflow', 2, 2, 'published', $1::jsonb)`, head)
	pgExec(`INSERT INTO mantis_execution.definition_revisions (id, kind, entity_id, version, revision, payload) VALUES
		('frozen-stage-revision', 'workflow', 'frozen-stage-workflow', 1, 1, $1::jsonb)`, revision)
	pgExec(`INSERT INTO mantis_execution.users (id, login_name) VALUES (42, 'fixture-frozen-nonmember')`)
	stage := func() (executionstorage.PostgresProjectMigrationStageReceipt, error) {
		return executionstorage.StageMySQLFrozenProjectInPostgres(ctx, source, target, project)
	}
	reject := func(want string) {
		t.Helper()
		receipt, err := stage()
		if err == nil || !strings.Contains(err.Error(), want) || receipt.ProjectID != "" || len(receipt.Roots) != 0 ||
			len(receipt.UnkeyedRunIDs) != 0 || receipt.Sealed != 0 || receipt.Deleted != 0 {
			t.Fatalf("expected closed atomic project stage matching %q: %v", want, err)
		}
	}
	assertEmpty := func() {
		t.Helper()
		var count int
		if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.run_dispatch_keys WHERE project_id = $1`, project).Scan(&count); err != nil || count != 0 {
			t.Fatalf("failed project stage left dispatch receipts: %d (%v)", count, err)
		}
		for _, table := range []struct{ name, column string }{
			{"runs", "id"}, {"run_nodes", "run_id"}, {"run_events", "run_id"}, {"run_logs", "run_id"},
			{"run_telemetry", "run_id"}, {"run_artifacts", "run_id"},
		} {
			if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.`+table.name+` WHERE `+table.column+
				` IN ('frozen-earlier-root', 'frozen-later-root', 'frozen-deleted-run', 'frozen-original-unkeyed-direct', 'frozen-original-unkeyed-linked',
					'frozen-ownerless-absent', 'frozen-ownerless-null', 'frozen-ownerless-zero')`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("failed project stage left %s rows: %d (%v)", table.name, count, err)
			}
		}
	}
	myExec(`INSERT INTO runs (id, status, execution_context) VALUES
		('frozen-missing-user', 'succeeded', '{"issueId":"frozen-stage-issue","responsibleUserId":42}')`)
	reject("lacks its original responsible account identity")
	myExec(`UPDATE runs SET execution_context = '{"issueId":"frozen-stage-issue","responsibleUserId":"0"}' WHERE id = 'frozen-missing-user'`)
	reject("malformed original responsible account identity")
	myExec(`UPDATE runs SET execution_context = '{"issueId":"frozen-stage-issue","responsibleUserId":-1}' WHERE id = 'frozen-missing-user'`)
	reject("malformed original responsible account identity")
	myExec(`DELETE FROM runs WHERE id = 'frozen-missing-user'`)
	myExec(`UPDATE runs SET kind = 'workspace' WHERE id = 'frozen-ownerless-absent'`)
	reject("parent or workspace dependency outside this stage")
	myExec(`UPDATE runs SET kind = NULL WHERE id = 'frozen-ownerless-absent'`)
	myExec(`UPDATE runs SET execution_context = JSON_REMOVE(execution_context, '$.issueId') WHERE id = 'frozen-original-unkeyed-linked'`)
	reject("quota-only project scope unsupported by normal run access")
	myExec(`UPDATE runs SET execution_context = JSON_SET(execution_context, '$.issueId', 'frozen-stage-issue') WHERE id = 'frozen-original-unkeyed-linked'`)
	myExec(`UPDATE runs SET quota_project_id = 'unrelated-frozen-project' WHERE id = 'frozen-original-unkeyed-linked'`)
	reject("conflicting direct, quota, or linked-issue run scope")
	myExec(`UPDATE runs SET quota_project_id = 'frozen-stage-project' WHERE id = 'frozen-original-unkeyed-linked'`)
	myExec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at)
		VALUES ('project-other', 'foreign_unkeyed', ?, 'frozen-original-unkeyed-direct', '2026-11-02 01:00:00.123')`, earlierFingerprint)
	reject("conflicting dispatch registry association")
	myExec(`DELETE FROM run_dispatch_keys WHERE project_id = 'project-other' AND dispatch_key = 'foreign_unkeyed'`)
	myExec(`INSERT INTO runs (id, status, quota_parent_run_id) VALUES ('frozen-unkeyed-child', 'succeeded', 'frozen-original-unkeyed-direct')`)
	reject("external or inexact inbound parent or workspace reference")
	myExec(`DELETE FROM runs WHERE id = 'frozen-unkeyed-child'`)
	assertEmpty()
	myExec(`UPDATE issues SET payload = '{"projectId":"unrelated-frozen-project"}' WHERE id = 'frozen-stage-issue'`)
	reject("conflicting direct, quota, or linked-issue run scope")
	myExec(`UPDATE issues SET payload = '{}' WHERE id = 'frozen-stage-issue'`)
	myExec(`INSERT INTO run_logs (run_id, seq, payload) VALUES ('frozen-deleted-run', 1, '{}')`)
	reject("deleted dispatch with orphan run records")
	myExec(`DELETE FROM run_logs WHERE run_id = 'frozen-deleted-run'`)
	pgExec(`INSERT INTO mantis_execution.runs (id, status, quota_project_id) VALUES ('frozen-target-unkeyed', 'succeeded', 'frozen-stage-project')`)
	reject("already contains history for the frozen source project")
	pgExec(`DELETE FROM mantis_execution.runs WHERE id = 'frozen-target-unkeyed'`)
	assertEmpty()

	// The fixture-only sequence survives transaction rollback and proves the
	// sealed/deleted keys and first root had already been written before the
	// second root's late log constraint rejected the project transaction.
	pgExec(`CREATE SEQUENCE mantis_execution.fixture_project_receipt_probe`)
	pgExec(`CREATE FUNCTION mantis_execution.fixture_project_receipt_probe() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.project_id = 'frozen-stage-project' THEN PERFORM nextval('mantis_execution.fixture_project_receipt_probe'); END IF;
			RETURN NEW;
		END; $$`)
	pgExec(`CREATE TRIGGER fixture_project_receipt_probe AFTER INSERT ON mantis_execution.run_dispatch_keys
		FOR EACH ROW EXECUTE FUNCTION mantis_execution.fixture_project_receipt_probe()`)
	pgExec(`ALTER TABLE mantis_execution.run_logs ADD CONSTRAINT fixture_later_root_late_failure CHECK (run_id <> 'frozen-later-root')`)
	reject("insert original PostgreSQL run log (PostgreSQL SQLSTATE 23514)")
	var writes int
	if err := target.QueryRowContext(ctx, `SELECT last_value FROM mantis_execution.fixture_project_receipt_probe`).Scan(&writes); err != nil || writes != 3 {
		t.Fatalf("late project failure never reached three earlier dispatch writes: %d (%v)", writes, err)
	}
	pgExec(`ALTER TABLE mantis_execution.run_logs DROP CONSTRAINT fixture_later_root_late_failure`)
	assertEmpty()
	pgExec(`CREATE FUNCTION mantis_execution.fixture_project_unkeyed_abort() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.run_id = 'frozen-ownerless-zero' THEN
				IF (SELECT COUNT(*) FROM mantis_execution.run_logs
					WHERE run_id IN ('frozen-original-unkeyed-direct', 'frozen-ownerless-absent', 'frozen-ownerless-null')) <> 3 THEN
					RAISE EXCEPTION 'fixture expected earlier actor and ownerless logs to be staged';
				END IF;
				RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'fixture rejects the last ownerless root log';
			END IF;
			RETURN NEW;
		END; $$`)
	pgExec(`CREATE TRIGGER fixture_project_unkeyed_abort BEFORE INSERT ON mantis_execution.run_logs
		FOR EACH ROW EXECUTE FUNCTION mantis_execution.fixture_project_unkeyed_abort()`)
	reject("insert original PostgreSQL run log (PostgreSQL SQLSTATE 23514)")
	if err := target.QueryRowContext(ctx, `SELECT last_value FROM mantis_execution.fixture_project_receipt_probe`).Scan(&writes); err != nil || writes != 7 {
		t.Fatalf("later ownerless failure did not occur after all original receipt inserts: %d (%v)", writes, err)
	}
	pgExec(`DROP TRIGGER fixture_project_unkeyed_abort ON mantis_execution.run_logs`)
	pgExec(`DROP FUNCTION mantis_execution.fixture_project_unkeyed_abort()`)
	assertEmpty()
	myExec(`ALTER TABLE project_members ENGINE=MyISAM`)
	receipt, sourceErr := stage()
	myExec(`ALTER TABLE project_members ENGINE=InnoDB`)
	if sourceErr == nil || !strings.Contains(sourceErr.Error(), "InnoDB source tables") || receipt.ProjectID != "" {
		t.Fatalf("expected source audit to fail after all target roots were staged: %v", sourceErr)
	}
	if err := target.QueryRowContext(ctx, `SELECT last_value FROM mantis_execution.fixture_project_receipt_probe`).Scan(&writes); err != nil || writes != 11 {
		t.Fatalf("source failure did not occur after all four project receipts were written: %d (%v)", writes, err)
	}
	assertEmpty()
	pgExec(`DROP TRIGGER fixture_project_receipt_probe ON mantis_execution.run_dispatch_keys`)
	pgExec(`DROP FUNCTION mantis_execution.fixture_project_receipt_probe()`)
	pgExec(`DROP SEQUENCE mantis_execution.fixture_project_receipt_probe`)

	receipt, err := stage()
	unkeyed := []string{"frozen-original-unkeyed-direct", "frozen-original-unkeyed-linked", "frozen-ownerless-absent", "frozen-ownerless-null", "frozen-ownerless-zero"}
	if err != nil || receipt.ProjectID != project || receipt.Sealed != 1 || receipt.Deleted != 1 || len(receipt.Roots) != 2 ||
		receipt.Roots[0].RunID != "frozen-earlier-root" || receipt.Roots[1].RunID != "frozen-later-root" || receipt.Roots[0].Logs != 1 || receipt.Roots[1].Logs != 1 ||
		!slices.Equal(receipt.UnkeyedRunIDs, unkeyed) {
		t.Fatalf("invalid atomic frozen-project stage receipt: %+v (%v)", receipt, err)
	}
	assertFrozenProjectMigrationReceipts(t, target, store, project, earlierFingerprint, laterFingerprint, deletedFingerprint)
	assertFrozenProjectUnkeyedRuns(t, target, store, project, actor)
	assertFrozenProjectOwnerlessRuns(t, target, store, project, actor)
	reject("already contains history for the frozen source project")
}

func assertFrozenProjectUnkeyedRuns(t *testing.T, target *sql.DB, store *repo.Store, project string, actor int64) {
	t.Helper()
	var projectKeys, unkeyedKeys int
	if err := target.QueryRowContext(t.Context(), `SELECT COUNT(*) FILTER (WHERE project_id = $1),
		COUNT(*) FILTER (WHERE run_id IN ('frozen-original-unkeyed-direct', 'frozen-original-unkeyed-linked',
			'frozen-ownerless-absent', 'frozen-ownerless-null', 'frozen-ownerless-zero'))
		FROM mantis_execution.run_dispatch_keys`, project).Scan(&projectKeys, &unkeyedKeys); err != nil || projectKeys != 4 || unkeyedKeys != 0 {
		t.Fatalf("unkeyed staging must never invent a registry row: project=%d unkeyed=%d (%v)", projectKeys, unkeyedKeys, err)
	}
	summaries, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: project}, "")
	if err != nil || len(summaries) != 7 {
		t.Fatalf("ordinary scoped listing did not retain both keyed and unkeyed original roots: %v", err)
	}
	listed := make(map[string]bool, len(summaries))
	for _, summary := range summaries {
		listed[summary.ID] = true
	}
	for _, want := range []struct {
		id, status, created, updated, workflowScope, issue string
		revision                                           int
		seq, cursor                                        int64
	}{
		{"frozen-original-unkeyed-direct", "cancelled", "2026-11-02T00:10:01.321Z", "2026-11-02T02:15:02.789Z", project, "", 12, 2, 5},
		{"frozen-original-unkeyed-linked", "succeeded", "2026-11-02T00:11:04.975Z", "2026-11-02T03:16:03.654Z", "", "frozen-stage-issue", 15, 5, 8},
	} {
		if !listed[want.id] {
			t.Fatalf("unkeyed original run %q is missing from scoped listing", want.id)
		}
		run, err := store.RunWithNodes(want.id)
		if err != nil || run.ID != want.id || run.Status != want.status || run.Revision != want.revision || run.WorkflowID != "frozen-stage-workflow" ||
			run.CreatedAt.UTC().Format(time.RFC3339Nano) != want.created || run.UpdatedAt.UTC().Format(time.RFC3339Nano) != want.updated ||
			run.ExecutionContext.ProjectID != want.workflowScope || run.ExecutionContext.IssueID != want.issue || run.ExecutionContext.ResponsibleUserID != actor {
			t.Fatalf("original unkeyed run header changed for %q: %v", want.id, err)
		}
		access, found, err := store.RunAccess(want.id)
		if err != nil || !found || access.ProjectID != project || access.ResponsibleUserID != actor {
			t.Fatalf("normal unkeyed run scope changed for %q: %v", want.id, err)
		}
		logs, err := store.QueryRunLogs(want.id, "", 0, 0, true, false, 2)
		if err != nil || logs.Sequence != want.cursor || len(logs.Logs) != 1 || logs.Logs[0].Sequence != want.seq {
			t.Fatalf("normal unkeyed run log sequence changed for %q: %v", want.id, err)
		}
	}
	const direct = "frozen-original-unkeyed-direct"
	state, ok := store.RunState(direct)
	if !ok || len(state.Events) != 1 || state.Events[0].ID != "unkeyed-event" || state.Nodes["root-step"] == nil ||
		state.Nodes["root-step"].Approval == nil || state.Nodes["root-step"].Approval.UserID != actor ||
		state.Nodes["root-step"].Approval.Login != "fixture-original-unkeyed-actor" {
		t.Fatal("unkeyed run lost its original event or structured approval")
	}
	page, err := store.QueryRunTelemetry(direct, "", "", 0, 0, true, false, 2)
	if err != nil || page.Sequence != 1 || len(page.Events) != 1 || page.Events[0].ID != "unkeyed-observation" {
		t.Fatalf("unkeyed run lost original telemetry: %v", err)
	}
	_, artifact, err := store.OpenArtifactContent(t.Context(), direct, "frozen-original-unkeyed-artifact")
	if err != nil {
		t.Fatal(err)
	}
	defer artifact.Close()
	if content, err := io.ReadAll(artifact); err != nil || string(content) != "fixture unkeyed approval" {
		t.Fatalf("unkeyed run lost its original artifact bytes: %v", err)
	}
}

func assertFrozenProjectOwnerlessRuns(t *testing.T, target *sql.DB, store *repo.Store, project string, actor int64) {
	t.Helper()
	membership, found, err := store.ProjectMembership(project)
	if err != nil || !found || membership.OwnerID != actor || !membership.HasMember(stageViewerID) ||
		membership.HasWritableMember(stageViewerID) || membership.HasMember(42) {
		t.Fatalf("ownerless staging changed the project owner or member ACL: %v", err)
	}
	if _, found := store.User(42); !found {
		t.Fatal("ownerless ACL fixture must have a real nonmember account")
	}
	for _, want := range []struct {
		id, ownerType, ownerValue, direct, issue string
		seq, cursor                              int64
	}{
		{"frozen-ownerless-absent", "", "", project, "", 2, 9},
		{"frozen-ownerless-null", "null", "null", project, "", 4, 10},
		{"frozen-ownerless-zero", "number", "0", "", "frozen-stage-issue", 6, 11},
	} {
		var hasOwner bool
		var ownerType, ownerValue string
		err := target.QueryRowContext(t.Context(), `SELECT execution_context ? 'responsibleUserId',
			COALESCE(jsonb_typeof(execution_context->'responsibleUserId'), ''), COALESCE((execution_context->'responsibleUserId')::text, '')
			FROM mantis_execution.runs WHERE id = $1`, want.id).Scan(&hasOwner, &ownerType, &ownerValue)
		if err != nil || hasOwner != (want.ownerType != "") || ownerType != want.ownerType || ownerValue != want.ownerValue {
			t.Fatalf("raw original owner value changed for %q: %v", want.id, err)
		}
		run, err := store.RunWithNodes(want.id)
		if err != nil || run.ID != want.id || run.Status != "succeeded" || run.ExecutionContext.ResponsibleUserID != 0 ||
			run.ExecutionContext.ProjectID != want.direct || run.ExecutionContext.IssueID != want.issue {
			t.Fatalf("ordinary run read lost the ownerless header for %q: %v", want.id, err)
		}
		access, found, err := store.RunAccess(want.id)
		if err != nil || !found || access.ID != want.id || access.ProjectID != membership.ID || access.ResponsibleUserID != 0 || access.PersonalWorkspace {
			t.Fatalf("ordinary run access for %q must use project ACL without a run owner: %v", want.id, err)
		}
		page, err := store.QueryRunLogs(want.id, "", 0, 0, true, false, 2)
		if err != nil || page.Sequence != want.cursor || len(page.Logs) != 1 || page.Logs[0].Sequence != want.seq {
			t.Fatalf("ordinary ownerless log read lost its original cursor for %q: %v", want.id, err)
		}
	}
}

func assertFrozenProjectMigrationReceipts(t *testing.T, target *sql.DB, store *repo.Store, project, earlier, later, deleted string) {
	t.Helper()
	for _, want := range []struct {
		key, runID, fingerprint, created string
	}{
		{"a_sealed", "", "", "2026-11-02T01:00:00.123Z"},
		{"b_deleted", "frozen-deleted-run", deleted, "2026-11-02T01:01:00.456Z"},
		{"c_earlier", "frozen-earlier-root", earlier, "2026-11-02T01:10:01.123Z"},
		{"z_later", "frozen-later-root", later, "2026-11-02T01:11:04.875Z"},
	} {
		var runID, fingerprint string
		var created time.Time
		err := target.QueryRowContext(t.Context(), `SELECT run_id, fingerprint, created_at FROM mantis_execution.run_dispatch_keys
			WHERE project_id = $1 AND dispatch_key = $2`, project, want.key).Scan(&runID, &fingerprint, &created)
		if err != nil || runID != want.runID || fingerprint != want.fingerprint || created.UTC().Format(time.RFC3339Nano) != want.created {
			t.Fatalf("original frozen dispatch receipt %q changed: %v", want.key, err)
		}
	}
	if _, err := store.RunForDispatch(project, "a_sealed", ""); !errors.Is(err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("sealed key did not retain sealed semantics: %v", err)
	}
	if _, err := store.RunForDispatch(project, "b_deleted", deleted); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("original deleted key did not retain deleted semantics: %v", err)
	}
	if _, err := store.RunForDispatch(project, "b_deleted", earlier); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("deleted key accepted a changed fingerprint: %v", err)
	}
	for _, want := range []struct {
		key, fingerprint, runID, status string
		created, updated                string
		seq, cursor                     int64
	}{
		{"c_earlier", earlier, "frozen-earlier-root", "succeeded", "2026-11-02T01:10:01.123Z", "2026-11-02T02:15:02.45Z", 3, 7},
		{"z_later", later, "frozen-later-root", "failed", "2026-11-02T01:11:04.875Z", "2026-11-02T03:16:03.321Z", 11, 16},
	} {
		run, err := store.RunForDispatch(project, want.key, want.fingerprint)
		if err != nil || run.ID != want.runID || run.Status != want.status || run.WorkflowSnapshot.Version != 1 ||
			run.CreatedAt.UTC().Format(time.RFC3339Nano) != want.created || run.UpdatedAt.UTC().Format(time.RFC3339Nano) != want.updated {
			t.Fatalf("original root %q did not replay: %v", want.key, err)
		}
		scope, found, err := store.RunAccess(want.runID)
		if err != nil || !found || scope.ProjectID != project {
			t.Fatalf("original direct or issue-derived root scope changed: %v", err)
		}
		page, err := store.QueryRunLogs(want.runID, "", 0, 0, true, false, 2)
		if err != nil || page.Sequence != want.cursor || len(page.Logs) != 1 || page.Logs[0].Sequence != want.seq {
			t.Fatalf("original root logs or cursor changed: %v", err)
		}
	}
	if run, err := store.RunWithNodes("frozen-deleted-run"); err != nil || run.ID != "" {
		t.Fatalf("deleted dispatch staged a fabricated run: %v", err)
	}
}
