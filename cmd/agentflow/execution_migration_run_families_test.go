// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"database/sql"
	"encoding/json"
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

func testPostgresFrozenRunFamilies(t *testing.T, source, target *sql.DB, store *repo.Store, actor int64) {
	t.Helper()
	ctx := t.Context()
	const project = "nested-stage-project"
	const issue = "nested-stage-issue"
	const runner = "nested-stage-runner"
	const root = "nested-family-root"
	const current = "nested-family-10-current"
	const grandchild = "nested-family-11-grandchild"
	const detached = "nested-family-20-detached"
	const sibling = "nested-family-30-sibling"
	const unkeyedRoot = "nested-family-unkeyed-root"
	const unkeyedChild = "nested-family-unkeyed-child"
	const created = "2026-11-10 08:31:02.345"
	const updated = "2026-11-10 08:35:02.789"
	const rootFlow = "nested-stage-root-workflow"
	const middleFlow = "nested-stage-middle-workflow"
	const leafFlow = "nested-stage-leaf-workflow"
	const shared = domain.RunnerWorkspaceLayoutShared
	fingerprint := strings.Repeat("a", 64)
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
	myExec(`INSERT INTO projects (id, owner_user_id, payload) VALUES (?, ?, JSON_OBJECT('id', ?, 'workflowId', ?))`, project, actor, project, rootFlow)
	pgExec(`INSERT INTO mantis_execution.projects (id, owner_user_id, payload) VALUES ($1, $2, jsonb_build_object('id', $1::text, 'workflowId', $3::text))`, project, actor, rootFlow)
	myExec(`INSERT INTO project_members (project_id, user_id, role) VALUES (?, ?, 'viewer')`, project, stageViewerID)
	pgExec(`INSERT INTO mantis_execution.project_members (project_id, user_id, role) VALUES ($1, $2, 'viewer')`, project, stageViewerID)
	myExec(`INSERT INTO issues (id, project_id, payload) VALUES (?, ?, '{}')`, issue, project)
	pgExec(`INSERT INTO mantis_execution.issues (id, project_id, payload) VALUES ($1, $2, '{}')`, issue, project)
	myExec(`INSERT INTO runners (id) VALUES (?)`, runner)
	workflows := map[string]string{
		rootFlow:   `{"id":"nested-stage-root-workflow","projectId":"nested-stage-project","status":"published","version":1,"revision":1,"nodes":[{"id":"first","type":"sop","sopWorkflowId":"nested-stage-middle-workflow"},{"id":"parallel","type":"sop","sopWorkflowId":"nested-stage-leaf-workflow"}]}`,
		middleFlow: `{"id":"nested-stage-middle-workflow","projectId":"nested-stage-project","status":"published","version":1,"revision":1,"nodes":[{"id":"more","type":"sop","sopWorkflowId":"nested-stage-leaf-workflow"}]}`,
		leafFlow:   `{"id":"nested-stage-leaf-workflow","projectId":"nested-stage-project","status":"published","version":1,"revision":1,"nodes":[{"id":"gate","type":"approval"}]}`,
	}
	for id, payload := range workflows {
		myExec(`INSERT INTO workflows (id, version, revision, status, payload) VALUES (?, 1, 1, 'published', ?)`, id, payload)
		pgExec(`INSERT INTO mantis_execution.workflows (id, version, revision, status, payload) VALUES ($1, 1, 1, 'published', $2::jsonb)`, id, payload)
	}
	type originalRun struct {
		id, workflow, parent, parentNode, workspace, trace, layout, runner, scope, issue, status, admission string
		owner                                                                                               int64
		legacyParent, cleaned                                                                               bool
	}
	originals := []originalRun{
		{root, rootFlow, "", "", "", root, shared, runner, project, "", "succeeded", "released", actor, false, true},
		{current, middleFlow, root, "first", root, root, shared, runner, project, "", "succeeded", "released", actor, false, false},
		{grandchild, leafFlow, current, "more", root, root, shared, runner, project, "", "succeeded", "released", actor, false, false},
		{detached, middleFlow, root, "first", root, detached, "", runner, project, "", "cancelled", "held", actor, true, true},
		{sibling, leafFlow, root, "parallel", root, root, shared, runner, "", issue, "succeeded", "released", actor, false, false},
		{unkeyedRoot, middleFlow, "", "", "", unkeyedRoot, "", "", project, "", "succeeded", "released", 0, false, false},
		{unkeyedChild, leafFlow, unkeyedRoot, "more", unkeyedRoot, unkeyedChild, "", "", project, "", "succeeded", "released", 0, true, false},
	}
	for _, old := range originals {
		execution, err := json.Marshal(domain.TelemetryContext{
			ProjectID: old.scope, IssueID: old.issue, RunID: old.id, WorkflowID: old.workflow, WorkflowVersion: 1,
			ParentRunID: old.parent, ParentNodeID: old.parentNode, WorkspaceRunID: old.workspace, TraceID: old.trace,
			ExecutionRunnerID: old.runner, RunnerWorkspaceLayout: old.layout, ResponsibleUserID: old.owner,
		})
		if err != nil {
			t.Fatal(err)
		}
		var quotaParent, cleaned any
		if !old.legacyParent {
			quotaParent = old.parent
		}
		if old.cleaned {
			cleaned = updated
		}
		myExec(`INSERT INTO runs (id, workflow_id, status, quota_parent_run_id, admission_state, revision, snapshot,
			execution_context, log_sequence, workspace_cleaned_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, 2, ?, ?, 9, ?, ?, ?)`, old.id, old.workflow, old.status, quotaParent, old.admission,
			workflows[old.workflow], string(execution), cleaned, created, updated)
		myExec(`INSERT INTO run_logs (run_id, seq, payload) VALUES (?, 3, JSON_OBJECT('id', ?, 'sequence', 3,
			'context', JSON_OBJECT('runId', ?)))`, old.id, "log-"+old.id, old.id)
	}
	for _, edge := range []struct {
		parent, node, child string
		attempt             int
	}{
		{root, "first", current, 2}, {root, "parallel", sibling, 1},
		{current, "more", grandchild, 1}, {unkeyedRoot, "more", unkeyedChild, 1},
	} {
		myExec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES (?, ?, 'succeeded', ?,
			JSON_OBJECT('nodeId', ?, 'status', 'succeeded', 'attempt', CAST(? AS SIGNED), 'childRunId', ?))`,
			edge.parent, edge.node, edge.attempt, edge.node, edge.attempt, edge.child)
	}
	myExec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES (?, 'gate', 'succeeded', 1,
		JSON_OBJECT('nodeId', 'gate', 'status', 'succeeded', 'attempt', 1, 'approval',
		JSON_OBJECT('userId', CAST(? AS SIGNED), 'attempt', 1, 'reworkCount', 0)))`, grandchild, actor)
	myExec(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, blob_id, content)
		VALUES ('nested-family-original-artifact', ?, 'gate', 1, 'decision', 'decision.md', 'text/markdown', '', 'fixture nested approval')`, grandchild)
	for _, id := range []string{root, detached} {
		myExec(`INSERT INTO runner_tasks (id, runner_id, status, payload) VALUES (?, ?, 'success',
			JSON_OBJECT('runId', ?, 'action', 'cleanup_run', 'workspace', ?))`, "rt-cleanup-"+id, runner, id, "runs/"+id)
	}
	myExec(`INSERT INTO runner_tasks (id, runner_id, status, payload) VALUES ('nested-grandchild-work', ?, 'success',
		JSON_OBJECT('runId', ?, 'workspace', ?))`, runner, grandchild, "runs/"+root+"/workspace")
	myExec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at) VALUES
		(?, 'a_sealed', '', '', ?), (?, 'nested_root', ?, ?, ?)`, project, created, project, fingerprint, root, created)
	t.Run("migration_plan", func(t *testing.T) {
		testMySQLPostgresMigrationPlan(t, source, target, project, root, grandchild)
	})

	stage := func() (executionstorage.PostgresProjectMigrationStageReceipt, error) {
		return executionstorage.StageMySQLFrozenProjectInPostgres(ctx, source, target, project)
	}
	assertAbsent := func() {
		t.Helper()
		for _, table := range []struct{ name, column string }{
			{"runs", "id"}, {"run_nodes", "run_id"}, {"run_logs", "run_id"}, {"run_artifacts", "run_id"},
		} {
			var count int
			if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.`+table.name+
				` WHERE `+table.column+` LIKE 'nested-family-%'`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("failed nested stage left %s rows: %d (%v)", table.name, count, err)
			}
		}
		var count int
		if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.run_dispatch_keys WHERE project_id = $1`, project).Scan(&count); err != nil || count != 0 {
			t.Fatalf("failed nested stage left receipts: %d (%v)", count, err)
		}
	}
	reject := func(message string) {
		t.Helper()
		receipt, err := stage()
		if err == nil || !strings.Contains(err.Error(), message) || receipt.ProjectID != "" || len(receipt.ChildRunIDs) != 0 {
			t.Fatalf("expected atomic nested-stage refusal matching %q: %v", message, err)
		}
		assertAbsent()
	}
	if _, err := executionstorage.AuditMySQLDispatchMigration(ctx, source, project); err == nil || !strings.Contains(err.Error(), "outside this audit format") {
		t.Fatalf("public single-root audit unexpectedly accepted a child family: %v", err)
	}
	if err := executionstorage.WithMySQLSettledMigrationRoot(ctx, source, project, "nested_root", func(*executionstorage.MySQLSettledMigrationRoot) error {
		t.Fatal("single-root callback received a family")
		return nil
	}); err == nil || !strings.Contains(err.Error(), "outside this audit format") {
		t.Fatalf("single-root callback unexpectedly accepted a child family: %v", err)
	}
	myExec(`UPDATE runs SET quota_parent_run_id = '' WHERE id = ?`, detached)
	reject("conflicting physical and JSON parent identity")
	myExec(`UPDATE runs SET quota_parent_run_id = NULL WHERE id = ?`, detached)
	myExec(`UPDATE runs SET status = 'running' WHERE id = ?`, detached)
	reject("active or uncleared execution or cleanup work")
	myExec(`UPDATE runs SET status = 'cancelled' WHERE id = ?`, detached)
	myExec(`UPDATE runs SET execution_context = JSON_SET(execution_context, '$.parentRunId', ?, '$.parentNodeId', 'gate'),
		quota_parent_run_id = ? WHERE id = ?`, unkeyedChild, unkeyedChild, unkeyedRoot)
	reject("cyclic ancestry")
	myExec(`UPDATE runs SET execution_context = JSON_REMOVE(execution_context, '$.parentRunId', '$.parentNodeId'),
		quota_parent_run_id = '' WHERE id = ?`, unkeyedRoot)
	myExec(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.childRunId', ?) WHERE run_id = ? AND node_id = 'parallel'`, detached, root)
	reject("disagrees with original parent, node, or project")
	myExec(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.childRunId', ?) WHERE run_id = ? AND node_id = 'parallel'`, sibling, root)
	myExec(`INSERT INTO runs (id, status, quota_parent_run_id) VALUES ('outside-nested-family', 'succeeded', ?)`, root)
	reject("external or inexact inbound parent or workspace reference")
	myExec(`DELETE FROM runs WHERE id = 'outside-nested-family'`)
	myExec(`UPDATE runs SET execution_context = JSON_SET(execution_context, '$.workspaceRunId', 'other-checkout') WHERE id = ?`, grandchild)
	reject("disagrees with its original parent workspace")
	myExec(`UPDATE runs SET execution_context = JSON_SET(execution_context, '$.workspaceRunId', ?) WHERE id = ?`, root, grandchild)
	myExec(`UPDATE runner_tasks SET lease_until = ? WHERE id = 'nested-grandchild-work'`, updated)
	reject("retains a Runner task lease")
	myExec(`UPDATE runner_tasks SET lease_until = NULL WHERE id = 'nested-grandchild-work'`)
	myExec(`UPDATE runner_tasks SET payload = JSON_SET(payload, '$.workspace', ?) WHERE id = ?`, "runs/"+root, "rt-cleanup-"+detached)
	reject("inexact Runner workspace cleanup receipt")
	myExec(`UPDATE runner_tasks SET payload = JSON_SET(payload, '$.workspace', ?) WHERE id = ?`, "runs/"+detached, "rt-cleanup-"+detached)
	pgExec(`INSERT INTO mantis_execution.runs (id, quota_parent_run_id) VALUES ('outside-nested-family', $1)`, grandchild)
	reject("existing inbound run family reference")
	pgExec(`DELETE FROM mantis_execution.runs WHERE id = 'outside-nested-family'`)
	pgExec(`INSERT INTO mantis_execution.run_nodes (run_id, node_id, payload)
		VALUES ('outside-nested-family', 'loop', jsonb_build_object('childRunId', $1::text))`, grandchild)
	reject("existing inbound run family reference")
	pgExec(`DELETE FROM mantis_execution.run_nodes WHERE run_id = 'outside-nested-family'`)

	pgExec(`CREATE FUNCTION mantis_execution.fixture_nested_stage_abort() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.run_id = 'nested-family-30-sibling' THEN
				IF (SELECT COUNT(*) FROM mantis_execution.run_logs WHERE run_id IN ('nested-family-root',
					'nested-family-10-current', 'nested-family-11-grandchild', 'nested-family-20-detached')) <> 4
					OR NOT EXISTS (SELECT 1 FROM mantis_execution.run_dispatch_keys
						WHERE project_id = 'nested-stage-project' AND dispatch_key = 'a_sealed') THEN
					RAISE EXCEPTION 'fixture expected earlier family data and original seal';
				END IF;
				RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'fixture rejects later sibling log';
			END IF;
			RETURN NEW;
		END; $$`)
	pgExec(`CREATE TRIGGER fixture_nested_stage_abort BEFORE INSERT ON mantis_execution.run_logs
		FOR EACH ROW EXECUTE FUNCTION mantis_execution.fixture_nested_stage_abort()`)
	reject("insert original PostgreSQL run log (PostgreSQL SQLSTATE 23514)")
	pgExec(`DROP TRIGGER fixture_nested_stage_abort ON mantis_execution.run_logs`)
	pgExec(`DROP FUNCTION mantis_execution.fixture_nested_stage_abort()`)
	receipt, err := stage()
	if err != nil || receipt.ProjectID != project || receipt.Sealed != 1 || len(receipt.Roots) != 1 || receipt.Roots[0].RunID != root ||
		!slices.Equal(receipt.UnkeyedRunIDs, []string{unkeyedRoot}) ||
		!slices.Equal(receipt.ChildRunIDs, []string{current, grandchild, detached, sibling, unkeyedChild}) {
		t.Fatalf("original run family receipt changed: %+v (%v)", receipt, err)
	}
	for _, old := range originals {
		run, err := store.RunWithNodes(old.id)
		if err != nil || run.ID != old.id || run.WorkflowID != old.workflow || run.Status != old.status || run.AdmissionState != old.admission ||
			run.ExecutionContext.ParentRunID != old.parent || run.ExecutionContext.ParentNodeID != old.parentNode ||
			run.ExecutionContext.WorkspaceRunID != old.workspace || run.ExecutionContext.TraceID != old.trace ||
			run.CreatedAt.UTC().Format(time.RFC3339Nano) != "2026-11-10T08:31:02.345Z" ||
			run.UpdatedAt.UTC().Format(time.RFC3339Nano) != "2026-11-10T08:35:02.789Z" {
			t.Fatalf("ordinary SQL run read changed original family identity for %q: %v", old.id, err)
		}
		access, found, err := store.RunAccess(old.id)
		if err != nil || !found || access.ProjectID != project || access.ResponsibleUserID != old.owner || access.PersonalWorkspace {
			t.Fatalf("ordinary SQL run access changed family scope for %q: %v", old.id, err)
		}
		page, err := store.QueryRunLogs(old.id, "", 0, 0, true, false, 2)
		if err != nil || page.Sequence != 9 || len(page.Logs) != 1 || page.Logs[0].ID != "log-"+old.id {
			t.Fatalf("ordinary SQL log timeline changed for %q: %v", old.id, err)
		}
	}
	replay, err := store.RunForDispatch(project, "nested_root", fingerprint)
	if err != nil || replay.ID != root || replay.Nodes["first"] == nil || replay.Nodes["first"].ChildRunID != current ||
		replay.Nodes["parallel"] == nil || replay.Nodes["parallel"].ChildRunID != sibling {
		t.Fatalf("original root replay or current child references changed: %v", err)
	}
	if _, err := store.RunForDispatch(project, "nested_root", strings.Repeat("b", 64)); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("original root accepted a changed fingerprint: %v", err)
	}
	children, err := store.DispatchChildRunIDs(root)
	slices.Sort(children)
	if err != nil || !slices.Equal(children, []string{current, detached, sibling}) {
		t.Fatalf("ordinary SQL reverse lookup lost old child attempts: %v (%v)", children, err)
	}
	for _, child := range []string{grandchild, detached} {
		if err := store.RequireRunRestartable(child); !errors.Is(err, runstore.ErrRunDispatchClosed) {
			t.Fatalf("child lost inherited dispatch closure for %q: %v", child, err)
		}
	}
	nested, err := store.RunWithNodes(grandchild)
	if err != nil || nested.Nodes["gate"] == nil || nested.Nodes["gate"].Approval == nil || nested.Nodes["gate"].Approval.UserID != actor {
		t.Fatalf("child lost its own historical approval: %v", err)
	}
	_, artifact, err := store.OpenArtifactContent(ctx, grandchild, "nested-family-original-artifact")
	if err != nil {
		t.Fatal(err)
	}
	defer artifact.Close()
	if content, err := io.ReadAll(artifact); err != nil || string(content) != "fixture nested approval" {
		t.Fatalf("child lost its original artifact: %v", err)
	}
	var keyCount, targetTasks int
	if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.run_dispatch_keys WHERE project_id = $1`, project).Scan(&keyCount); err != nil || keyCount != 2 {
		t.Fatalf("family staging created synthetic dispatch receipts: %d (%v)", keyCount, err)
	}
	if err := target.QueryRowContext(ctx, `SELECT COUNT(*) FROM mantis_execution.runner_tasks WHERE payload->>'runId' LIKE 'nested-family-%'`).Scan(&targetTasks); err != nil || targetTasks != 0 {
		t.Fatalf("family staging created or copied live Runner work: %d (%v)", targetTasks, err)
	}
}
