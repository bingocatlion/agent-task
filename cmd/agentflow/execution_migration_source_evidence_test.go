// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"github.com/go-sql-driver/mysql"
)

func TestMySQLMigrationSourceEvidence(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_SOURCE_EVIDENCE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_SOURCE_EVIDENCE_DSN to an empty local MySQL fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL source evidence fixture DSN")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || host != "127.0.0.1" || config.Net != "tcp" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("requires an empty mantis_test_* MySQL database on 127.0.0.1")
	}
	ctx := t.Context()
	conn, err := executionstorage.ConnectMySQL(ctx, dsn, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	var tables int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("source evidence fixture must be empty, found %d tables (%v)", tables, err)
	}
	db := executionDatabase{driver: "mysql", mysql: dsn}
	if err := db.administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	db.migrationProject = "project-a"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	encode := func(value any) string {
		t.Helper()
		content, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	workflowPayload := func(id, project, status string, version, revision int) map[string]any {
		return map[string]any{"id": id, "projectId": project, "status": status, "version": version, "revision": revision,
			"nodes":           []map[string]string{{"script": "fixture-script-secret", "taskPrompt": "fixture-prompt-secret"}},
			"sandboxSnapshot": map[string]any{"profile": map[string]any{"environment": map[string]string{"KEY": "fixture-env-secret"}}},
		}
	}
	insertRevision := func(id, workflowID, project string, version, revision int) {
		t.Helper()
		definition := workflowPayload(workflowID, project, "published", version, revision)
		wrapper := map[string]any{"id": id, "kind": "workflow", "entityId": workflowID, "version": version, "revision": revision, "payload": definition}
		exec(`INSERT INTO definition_revisions (id, kind, entity_id, version, revision, payload) VALUES (?, 'workflow', ?, ?, ?, ?)`,
			id, workflowID, version, revision, encode(wrapper))
	}
	const owner int64 = 9007199254740993
	const viewer int64 = 9007199254740995
	exec(`INSERT INTO users (id, login_name) VALUES (?, 'fixture-owner-secret'), (?, 'fixture-viewer-secret')`, owner, viewer)
	exec(`INSERT INTO projects (id, owner_user_id, payload) VALUES ('project-a', ?, ?), ('project-other', NULL, '{"id":"project-other"}')`, owner,
		`{"id":"project-a","gitToken":"fixture-project-secret","workflowId":"workflow-owned","sopPlaybooks":[{"bindings":[{"workflowId":"workflow-generic"}]}]}`)
	exec(`INSERT INTO project_members (project_id, user_id, role) VALUES ('project-a', ?, 'viewer'), ('project-other', ?, 'member')`, viewer, viewer)
	owned := workflowPayload("workflow-owned", "project-a", "published", 2, 3)
	owned["publishedRevision"] = 2
	exec(`INSERT INTO workflows (id, version, revision, status, payload) VALUES ('workflow-owned', 2, 3, 'published', ?),
		('workflow-other', 1, 1, 'draft', ?)`, encode(owned), encode(workflowPayload("workflow-other", "project-other", "draft", 1, 1)))
	exec(`INSERT INTO generic_templates (id, payload) VALUES ('workflow-generic', ?), ('generic-other', ?)`,
		encode(map[string]any{"Workflow": workflowPayload("workflow-generic", "", "draft", 1, 0), "Agents": []string{"fixture-generic-agent-secret"}}),
		encode(map[string]any{"Workflow": workflowPayload("generic-other", "", "draft", 1, 1)}))
	insertRevision("original-revision-opaque", "workflow-owned", "", 1, 1)
	insertRevision("removed-revision-opaque", "workflow-removed", "project-a", 1, 1)
	insertRevision("unrelated-revision", "workflow-other", "project-other", 1, 1)
	snapshot := workflowPayload("workflow-owned", "", "published", 1, 1)
	exec(`INSERT INTO runs (id, workflow_id, status, admission_state, input, execution_context, snapshot)
		VALUES ('run-legacy', 'workflow-owned', 'succeeded', 'released', 'fixture-run-input-secret', ?, ?)`,
		encode(map[string]any{"projectId": "project-a", "responsibleUserId": owner}), encode(snapshot))
	exec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at) VALUES
		('project-a', 'a_present', ?, 'run-legacy', NOW(3)), ('project-a', 'b_sealed', '', '', NOW(3))`, strings.Repeat("b", 64))
	runFixture := seedMySQLMigrationRunEvidence(t, exec, owner)

	read := func(wantError string) (executionstorage.MySQLMigrationSourceEvidence, string) {
		t.Helper()
		var output bytes.Buffer
		err := db.administer(ctx, migrationSourceEvidenceAction, &output)
		if wantError != "" {
			if err == nil || !strings.Contains(err.Error(), wantError) || output.Len() != 0 {
				t.Fatalf("expected no evidence and error %q, got %v and %q", wantError, err, output.String())
			}
			return executionstorage.MySQLMigrationSourceEvidence{}, ""
		}
		if err != nil {
			t.Fatal(err)
		}
		var evidence executionstorage.MySQLMigrationSourceEvidence
		if err := json.Unmarshal(output.Bytes(), &evidence); err != nil {
			t.Fatal(err)
		}
		return evidence, output.String()
	}
	hash := func(query string) string {
		t.Helper()
		var raw []byte
		if err := conn.QueryRowContext(ctx, query).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(raw)
		return hex.EncodeToString(digest[:])
	}
	got, body := read("")
	if !reflect.DeepEqual(got.RunEvidence, []executionstorage.MySQLMigrationRunEvidence{runFixture.evidence}) ||
		!strings.Contains(body, `"userId":"9007199254740993"`) {
		t.Fatalf("unexpected retained decisions, approvals or artifact evidence: %s", body)
	}
	wantProject := executionstorage.MySQLMigrationProjectEvidence{
		ID: "project-a", OwnerUserID: new(int64), Members: []executionstorage.MySQLMigrationMember{{UserID: viewer, Role: "viewer"}},
		WorkflowReferences: []string{"workflow-generic", "workflow-owned"},
	}
	*wantProject.OwnerUserID = owner
	if got.Kind != "mysql-migration-source-evidence" || got.Version != 1 || got.DigestFormat != "sha256/mysql-json-utf8" ||
		!reflect.DeepEqual(got.Project, wantProject) || !strings.Contains(body, `"ownerUserId":"9007199254740993"`) ||
		!strings.Contains(body, `"userId":"9007199254740995"`) {
		t.Fatalf("unexpected project evidence: %s", body)
	}
	var prior bytes.Buffer
	if err := db.administer(ctx, dispatchMigrationAuditAction, &prior); err != nil {
		t.Fatal(err)
	}
	var audit executionstorage.MySQLDispatchMigrationAudit
	if err := json.Unmarshal(prior.Bytes(), &audit); err != nil || !reflect.DeepEqual(got.Dispatches, audit.Dispatches) {
		t.Fatalf("dispatch audit and evidence disagree: %v", err)
	}
	if len(got.Workflows) != 3 || len(got.DispatchSnapshots) != 1 {
		t.Fatalf("incorrectly scoped workflow or dispatch evidence: %s", body)
	}
	generic, physical, removed := got.Workflows[0], got.Workflows[1], got.Workflows[2]
	if generic.ID != "workflow-generic" || generic.Origin != "generic_reference" || generic.Head == nil ||
		generic.Head.Status != "draft" || generic.Head.Revision != 0 || generic.Head.PublishedRevision != nil ||
		generic.Head.Source != "generic_templates.payload.Workflow" || generic.Head.SHA256 != hash(`SELECT CAST(JSON_EXTRACT(payload, '$.Workflow') AS CHAR CHARACTER SET utf8mb4) FROM generic_templates WHERE id = 'workflow-generic'`) {
		t.Fatalf("unexpected legacy generic workflow evidence: %+v", generic)
	}
	if physical.ID != "workflow-owned" || physical.Origin != "project" || physical.Head == nil ||
		physical.Head.Version != 2 || physical.Head.Revision != 3 || physical.Head.PublishedRevision == nil || *physical.Head.PublishedRevision != 2 ||
		physical.Head.SHA256 != hash(`SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4) FROM workflows WHERE id = 'workflow-owned'`) ||
		len(physical.Revisions) != 1 || physical.Revisions[0].ID != "original-revision-opaque" || physical.Revisions[0].Origin != "unscoped_reference" ||
		physical.Revisions[0].Definition.SHA256 != hash(`SELECT CAST(JSON_EXTRACT(payload, '$.payload') AS CHAR CHARACTER SET utf8mb4) FROM definition_revisions WHERE id = 'original-revision-opaque'`) {
		t.Fatalf("unexpected physical workflow or revision: %+v", physical)
	}
	if removed.ID != "workflow-removed" || removed.Origin != "project" || removed.Head != nil ||
		len(removed.Revisions) != 1 || removed.Revisions[0].ID != "removed-revision-opaque" {
		t.Fatalf("historical deleted workflow should retain its original revision: %+v", removed)
	}
	if frozen := got.DispatchSnapshots[0]; frozen.Key != "a_present" || frozen.RunID != "run-legacy" || frozen.WorkflowID != "workflow-owned" ||
		frozen.Origin != "unscoped_reference" || frozen.Definition.Version != 1 || frozen.Definition.Source != "runs.snapshot" ||
		frozen.Definition.SHA256 != hash(`SELECT CAST(snapshot AS CHAR CHARACTER SET utf8mb4) FROM runs WHERE id = 'run-legacy'`) {
		t.Fatalf("unexpected original run snapshot: %+v", frozen)
	}
	for _, hidden := range []string{"fixture-", "project-other", "workflow-other", "generic-other", "unrelated-revision", "artifact-unrelated"} {
		if strings.Contains(body, hidden) {
			t.Fatalf("unexpected source content %q in evidence", hidden)
		}
	}
	if _, replay := read(""); replay != body {
		t.Fatal("unchanged source evidence must produce the same bytes")
	}
	exec(`UPDATE projects SET owner_user_id = 42 WHERE id = 'project-a'`)
	read("owner account is missing")
	exec(`UPDATE projects SET owner_user_id = ? WHERE id = 'project-a'`, owner)
	exec(`INSERT INTO project_members (project_id, user_id, role) VALUES ('project-a', 42, 'member')`)
	read("missing member account")
	exec(`DELETE FROM project_members WHERE project_id = 'project-a' AND user_id = 42`)
	exec(`UPDATE projects SET payload = JSON_SET(payload, '$.workflowId', 'workflow-other') WHERE id = 'project-a'`)
	read("cross-project scope")
	exec(`UPDATE projects SET payload = JSON_SET(payload, '$.workflowId', 'workflow-removed') WHERE id = 'project-a'`)
	read("missing active workflow head")
	exec(`UPDATE projects SET payload = JSON_SET(payload, '$.workflowId', 'workflow-owned') WHERE id = 'project-a'`)
	exec(`UPDATE definition_revisions SET payload = JSON_SET(payload, '$.revision', 2) WHERE id = 'original-revision-opaque'`)
	read("revision identities conflict")
	exec(`UPDATE definition_revisions SET payload = JSON_SET(payload, '$.revision', 1) WHERE id = 'original-revision-opaque'`)
	exec(`UPDATE definition_revisions SET payload = JSON_SET(payload, '$.payload.projectId', 'project-other') WHERE id = 'original-revision-opaque'`)
	read("workflow revision has conflicting or cross-project scope")
	exec(`UPDATE definition_revisions SET payload = JSON_SET(payload, '$.payload.projectId', '') WHERE id = 'original-revision-opaque'`)
	exec(`INSERT INTO generic_templates (id, payload) VALUES ('workflow-owned', ?)`,
		encode(map[string]any{"Workflow": workflowPayload("workflow-owned", "", "draft", 1, 1)}))
	read("conflicts with a generic template ID")
	exec(`DELETE FROM generic_templates WHERE id = 'workflow-owned'`)
	checkMySQLMigrationRunEvidenceFailures(t, exec, func(want string) { read(want) }, runFixture, owner)
	if _, replay := read(""); replay != body {
		t.Fatal("failed audits must preserve the original source")
	}
	t.Run("settled_root", func(t *testing.T) { testMySQLSettledMigrationRoot(t, conn, exec, owner) })
}
