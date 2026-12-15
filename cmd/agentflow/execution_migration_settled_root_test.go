// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

const (
	stageOriginalWorkflow       = `{"id":"stage-workflow","projectId":"stage-project","version":1,"revision":1,"status":"published","nodes":[{"id":"legacy-gate","type":"approval"},{"id":"structured-gate","type":"approval"}]}`
	stageCurrentWorkflow        = `{"status":"published","revision":2,"version":2,"projectId":"stage-project","id":"stage-workflow","nodes":[{"id":"legacy-gate","type":"approval"},{"id":"structured-gate","type":"approval"}]}`
	stageOriginalRevision       = `{"id":"stage-original-revision","kind":"workflow","entityId":"stage-workflow","version":1,"revision":1,"payload":` + stageOriginalWorkflow + `}`
	stageViewerID         int64 = 9007199254740995
)

// Use the same disposable MySQL 8.4 source fixture as the real evidence CLI,
// with a separate scope containing exactly the explicit staging read target.
func testMySQLSettledMigrationRoot(t *testing.T, db *sql.DB, exec func(string, ...any), actor int64) {
	t.Helper()
	ctx := t.Context()
	const projectID = "stage-project"
	const dispatchKey = "stage_original"
	const runID = "stage-legacy-run"
	const workflowID = "stage-workflow"
	fingerprint := strings.Repeat("c", 64)
	rootArtifact := []byte{0, 0xff, 0x81, 0x42}
	digest := sha256.Sum256(rootArtifact)
	const inline = "fixture-deliverable-旧"
	const sourceInput = "fixture-original-staging-input"
	const frozenWorkflow = stageOriginalWorkflow
	encode := func(value any) string {
		t.Helper()
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	contextPayload := encode(map[string]any{"issueId": "stage-issue", "runId": runID, "workflowId": workflowID, "responsibleUserId": actor})
	exec(`INSERT INTO projects (id, owner_user_id, payload) VALUES ('stage-project', ?, '{"id":"stage-project","workflowId":"stage-workflow"}')`, actor)
	exec(`INSERT INTO project_members (project_id, user_id, role) VALUES ('stage-project', ?, 'viewer')`, stageViewerID)
	exec(`INSERT INTO issues (id, project_id, payload) VALUES ('stage-issue', 'stage-project', '{}')`)
	exec(`INSERT INTO workflows (id, version, revision, status, payload) VALUES ('stage-workflow', 2, 2, 'published', ?)`, stageCurrentWorkflow)
	exec(`INSERT INTO definition_revisions (id, kind, entity_id, version, revision, payload) VALUES
		('stage-original-revision', 'workflow', 'stage-workflow', 1, 1, ?)`, stageOriginalRevision)
	exec(`INSERT INTO runs (id, workflow_id, revision, status, admission_state, input, execution_context, snapshot, telemetry_sequence, log_sequence, created_at, updated_at)
		VALUES ('stage-legacy-run', 'stage-workflow', 4, 'succeeded', 'released', ?, ?, ?, 13, 31, NOW(3), NOW(3))`, sourceInput, contextPayload, frozenWorkflow)
	exec(`INSERT INTO run_dispatch_keys (project_id, dispatch_key, fingerprint, run_id, created_at)
		VALUES ('stage-project', 'stage_original', ?, 'stage-legacy-run', NOW(3))`, fingerprint)
	exec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES
		('stage-legacy-run', 'legacy-gate', 'succeeded', 1, '{"nodeId":"legacy-gate","status":"succeeded","attempt":1}'),
		('stage-legacy-run', 'structured-gate', 'succeeded', 2, ?)`,
		encode(domain.NodeRun{NodeID: "structured-gate", Status: "succeeded", Attempt: 2, Approval: &domain.NodeApproval{
			UserID: actor, Login: "fixture-original-actor", Attempt: 2, ReworkCount: 1,
		}}))
	exec(`INSERT INTO run_events (run_id, seq, event_id, node_id, type, message, payload, ts) VALUES
		('stage-legacy-run', 0, 'evt-original', 'legacy-gate', 'gate.approved', 'fixture-original-decision',
		'{"id":"evt-original","runId":"stage-legacy-run","nodeId":"legacy-gate","type":"gate.approved","message":"fixture-original-decision"}', NOW(3))`)
	exec(`INSERT INTO run_telemetry (run_id, seq, payload) VALUES ('stage-legacy-run', 13,
		'{"id":"obs-original","runId":"stage-legacy-run","nodeId":"legacy-gate","name":"gate.approved","category":"verification","phase":"finish","sequence":13}')`)
	const legacyLog = `{"id":"old-log-3","sequence":3,"body":"fixture old log body 旧","context":{"nodeId":"legacy-gate"}}`
	exec(`INSERT INTO run_logs (run_id, seq, payload) VALUES ('stage-legacy-run', 3, ?),
		('stage-legacy-run', 17, '{"id":"old-log-17","sequence":17,"body":"fixture middle log body","context":{"runId":"stage-legacy-run","projectId":"stage-project","nodeId":"structured-gate"}}'),
		('stage-legacy-run', 24, '{"id":"old-log-24","sequence":24,"body":"fixture newest retained log body","context":{"runId":"stage-legacy-run","projectId":"stage-project","nodeId":"legacy-gate"}}')`, legacyLog)
	exec(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, name, path, media_type, blob_id, content, created_at) VALUES
		('stage-inline', 'stage-legacy-run', 'legacy-gate', 1, 'decision', 'decision.md', 'text/markdown', '', ?, NOW(3)),
		('stage-binary', 'stage-legacy-run', 'structured-gate', 2, 'report', 'original.bin', 'application/octet-stream', 'stage-blob', '', NOW(3))`, inline)
	exec(`INSERT INTO run_artifact_blobs (run_id, id, size, digest) VALUES ('stage-legacy-run', 'stage-blob', ?, ?)`, len(rootArtifact), hex.EncodeToString(digest[:]))
	exec(`INSERT INTO run_artifact_blob_chunks (run_id, blob_id, sequence, data) VALUES ('stage-legacy-run', 'stage-blob', 0, ?)`, rootArtifact)
	exec(`INSERT INTO runs (id, status, execution_context) VALUES ('stage-unrelated', 'running', '{"projectId":"project-other"}')`)
	read := func(callback func(*executionstorage.MySQLSettledMigrationRoot) error) error {
		return executionstorage.WithMySQLSettledMigrationRoot(ctx, db, projectID, dispatchKey, callback)
	}
	var closed *executionstorage.MySQLSettledMigrationRoot
	err := read(func(root *executionstorage.MySQLSettledMigrationRoot) error {
		closed = root
		if root.Project.ID != projectID || root.Dispatch.RunID != runID || root.Dispatch.Fingerprint != fingerprint ||
			root.DispatchCreatedAt.IsZero() || root.Workflow.ID != workflowID || root.FrozenWorkflow.WorkflowID != workflowID ||
			root.Run.ID != runID || root.Run.Revision.Int64 != 4 || root.Run.Input.String != sourceInput ||
			root.Run.TelemetrySequence.Int64 != 13 || !root.Run.LogSequence.Valid || root.Run.LogSequence.Int64 != 31 || root.LogCount != 3 ||
			len(root.Nodes) != 2 || len(root.Events) != 1 || len(root.Telemetry) != 1 || len(root.Artifacts) != 2 {
			t.Fatal("missing source staging identities or exact run fields")
		}
		if bytes.Contains(root.Nodes[0].Payload, []byte(`"approval"`)) || !bytes.Contains(root.Nodes[1].Payload, []byte("fixture-original-actor")) ||
			root.Events[0].ID != "evt-original" || !bytes.Contains(root.Telemetry[0].Payload, []byte("obs-original")) {
			t.Fatal("legacy and structured decisions lost their original source representation")
		}
		body, err := json.Marshal(root)
		if err != nil || string(body) != "{}" {
			t.Fatalf("internal staging rows must not serialize to JSON: %v", err)
		}
		var sequences []int64
		if err := root.WalkLogs(ctx, func(log executionstorage.MySQLMigrationRootLog) error {
			var payload domain.LogRecord
			if err := json.Unmarshal(log.Payload, &payload); err != nil {
				return err
			}
			if log.RunID != runID || log.Sequence != payload.Sequence {
				return errors.New("settled root log identity changed")
			}
			if payload.Sequence == 3 && (payload.Context.RunID != "" || payload.Context.ProjectID != "" || payload.ID != "old-log-3" || payload.Body != "fixture old log body 旧") {
				return errors.New("legacy log was rewritten")
			}
			encoded, err := json.Marshal(log)
			if err != nil || string(encoded) != "{}" {
				return errors.New("internal log row must not serialize to JSON")
			}
			sequences = append(sequences, log.Sequence)
			return nil
		}); err != nil || len(sequences) != 3 || sequences[0] != 3 || sequences[1] != 17 || sequences[2] != 24 {
			t.Fatalf("settled root did not retain sparse original log rows: %v", err)
		}
		for id, want := range map[string][]byte{"stage-binary": rootArtifact, "stage-inline": []byte(inline)} {
			var got []byte
			if err := root.WalkArtifactBody(ctx, id, func(sequence int64, chunk []byte) error {
				if sequence != 0 {
					t.Fatalf("unexpected first chunk sequence %d", sequence)
				}
				got = append(got, chunk...)
				return nil
			}); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("artifact %s did not preserve original bytes: %v", id, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.WalkArtifactBody(ctx, "stage-binary", func(int64, []byte) error { return nil }); err == nil {
		t.Fatal("source artifact should be unavailable once the snapshot closes")
	}
	if err := closed.WalkLogs(ctx, func(executionstorage.MySQLMigrationRootLog) error { return nil }); err == nil {
		t.Fatal("source logs should be unavailable once the snapshot closes")
	}
	if sentinel := errors.New("fixture staging abort"); !errors.Is(read(func(*executionstorage.MySQLSettledMigrationRoot) error { return sentinel }), sentinel) {
		t.Fatal("source consumer failure was swallowed")
	}
	reject := func(want string) {
		t.Helper()
		called := false
		err := read(func(*executionstorage.MySQLSettledMigrationRoot) error { called = true; return nil })
		if err == nil || !strings.Contains(err.Error(), want) || called {
			t.Fatalf("wanted a closed source gate matching %q, got callback=%t error=%v", want, called, err)
		}
	}
	exec(`UPDATE runs SET execution_context = '{"projectId":"stage-project"}' WHERE id = 'stage-unrelated'`)
	reject("source project has active or uncleared execution")
	exec(`DELETE FROM runs WHERE id = 'stage-unrelated'`)
	exec(`INSERT INTO runs (id, quota_parent_run_id, status) VALUES ('stage-child', 'stage-legacy-run', 'succeeded')`)
	reject("child execution outside this audit format")
	exec(`DELETE FROM runs WHERE id = 'stage-child'`)
	exec(`INSERT INTO runner_tasks (id, status, payload) VALUES ('stage-cleanup', 'failed', '{"runId":"stage-legacy-run","action":"cleanup_run"}')`)
	reject("source project has active or uncleared execution or cleanup")
	exec(`DELETE FROM runner_tasks WHERE id = 'stage-cleanup'`)
	exec(`INSERT INTO run_evals (id, run_id, payload) VALUES ('stage-eval', 'stage-legacy-run', '{}')`)
	reject("evaluations, previews, or checkpoints outside this stage")
	exec(`DELETE FROM run_evals WHERE id = 'stage-eval'`)
	exec(`UPDATE run_logs SET payload = '[]' WHERE run_id = 'stage-legacy-run' AND seq = 3`)
	reject("run_logs.payload contains JSON incompatible")
	exec(`UPDATE run_logs SET payload = ? WHERE run_id = 'stage-legacy-run' AND seq = 3`, strings.Replace(legacyLog, `"sequence":3`, `"sequence":4`, 1))
	reject("log row and payload cursors disagree")
	exec(`UPDATE run_logs SET payload = ? WHERE run_id = 'stage-legacy-run' AND seq = 3`, legacyLog)
	exec(`UPDATE run_logs SET payload = JSON_SET(payload, '$.context.runId', 'other-run') WHERE run_id = 'stage-legacy-run' AND seq = 17`)
	reject("log has conflicting or out-of-scope identity")
	exec(`UPDATE run_logs SET payload = JSON_SET(payload, '$.context.runId', 'stage-legacy-run', '$.context.projectId', 'other-project')
		WHERE run_id = 'stage-legacy-run' AND seq = 17`)
	reject("log has conflicting or out-of-scope identity")
	exec(`UPDATE run_logs SET payload = JSON_SET(payload, '$.context.projectId', 'stage-project') WHERE run_id = 'stage-legacy-run' AND seq = 17`)
	exec(`UPDATE runs SET log_sequence = 23 WHERE id = 'stage-legacy-run'`)
	reject("log row lies outside the original log cursor")
	exec(`UPDATE runs SET log_sequence = NULL WHERE id = 'stage-legacy-run'`)
	reject("log row lies outside the original log cursor")
	exec(`UPDATE runs SET log_sequence = -1 WHERE id = 'stage-legacy-run'`)
	reject("negative original log cursor")
	exec(`UPDATE runs SET log_sequence = 31 WHERE id = 'stage-legacy-run'`)
	exec(`UPDATE runs SET input = CONCAT('fixture', CHAR(0)) WHERE id = 'stage-legacy-run'`)
	reject("runs.input contains text incompatible")
	nulSnapshot := strings.TrimSuffix(frozenWorkflow, "}") + `,"description":"fixture\u0000"}`
	exec(`UPDATE runs SET input = ?, snapshot = ? WHERE id = 'stage-legacy-run'`, sourceInput, nulSnapshot)
	var storedDescription string
	if err := db.QueryRowContext(ctx, `SELECT JSON_UNQUOTE(JSON_EXTRACT(snapshot, '$.description')) FROM runs WHERE id = 'stage-legacy-run'`).Scan(&storedDescription); err != nil ||
		storedDescription != "fixture\x00" {
		t.Fatalf("fixture must contain a JSON string with decoded NUL: %v", err)
	}
	reject("runs.snapshot contains JSON incompatible")
	exec(`UPDATE runs SET snapshot = ? WHERE id = 'stage-legacy-run'`, frozenWorkflow)
	exec(`UPDATE run_artifacts SET content = CONCAT('fixture', CHAR(0)) WHERE id = 'stage-inline'`)
	reject("run_artifacts.content contains text incompatible")
	exec(`UPDATE run_artifacts SET content = ? WHERE id = 'stage-inline'`, inline)
	exec(`UPDATE run_events SET payload = JSON_SET(payload, '$.runId', 'stage-other') WHERE run_id = 'stage-legacy-run' AND seq = 0`)
	reject("event has conflicting physical and packed identity")
	exec(`UPDATE run_events SET payload = JSON_SET(payload, '$.runId', 'stage-legacy-run') WHERE run_id = 'stage-legacy-run' AND seq = 0`)
	if err := read(func(*executionstorage.MySQLSettledMigrationRoot) error { return nil }); err != nil {
		t.Fatalf("restored original fixture did not pass: %v", err)
	}
	t.Run("postgres_stage", func(t *testing.T) { testPostgresMigrationStage(t, db, actor, rootArtifact) })
}
