// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

type mysqlMigrationRunEvidenceFixture struct {
	evidence executionstorage.MySQLMigrationRunEvidence
	blobTail []byte
}

func seedMySQLMigrationRunEvidence(t *testing.T, exec func(string, ...any), actor int64) mysqlMigrationRunEvidenceFixture {
	t.Helper()
	exec(`INSERT INTO run_nodes (run_id, node_id, status, attempt, payload) VALUES
		('run-legacy', 'gate-legacy', 'succeeded', 1, JSON_OBJECT('nodeId', 'gate-legacy', 'status', 'succeeded', 'attempt', 1)),
		('run-legacy', 'gate-current', 'succeeded', 3, JSON_OBJECT('nodeId', 'gate-current', 'status', 'succeeded', 'attempt', 3,
			'approval', JSON_OBJECT('userId', CAST(? AS SIGNED), 'login', 'fixture-approver-secret', 'attempt', 2, 'reworkCount', 1)))`, actor)
	// The old build persisted both a run event and a telemetry event, with
	// different IDs and no actor. Retention can also leave one source alone.
	exec(`INSERT INTO run_events (run_id, seq, event_id, node_id, type, message, payload) VALUES
		('run-legacy', 0, 'evt-approved-old', 'gate-legacy', 'gate.approved', 'fixture-approval-message',
			JSON_OBJECT('id', 'evt-approved-old', 'runId', 'run-legacy', 'nodeId', 'gate-legacy', 'type', 'gate.approved', 'message', 'fixture-event-secret')),
		('run-legacy', 1, 'evt-rejected-old', 'gate-legacy', 'gate.rejected', 'fixture-reject-reason', NULL),
		('run-legacy', 2, 'evt-automatic', 'gate-legacy', 'gate.auto_approved', 'fixture-automated-note', NULL)`)
	exec(`INSERT INTO run_telemetry (run_id, seq, payload) VALUES
		('run-legacy', 9, JSON_OBJECT('id', 'obs-legacy-approval', 'runId', 'run-legacy', 'nodeId', 'gate-legacy',
			'sequence', 9, 'category', 'verification', 'phase', 'finish', 'name', 'gate.approved', 'message', 'fixture-telemetry-secret')),
		('run-legacy', 10, JSON_OBJECT('id', 'obs-unrelated-shape', 'runId', 'run-legacy', 'nodeId', 'gate-legacy',
			'sequence', 10, 'category', 'process', 'phase', 'finish', 'name', 'gate.approved'))`)
	const inline = "旧审批𠮷\nfixture-decision-secret "
	inlineHash := sha256.Sum256([]byte(inline))
	emptyHash := sha256.Sum256(nil)
	full := bytes.Repeat([]byte{0x00, 0xff, 0x11, 0x92}, runstore.ArtifactChunkBytes/4)
	tail := []byte{0x00, 0xe1, 0xff, 0x51}
	contentHash := sha256.New()
	_, _ = contentHash.Write(full)
	_, _ = contentHash.Write(tail)
	digest := hex.EncodeToString(contentHash.Sum(nil))
	length := len(full) + len(tail)
	exec(`INSERT INTO run_artifacts (id, run_id, node_id, attempt, path, content, size_bytes, sha256, blob_id) VALUES
		('artifact-inline', 'run-legacy', 'gate-legacy', 1, 'fixture-private-inline-path', ?, 0, NULL, NULL),
		('artifact-empty', 'run-legacy', '', 0, 'fixture-private-empty-path', NULL, NULL, NULL, ''),
		('artifact-blob', 'run-legacy', 'gate-current', 2, 'fixture-private-blob-path', 'fixture-stale-inline-secret', NULL, NULL, 'blob-original'),
		('artifact-unrelated', 'run-other', '', 0, 'fixture-unrelated-path', 'fixture-unrelated-secret', 100, 'broken', NULL)`, inline)
	exec(`INSERT INTO run_artifact_blobs (run_id, id, size, digest) VALUES
		('run-legacy', 'blob-original', ?, ?), ('run-other', 'blob-original', 0, ?)`, length, digest, hex.EncodeToString(emptyHash[:]))
	exec(`INSERT INTO run_artifact_blob_chunks (run_id, blob_id, sequence, data) VALUES
		('run-legacy', 'blob-original', 0, ?), ('run-legacy', 'blob-original', 1, ?)`, full, tail)
	return mysqlMigrationRunEvidenceFixture{
		blobTail: tail,
		evidence: executionstorage.MySQLMigrationRunEvidence{
			Key: "a_present", RunID: "run-legacy",
			Approvals: []executionstorage.MySQLMigrationApproval{{NodeID: "gate-current", UserID: actor, Attempt: 2, ReworkCount: 1}},
			Decisions: []executionstorage.MySQLMigrationDecision{
				{Source: "run_events", ID: "evt-approved-old", Type: "gate.approved", NodeID: "gate-legacy", Sequence: 0},
				{Source: "run_events", ID: "evt-rejected-old", Type: "gate.rejected", NodeID: "gate-legacy", Sequence: 1},
				{Source: "run_telemetry", ID: "obs-legacy-approval", Type: "gate.approved", NodeID: "gate-legacy", Sequence: 9},
			},
			Artifacts: []executionstorage.MySQLMigrationArtifact{
				{ID: "artifact-blob", NodeID: "gate-current", Attempt: 2, BlobID: "blob-original", Source: "run_artifact_blob_chunks.data", SizeBytes: int64(length), SHA256: digest},
				{ID: "artifact-empty", Source: "run_artifacts.content", SHA256: hex.EncodeToString(emptyHash[:])},
				{ID: "artifact-inline", NodeID: "gate-legacy", Attempt: 1, Source: "run_artifacts.content", SizeBytes: int64(len(inline)), SHA256: hex.EncodeToString(inlineHash[:])},
			},
		},
	}
}

func checkMySQLMigrationRunEvidenceFailures(t *testing.T, exec func(string, ...any), reject func(string), fixture mysqlMigrationRunEvidenceFixture, actor int64) {
	t.Helper()
	exec(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.approval.userId', -2) WHERE run_id = 'run-legacy' AND node_id = 'gate-current'`)
	reject("invalid or out-of-scope structured approval receipt")
	exec(`UPDATE run_nodes SET payload = JSON_SET(payload, '$.approval.userId', CAST(? AS SIGNED)) WHERE run_id = 'run-legacy' AND node_id = 'gate-current'`, actor)
	exec(`UPDATE run_telemetry SET payload = JSON_SET(payload, '$.sequence', 8) WHERE run_id = 'run-legacy' AND seq = 9`)
	reject("decision telemetry has missing or conflicting identity")
	exec(`UPDATE run_telemetry SET payload = JSON_SET(payload, '$.sequence', 9) WHERE run_id = 'run-legacy' AND seq = 9`)
	exec(`UPDATE run_artifacts SET size_bytes = 7 WHERE id = 'artifact-empty'`)
	reject("stored metadata conflicts with its content")
	exec(`UPDATE run_artifacts SET size_bytes = NULL WHERE id = 'artifact-empty'`)
	exec(`UPDATE run_artifacts SET blob_id = 'blob-missing' WHERE id = 'artifact-blob'`)
	reject("referenced MySQL artifact blob manifest is missing")
	exec(`UPDATE run_artifacts SET blob_id = 'blob-original' WHERE id = 'artifact-blob'`)

	exec(`DELETE FROM run_artifact_blob_chunks WHERE run_id = 'run-legacy' AND blob_id = 'blob-original' AND sequence = 1`)
	reject("blob content does not match its manifest size and digest")
	exec(`INSERT INTO run_artifact_blob_chunks (run_id, blob_id, sequence, data) VALUES ('run-legacy', 'blob-original', 1, ?)`,
		bytes.Repeat([]byte{0xff}, len(fixture.blobTail)))
	reject("blob content does not match its manifest size and digest")
	exec(`UPDATE run_artifact_blob_chunks SET data = ? WHERE run_id = 'run-legacy' AND blob_id = 'blob-original' AND sequence = 1`, fixture.blobTail)
	exec(`INSERT INTO run_artifact_blob_chunks (run_id, blob_id, sequence, data) VALUES ('run-legacy', 'blob-original', 2, X'01')`)
	reject("blob has inconsistent chunk scope, sequence, or size")
	exec(`DELETE FROM run_artifact_blob_chunks WHERE run_id = 'run-legacy' AND blob_id = 'blob-original' AND sequence = 2`)
}
