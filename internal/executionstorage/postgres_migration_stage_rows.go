// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"errors"
)

func insertPostgresMigrationRoot(ctx context.Context, target *sql.Tx, root *MySQLSettledMigrationRoot) error {
	run := root.Run
	if err := execPostgresMigrationStage(ctx, target, "insert original PostgreSQL run", `INSERT INTO mantis_execution.runs
		(id, kind, workflow_id, status, quota_bucket, quota_project_id, quota_parent_run_id, quota_exempt, admission_state,
			queue_entered_at, revision, input, human_context, cancel_requested, pause_requested, sandbox_id,
			repositories, repository, snapshot, execution_context, usage_json, tool_calls, telemetry_sequence, log_sequence,
			execution_generation, workspace_cleaned_at, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17::jsonb,$18::jsonb,$19::jsonb,
			$20::jsonb,$21::jsonb,$22,$23,$24,$25,$26,$27,$28)`, run.ID, run.Kind, run.WorkflowID, run.Status,
		run.QuotaBucket, run.QuotaProjectID, run.QuotaParentRunID, run.QuotaExempt, run.AdmissionState, run.QueueEnteredAt,
		run.Revision, run.Input, run.HumanContext, run.CancelRequested, run.PauseRequested, run.SandboxID, migrationStageJSON(run.Repositories),
		migrationStageJSON(run.Repository), migrationStageJSON(run.Snapshot), migrationStageJSON(run.ExecutionContext), migrationStageJSON(run.Usage),
		run.ToolCalls, run.TelemetrySequence, run.LogSequence, run.Generation, run.WorkspaceCleanedAt, run.CreatedAt, run.UpdatedAt); err != nil {
		return err
	}
	for _, node := range root.Nodes {
		if err := execPostgresMigrationStage(ctx, target, "insert original PostgreSQL run node", `INSERT INTO mantis_execution.run_nodes
			(run_id, node_id, status, attempt, payload) VALUES ($1,$2,$3,$4,$5::jsonb)`, node.RunID, node.NodeID, node.Status, node.Attempt,
			migrationStageJSON(node.Payload)); err != nil {
			return err
		}
	}
	for _, event := range root.Events {
		if err := execPostgresMigrationStage(ctx, target, "insert original PostgreSQL run event", `INSERT INTO mantis_execution.run_events
			(run_id, seq, event_id, node_id, type, message, payload, ts) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8)`,
			event.RunID, event.Sequence, event.ID, event.NodeID, event.Type, event.Message, migrationStageJSON(event.Payload), event.Timestamp); err != nil {
			return err
		}
	}
	if err := root.WalkLogs(ctx, func(log MySQLMigrationRootLog) error {
		return execPostgresMigrationStage(ctx, target, "insert original PostgreSQL run log", `INSERT INTO mantis_execution.run_logs
			(run_id, seq, payload) VALUES ($1,$2,$3::jsonb)`, log.RunID, log.Sequence, migrationStageJSON(log.Payload))
	}); err != nil {
		return err
	}
	for _, observation := range root.Telemetry {
		if err := execPostgresMigrationStage(ctx, target, "insert original PostgreSQL run telemetry", `INSERT INTO mantis_execution.run_telemetry
			(run_id, seq, payload) VALUES ($1,$2,$3::jsonb)`, observation.RunID, observation.Sequence, migrationStageJSON(observation.Payload)); err != nil {
			return err
		}
	}
	return insertPostgresMigrationArtifacts(ctx, target, root)
}

func insertPostgresMigrationDispatchReceipt(ctx context.Context, target *sql.Tx, projectID string, receipt mysqlMigrationDispatchReceipt) error {
	entry := receipt.entry
	return execPostgresMigrationStage(ctx, target, "insert original PostgreSQL dispatch receipt", `INSERT INTO mantis_execution.run_dispatch_keys
		(project_id, dispatch_key, fingerprint, run_id, created_at) VALUES ($1,$2,$3,$4,$5)`,
		projectID, entry.Key, entry.Fingerprint, entry.RunID, receipt.createdAt)
}

func insertPostgresMigrationArtifacts(ctx context.Context, target *sql.Tx, root *MySQLSettledMigrationRoot) error {
	blobs := make(map[string]bool)
	for _, row := range root.Artifacts {
		verified := row.Verified
		var content sql.NullString
		if verified.BlobID == "" {
			content.Valid = !row.InlineSQLNull
			if err := root.WalkArtifactBody(ctx, verified.ID, func(_ int64, bytes []byte) error {
				content.String = string(bytes)
				return nil
			}); err != nil {
				return err
			}
		} else {
			// The source API always resolves a blob-backed artifact from its
			// manifest. Refuse stale inline body bytes this lane cannot carry.
			if row.inlineBytes != 0 {
				return errors.New("PostgreSQL stage requires a blob-backed source artifact without a stale inline body")
			}
			content.Valid = !row.InlineSQLNull
			if !blobs[verified.BlobID] {
				if err := insertPostgresMigrationArtifactBlob(ctx, target, root, verified); err != nil {
					return err
				}
				blobs[verified.BlobID] = true
			}
		}
		if err := execPostgresMigrationStage(ctx, target, "insert original PostgreSQL artifact reference", `INSERT INTO mantis_execution.run_artifacts
			(id, run_id, node_id, attempt, name, path, media_type, size_bytes, sha256, repository_dir, content, blob_id, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, verified.ID, root.Run.ID, row.NodeID, row.Attempt,
			row.Name, row.Path, row.MediaType, row.StoredSize, row.StoredSHA256, row.RepositoryDir, content, row.BlobID, row.CreatedAt); err != nil {
			return err
		}
	}
	return nil
}

func insertPostgresMigrationArtifactBlob(ctx context.Context, target *sql.Tx, root *MySQLSettledMigrationRoot, artifact MySQLMigrationArtifact) error {
	if err := execPostgresMigrationStage(ctx, target, "insert original PostgreSQL artifact manifest", `INSERT INTO mantis_execution.run_artifact_blobs
		(run_id, id, size, digest) VALUES ($1,$2,$3,$4)`, root.Run.ID, artifact.BlobID, artifact.SizeBytes, artifact.SHA256); err != nil {
		return err
	}
	return root.WalkArtifactBody(ctx, artifact.ID, func(sequence int64, chunk []byte) error {
		return execPostgresMigrationStage(ctx, target, "insert verified PostgreSQL artifact chunk", `INSERT INTO mantis_execution.run_artifact_blob_chunks
			(run_id, blob_id, sequence, data) VALUES ($1,$2,$3,$4)`, root.Run.ID, artifact.BlobID, sequence, chunk)
	})
}

func execPostgresMigrationStage(ctx context.Context, tx *sql.Tx, operation, query string, args ...any) error {
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return postgresMigrationStageError(operation, err)
	}
	return nil
}

func migrationStageJSON(payload []byte) any {
	if len(payload) == 0 {
		return nil
	}
	return string(payload)
}
