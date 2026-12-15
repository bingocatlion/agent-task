// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func verifyPostgresMigrationCopy(ctx context.Context, target *sql.Tx, record postgresMigrationBatchRecord) error {
	actual, err := digestPostgresMigrationCopy(ctx, target, record)
	if err != nil {
		return err
	}
	if actual != record.TargetSHA256 {
		return errors.New("staged PostgreSQL migration content differs from the committed receipt")
	}
	return nil
}

func digestPostgresMigrationCopy(ctx context.Context, target *sql.Tx, record postgresMigrationBatchRecord) (string, error) {
	if err := normalizePostgresMigrationEvidence(ctx, target); err != nil {
		return "", err
	}
	if err := verifyPostgresStageDispatches(ctx, target, record); err != nil {
		return "", err
	}
	ledger, err := readPostgresIssueDispatchMigrationLedger(ctx, target, record.ProjectID)
	if err != nil {
		return "", err
	}
	if len(ledger.Attempts) != record.Counts.IssueDispatchAttempts || len(ledger.Tasks) != record.Counts.IssueDispatchTasks {
		return "", errors.New("staged PostgreSQL Issue dispatch row counts differ from the committed batch")
	}
	runIDs, err := json.Marshal(record.runIDs)
	if err != nil {
		return "", err
	}
	var actual int
	err = target.QueryRowContext(ctx, `SELECT count(*) FROM mantis_execution.runs r
		LEFT JOIN mantis_execution.issues i ON i.id = NULLIF(r.execution_context->>'issueId', '')
		WHERE r.id IN (SELECT jsonb_array_elements_text($1::jsonb)) OR r.quota_project_id = $2
			OR r.execution_context->>'projectId' = $2 OR i.project_id = $2 OR i.payload->>'projectId' = $2`,
		string(runIDs), record.ProjectID).Scan(&actual)
	if err != nil {
		return "", postgresMigrationStageError("read back PostgreSQL migration run scope", err)
	}
	counts := record.Counts
	expectedRuns := counts.PresentDispatches + counts.UnkeyedRoots + counts.ChildRuns
	if actual != expectedRuns || len(record.runIDs) != expectedRuns {
		return "", errors.New("staged PostgreSQL migration run scope differs from the committed batch")
	}

	digest := sha256.New()
	records := json.NewEncoder(digest)
	if err := records.Encode([]any{record.TargetDigestFormat, record.ProjectID, record.DispatchSHA256}); err != nil {
		return "", err
	}
	if err := writeIssueDispatchMigrationDigest(records, ledger); err != nil {
		return "", err
	}
	if !ledger.empty() {
		if err := records.Encode("issue-dispatch-anchors"); err != nil {
			return "", err
		}
		if _, err := digestPostgresStageRows(ctx, target, postgresIssueDispatchScope+`SELECT encode(sha256(convert_to(to_jsonb(i)::text, 'UTF8')), 'hex')
			FROM mantis_execution.issues i WHERE id IN (SELECT issue_id FROM scoped_attempts) ORDER BY id COLLATE "C"`,
			records, record.ProjectID); err != nil {
			return "", err
		}
	}
	// Primary key ordering is explicit and text keys use bytewise collation.
	// Each PostgreSQL row is hashed in the database: history and blob bodies
	// are streamed as fixed-size hashes without loading those bodies into Go.
	for _, table := range []struct {
		name, runIDColumn, order string
		count                    int
	}{
		{"runs", "id", `id COLLATE "C"`, expectedRuns},
		{"run_nodes", "run_id", `run_id COLLATE "C", node_id COLLATE "C"`, counts.Nodes},
		{"run_events", "run_id", `run_id COLLATE "C", seq`, counts.Events},
		{"run_logs", "run_id", `run_id COLLATE "C", seq`, counts.Logs},
		{"run_telemetry", "run_id", `run_id COLLATE "C", seq`, counts.Telemetry},
		{"run_artifacts", "run_id", `id COLLATE "C"`, counts.Artifacts},
		{"run_artifact_blobs", "run_id", `run_id COLLATE "C", id COLLATE "C"`, -1},
		{"run_artifact_blob_chunks", "run_id", `run_id COLLATE "C", blob_id COLLATE "C", sequence`, -1},
	} {
		if err := records.Encode(table.name); err != nil {
			return "", err
		}
		query := `SELECT encode(sha256(convert_to(to_jsonb(t)::text, 'UTF8')), 'hex') FROM mantis_execution.` + table.name +
			" AS t WHERE t." + table.runIDColumn + ` IN (SELECT jsonb_array_elements_text($1::jsonb)) ORDER BY ` + table.order
		actual, err := digestPostgresStageRows(ctx, target, query, records, string(runIDs))
		if err != nil {
			return "", err
		}
		if table.count >= 0 && actual != table.count {
			return "", fmt.Errorf("staged PostgreSQL migration row count differs for %s", table.name)
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func normalizePostgresMigrationEvidence(ctx context.Context, target *sql.Tx) error {
	// Keep PostgreSQL's JSONB rendering independent of client/session defaults.
	// Bytea output is part of the digest, including all artifact chunk bytes.
	if _, err := target.ExecContext(ctx, `SELECT set_config('TimeZone', 'UTC', true),
		set_config('DateStyle', 'ISO, YMD', true), set_config('bytea_output', 'hex', true),
		set_config('extra_float_digits', '3', true)`); err != nil {
		return postgresMigrationStageError("set stable PostgreSQL migration evidence formats", err)
	}
	return nil
}

func digestPostgresStageRows(ctx context.Context, target *sql.Tx, query string, records *json.Encoder, args ...any) (int, error) {
	rows, err := target.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, postgresMigrationStageError("read PostgreSQL stage row digests", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var digest string
		if err := rows.Scan(&digest); err != nil {
			return 0, postgresMigrationStageError("decode PostgreSQL stage row digest", err)
		}
		if err := records.Encode(digest); err != nil {
			return 0, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, postgresMigrationStageError("stream PostgreSQL stage row digests", err)
	}
	return count, nil
}

func verifyPostgresStageDispatches(ctx context.Context, target *sql.Tx, record postgresMigrationBatchRecord) error {
	rows, err := target.QueryContext(ctx, `SELECT d.dispatch_key, d.fingerprint, d.run_id, d.created_at, r.id IS NOT NULL
		FROM mantis_execution.run_dispatch_keys d LEFT JOIN mantis_execution.runs r ON r.id = d.run_id
		WHERE d.project_id = $1 ORDER BY d.dispatch_key COLLATE "C"`, record.ProjectID)
	if err != nil {
		return postgresMigrationStageError("read back original PostgreSQL dispatch receipts", err)
	}
	defer rows.Close()
	digest := sha256.New()
	records := json.NewEncoder(digest)
	var present, sealed, deleted int
	for rows.Next() {
		var key, fingerprint, runID, disposition string
		var createdAt time.Time
		var found bool
		if err := rows.Scan(&key, &fingerprint, &runID, &createdAt, &found); err != nil {
			return postgresMigrationStageError("decode original PostgreSQL dispatch receipt", err)
		}
		switch {
		case found:
			present++
			disposition = "present"
		case runID == "":
			sealed++
			disposition = "sealed"
		default:
			deleted++
			disposition = "deleted"
		}
		if err := writePostgresStageDispatchDigest(records, key, fingerprint, runID, disposition, createdAt); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return postgresMigrationStageError("stream original PostgreSQL dispatch receipts", err)
	}
	if present != record.Counts.PresentDispatches || sealed != record.Counts.SealedDispatches || deleted != record.Counts.DeletedDispatches ||
		hex.EncodeToString(digest.Sum(nil)) != record.DispatchSHA256 {
		return errors.New("original PostgreSQL dispatch identities or dispositions differ from the committed batch")
	}
	return nil
}
