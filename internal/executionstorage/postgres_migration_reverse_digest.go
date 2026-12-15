// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
)

// Version 1 uses fixed relation/key order and explicitly typed SQL values.
// JSON cells distinguish SQL NULL from JSON null. Binary cells carry size
// and SHA-256, and timestamps carry their original UTC precision.
type reverseManifestRelation struct {
	name, columns, order, filter string
}

var reverseManifestRelations = []reverseManifestRelation{
	{"users", "id:i staff_id:i login_name:s chinese_name:s dept_id:i dept_name:s platform_role:s created_at:d updated_at:d", "id", ""},
	{"projects", "id:s business_domain_id:s project_key:s name:s owner_user_id:i payload:j created_at:d updated_at:d", `id COLLATE "C"`, ""},
	{"project_members", "project_id:s user_id:i role:s created_at:d", `project_id COLLATE "C", user_id`, ""},
	{"issues", "id:s project_id:s number:i title:s status:s kind:s source:s workflow_id:s assignee_user_id:i external_id:s payload:j created_at:d updated_at:d", `id COLLATE "C"`, ""},
	{"tasks", "id:s issue_id:s run_id:s status:s payload:j created_at:d updated_at:d", `id COLLATE "C"`, ""},
	{"workflows", "id:s name:s version:i revision:i status:s payload:j created_at:d updated_at:d", `id COLLATE "C"`, ""},
	{"generic_templates", "id:s name:s payload:j updated_at:d", `id COLLATE "C"`, ""},
	{"definition_revisions", "id:s kind:s entity_id:s version:i revision:i name:s payload:j created_at:d", `id COLLATE "C"`, "WHERE t.kind = 'workflow'"},
	{"runs", "id:s kind:s workflow_id:s status:s quota_bucket:s quota_project_id:s quota_parent_run_id:s quota_exempt:b admission_state:s queue_entered_at:d revision:i input:s human_context:s cancel_requested:b pause_requested:b sandbox_id:s repositories:j repository:j snapshot:j execution_context:j usage_json:j tool_calls:i telemetry_sequence:i log_sequence:i owner_instance_id:s lease_until:d execution_generation:i workspace_host:s workspace_root:s workspace_editor_id:i workspace_edit_until:d workspace_cleaned_at:d workspace_cleanup_not_before:d created_at:d updated_at:d", `id COLLATE "C"`, ""},
	{"run_dispatch_keys", "project_id:s dispatch_key:s fingerprint:s run_id:s created_at:d", `project_id COLLATE "C", dispatch_key COLLATE "C"`, ""},
	{"run_nodes", "run_id:s node_id:s status:s attempt:i payload:j", `run_id COLLATE "C", node_id COLLATE "C"`, ""},
	{"run_events", "run_id:s seq:i event_id:s node_id:s type:s message:s payload:j ts:d", `run_id COLLATE "C", seq`, ""},
	{"run_logs", "run_id:s seq:i payload:j", `run_id COLLATE "C", seq`, ""},
	{"run_telemetry", "run_id:s seq:i payload:j", `run_id COLLATE "C", seq`, ""},
	{"run_artifacts", "id:s run_id:s node_id:s attempt:i name:s path:s media_type:s size_bytes:i sha256:s repository_dir:s content:s blob_id:s created_at:d", `id COLLATE "C"`, ""},
	{"run_artifact_blobs", "run_id:s id:s size:i digest:s", `run_id COLLATE "C", id COLLATE "C"`, ""},
	{"run_artifact_blob_chunks", "run_id:s blob_id:s sequence:i data:x", `run_id COLLATE "C", blob_id COLLATE "C", sequence`, ""},
}

var reverseIssueDispatchManifestRelation = reverseManifestRelation{
	"issue_dispatch_attempts", "task_id:s generation:i issue_id:s issue_sequence:i project_id:s workflow_id:s state:s run_id:s actor_id:i reason:s finished_at:s reservation:j",
	`task_id COLLATE "C", generation`, "",
}

func reverseManifestRelationsForFormat(format string) []reverseManifestRelation {
	switch format {
	case postgresReverseMigrationFormat:
		return reverseManifestRelations
	case postgresReverseIssueDispatchMigrationFormat:
		return append(slices.Clone(reverseManifestRelations), reverseIssueDispatchManifestRelation)
	default:
		return nil
	}
}

func hashPostgresReverseRows(ctx context.Context, tx *sql.Tx, plan *PostgresMySQLReversePlan, stage bool) (string, error) {
	relations := reverseManifestRelationsForFormat(plan.DigestFormat)
	if relations == nil {
		return "", errors.New("unsupported PostgreSQL reverse manifest digest format")
	}
	if err := normalizePostgresMigrationEvidence(ctx, tx); err != nil {
		return "", err
	}
	if err := checkPostgresReverseDetachedRows(ctx, tx); err != nil {
		return "", err
	}
	if err := verifyPostgresReverseArtifactBytes(ctx, tx); err != nil {
		return "", err
	}
	digest := sha256.New()
	records := json.NewEncoder(digest)
	if err := records.Encode([]any{plan.DigestFormat, plan.ProjectID, plan.BatchID, plan.OriginalSourceSHA256, plan.ForwardStagedTargetSHA256}); err != nil {
		return "", err
	}
	for _, relation := range relations {
		columns := strings.Fields(relation.columns)
		if err := records.Encode([]any{relation.name, columns}); err != nil {
			return "", err
		}
		count, err := walkPostgresReverseRelation(ctx, tx, relation, columns, stage, false, func(values []any, _ []byte) error {
			return records.Encode(values)
		})
		if err != nil {
			return "", err
		}
		plan.Counts[relation.name] = count
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func walkPostgresReverseRelation(ctx context.Context, tx *sql.Tx, relation reverseManifestRelation, columns []string,
	stage, includeBytes bool, visit func([]any, []byte) error,
) (int, error) {
	projections := make([]string, 0, len(columns))
	var rawBytes string
	for _, field := range columns {
		name, kind, _ := strings.Cut(field, ":")
		column := "t." + name
		switch kind {
		case "j":
			column = "CASE WHEN " + column + " IS NULL THEN '[]'::jsonb ELSE jsonb_build_array(" + column + ") END"
		case "d":
			date := `CASE WHEN isfinite(` + column + `) THEN to_char(` + column +
				` AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') ELSE ` + column + `::text END`
			if stage {
				// Check before formatting so an out-of-range BC date cannot
				// be mistaken for the same year AD by the v1 format.
				date = `CASE WHEN ` + column + ` BETWEEN TIMESTAMPTZ '1000-01-01 00:00:00+00'
					AND TIMESTAMPTZ '9999-12-31 23:59:59.499999+00' THEN ` + date +
					` WHEN ` + column + ` IS NULL THEN NULL ELSE 'outside MySQL DATETIME(6)' END`
			}
			column = date
		case "x":
			if includeBytes {
				rawBytes = ", " + column
			}
			column = `jsonb_build_array(octet_length(` + column + `), encode(sha256(` + column + `), 'hex'))`
		}
		projections = append(projections, column)
	}
	rows, err := tx.QueryContext(ctx, `SELECT jsonb_build_array(`+strings.Join(projections, ",")+`)`+rawBytes+` FROM mantis_execution.`+
		relation.name+` t `+relation.filter+` ORDER BY `+relation.order)
	if err != nil {
		return 0, postgresMigrationStageError("read PostgreSQL reverse "+relation.name, err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var packed, body []byte
		dest := []any{&packed}
		if rawBytes != "" {
			dest = append(dest, &body)
		}
		if err := rows.Scan(dest...); err != nil {
			return 0, postgresMigrationStageError("decode PostgreSQL reverse "+relation.name, err)
		}
		var values []any
		decoder := json.NewDecoder(bytes.NewReader(packed))
		decoder.UseNumber()
		if err := decoder.Decode(&values); err != nil || len(values) != len(columns) {
			return 0, errors.New("PostgreSQL reverse row has invalid portable values")
		}
		for i, column := range columns {
			name, kind, _ := strings.Cut(column, ":")
			if kind == "d" && values[i] != nil {
				date, ok := values[i].(string)
				instant, err := time.Parse(time.RFC3339Nano, date)
				if !ok || err != nil || instant.Year() < 1000 {
					return 0, errors.New("PostgreSQL reverse has a timestamp outside the portable calendar range")
				}
			}
			if err := normalizeReversePortableJSON(relation.name+"."+name, &values[i]); err != nil {
				return 0, err
			}
			if stage && kind == "j" && !postgresReverseStageJSONNumbers(values[i]) {
				return 0, errors.New("PostgreSQL reverse stage has a JSON number outside its exact MySQL representation")
			}
		}
		if err := visit(values, body); err != nil {
			return 0, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, postgresMigrationStageError("stream PostgreSQL reverse "+relation.name, err)
	}
	return count, nil
}

func normalizeReversePortableJSON(field string, value *any) error {
	switch item := (*value).(type) {
	case string:
		return checkMySQLMigrationText(field, item)
	case json.Number:
		raw := item.String()
		if strings.Contains(raw, ".") && !strings.ContainsAny(raw, "eE") {
			raw = strings.TrimSuffix(strings.TrimRight(raw, "0"), ".")
		}
		if raw == "-0" {
			raw = "0"
		}
		*value = json.Number(raw)
	case []any:
		for i := range item {
			if err := normalizeReversePortableJSON(field, &item[i]); err != nil {
				return err
			}
		}
	case map[string]any:
		for name, current := range item {
			if err := checkMySQLMigrationText(field, name); err != nil {
				return err
			}
			if err := normalizeReversePortableJSON(field, &current); err != nil {
				return err
			}
			item[name] = current
		}
	}
	return nil
}
