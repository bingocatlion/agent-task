// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"agentflow/internal/executionstorage"
)

const (
	catalogHistoryTable              = "mantis_execution_schema_history"
	catalogCommandsTable             = "mantis_execution_run_commands"
	catalogRunIndexVersion           = 8
	catalogFixedAdmissionVersion     = 9
	catalogWorkerClaimVersion        = 10
	catalogFixedWorkerLeaseVersion   = 11
	catalogNativeCleanupVersion      = 12
	catalogWorkerRuntimeVersion      = 13
	catalogAssetStoreVersion         = 14
	catalogNativeApprovalVersion     = 15
	catalogNativeCheckpointVersion   = 16
	catalogIssueExecutionVersion     = 17
	catalogIssueDispatchVersion      = 18
	catalogIssueDeletionVersion      = 19
	catalogIssueCalendarVersion      = 20
	catalogProjectAutoVersion        = 21
	catalogMySQLRunHistoryVersion    = 22
	catalogMySQLProjectStageVersion  = 23
	catalogMySQLHandoffVersion       = 24
	catalogMySQLIssueDispatchVersion = 26
	catalogPrepared                  = "prepared"
	catalogApplied                   = "applied"
)

//go:embed migrations/*.cql
var catalogFiles embed.FS

type catalogColumn struct {
	dataType string
	kind     string
	order    string
	position int
}

type catalogTable struct {
	name    string
	comment string
	columns map[string]catalogColumn
	ttl     int
}

type catalogMigration struct {
	executionstorage.Migration
	tables     []catalogTable
	statements []string
	additions  []catalogColumnAddition
}

type catalogColumnAddition struct {
	table    string
	name     string
	dataType string
}

func (addition catalogColumnAddition) statement() string {
	return "ALTER TABLE @keyspace@." + addition.table + " ADD " + addition.name + " " + addition.dataType
}

func (addition catalogColumnAddition) apply(table catalogTable) catalogTable {
	table.columns = maps.Clone(table.columns)
	table.columns[addition.name] = catalogColumn{addition.dataType, "regular", "none", -1}
	return table
}

var releaseAdditions = map[int][]catalogColumnAddition{
	catalogMySQLProjectStageVersion: {{mySQLRunPublicationTable, "receipt", "blob"}},
	catalogMySQLRunHistoryVersion:   {{catalogCommandsTable, "mysql_dispatch_origin", "blob"}},
	catalogProjectAutoVersion:       {{catalogCommandsTable, "project_auto_abandoned_ns", "bigint"}},
	5:                               {{projectTable, "join_requests", "blob"}, {projectTable, "credential_metadata", "blob"}, {projectTable, "credential_values", "blob"}},
	6:                               {{projectTable, "repositories", "blob"}, {projectTable, "repository_transfer", "text"}},
	catalogRunIndexVersion:          {{catalogCommandsTable, "run_header", "blob"}},
	catalogFixedAdmissionVersion:    {{catalogCommandsTable, "fixed_admission", "blob"}},
	catalogWorkerClaimVersion: {
		{catalogCommandsTable, "worker_claim", "blob"},
		{catalogCommandsTable, "worker_claim_until_ms", "bigint"},
		{projectTable, "worker_claim_guard", "blob"},
		{runnerRegistryTable, "worker_claim_guard", "blob"},
	},
	catalogFixedWorkerLeaseVersion: {
		{catalogCommandsTable, "worker_takeover_id", "uuid"},
		{catalogCommandsTable, "worker_surrender_id", "uuid"},
		{catalogCommandsTable, "native_script", "blob"},
	},
	catalogNativeCleanupVersion:  {{catalogCommandsTable, "native_cleanup", "blob"}},
	catalogNativeApprovalVersion: {{catalogCommandsTable, "native_approval", "blob"}},
	catalogNativeCheckpointVersion: {
		{catalogCommandsTable, "native_checkpoint", "blob"},
		{catalogCommandsTable, "native_checkpoint_until_ms", "bigint"},
	},
	catalogIssueExecutionVersion: {
		{issueContentTable, "execution_links", "bigint"},
		{issueContentTable, "execution_pending", "bigint"},
	},
	catalogIssueDispatchVersion: {{issueContentTable, "dispatch_reservation", "text"}},
	catalogIssueDeletionVersion: {
		{issueContentTable, "deletion_state", "text"},
		{catalogCommandsTable, "issue_deletion_id", "uuid"},
	},
}

type catalogRecord struct {
	version   int
	filename  string
	digest    string
	batch     string
	state     string
	startedAt time.Time
	appliedAt time.Time
}

func catalogColumns(partitionKey, partitionType string, regular map[string]string) map[string]catalogColumn {
	columns := make(map[string]catalogColumn, len(regular)+1)
	columns[partitionKey] = catalogColumn{partitionType, "partition_key", "none", 0}
	for name, dataType := range regular {
		columns[name] = catalogColumn{dataType, "regular", "none", -1}
	}
	return columns
}

func catalogClusteredColumns(partitionKey, partitionType, clusterKey, clusterType string, regular map[string]string) map[string]catalogColumn {
	columns := catalogColumns(partitionKey, partitionType, regular)
	columns[clusterKey] = catalogColumn{clusterType, "clustering", "asc", 0}
	return columns
}

func catalogTaskOrderColumns(partitionKey, partitionType string) map[string]catalogColumn {
	columns := catalogClusteredColumns(partitionKey, partitionType, "created_ms", "bigint", nil)
	columns["task_id"] = catalogColumn{"text", "clustering", "asc", 1}
	return columns
}

var releaseTables = [][]catalogTable{{
	{name: catalogHistoryTable, comment: "mantis-execution:catalog-history:v1", columns: catalogColumns("version", "int", map[string]string{
		"filename": "text", "sha256": "text", "state": "text", "batch_id": "text", "started_at": "timestamp", "applied_at": "timestamp",
	})},
	{name: catalogCommandsTable, comment: "mantis-execution:run-commands:v1", columns: catalogColumns("command_id", "text", map[string]string{
		"project_id": "text", "dispatch_key": "text", "fingerprint": "text", "command_state": "text", "command_version": "bigint",
		"lease_owner": "text", "lease_generation": "bigint", "lease_until_ms": "bigint", "run_status": "text", "operation_id": "uuid", "run_payload": "blob",
	})},
}, {
	{name: "mantis_execution_accounts", comment: "mantis-execution:accounts:v2", columns: catalogColumns("account_id", "bigint", map[string]string{
		"canonical_login": "text", "account_kind": "text", "account_state": "text", "account_version": "bigint",
		"account_nonce": "uuid", "operation_id": "uuid", "profile": "blob", "password_hash": "blob",
	})},
	{name: "mantis_execution_account_bootstrap", comment: "mantis-execution:account-bootstrap:v2", columns: catalogColumns("bootstrap_key", "text", map[string]string{
		"bootstrap_state": "text", "bootstrap_mode": "text", "account_id": "bigint", "account_nonce": "uuid", "bootstrap_version": "bigint", "operation_id": "uuid",
	})},
	{name: "mantis_execution_api_tokens", comment: "mantis-execution:api-tokens:v2", columns: catalogColumns("token_hash", "text", map[string]string{
		"token_id": "text", "user_id": "bigint", "name": "text", "prefix": "text", "created_ns": "bigint", "expires_ns": "bigint",
		"revoked_ns": "bigint", "last_used_ns": "bigint", "revocation_id": "uuid",
	})},
	{name: "mantis_execution_api_token_ids", comment: "mantis-execution:api-token-ids:v2", columns: catalogColumns("token_id", "text", map[string]string{
		"user_id": "bigint", "token_hash": "text",
	})},
	{name: "mantis_execution_api_tokens_by_user", comment: "mantis-execution:api-tokens-by-user:v2", columns: catalogClusteredColumns("user_id", "bigint", "token_id", "text", map[string]string{"token_hash": "text"})},
	{name: "mantis_execution_projects", comment: "mantis-execution:projects:v2", columns: catalogColumns("project_id", "text", map[string]string{
		"owner_user_id": "bigint", "members": "blob", "roster_version": "bigint", "project_version": "bigint", "operation_id": "uuid",
		"archived_at": "timestamp", "archived_by": "bigint", "created_at": "timestamp", "updated_at": "timestamp", "settings": "blob",
	})},
	{name: "mantis_execution_projects_by_user", comment: "mantis-execution:projects-by-user:v2", columns: catalogClusteredColumns("user_id", "bigint", "project_id", "text", nil)},
}, {
	{name: "mantis_execution_runners", comment: "mantis-execution:runners:v3", columns: catalogColumns("runner_id", "text", map[string]string{
		"owner_user_id": "bigint", "runner_state": "text", "runner_status": "text", "row_version": "bigint", "operation_id": "uuid", "session_hash": "text",
		"session_generation": "bigint", "session_expires_ms": "bigint", "last_seen_ms": "bigint", "created_ms": "bigint", "updated_ms": "bigint",
		"cleanup_pending": "boolean", "profile": "blob", "shares": "blob",
	})},
	{name: "mantis_execution_runner_sessions", comment: "mantis-execution:runner-sessions:v3", columns: catalogColumns("session_hash", "text", map[string]string{
		"runner_id": "text", "session_generation": "bigint",
	})},
	{name: "mantis_execution_runners_by_scope", comment: "mantis-execution:runners-by-scope:v3", columns: map[string]catalogColumn{
		"scope": {"text", "partition_key", "none", 0}, "bucket": {"int", "partition_key", "none", 1}, "runner_id": {"text", "clustering", "asc", 0},
	}},
	{name: "mantis_execution_runner_tasks", comment: "mantis-execution:runner-tasks:v3", columns: catalogClusteredColumns("task_id", "text", "cursor", "bigint", map[string]string{
		"runner_id": "text", "run_id": "text", "node_id": "text", "provider": "text", "task_status": "text", "desired_state": "text", "lease_owner": "text",
		"attempt": "int", "max_attempts": "int", "lease_until_ms": "bigint", "created_ms": "bigint", "updated_ms": "bigint", "started_ms": "bigint",
		"completed_ms": "bigint", "task_version": "bigint", "operation_id": "uuid", "event_cursor": "bigint", "lease_expired": "boolean",
		"input_payload": "blob", "result_payload": "blob", "event_payload": "blob",
	})},
	{name: "mantis_execution_runner_task_queue", comment: "mantis-execution:runner-task-queue:v3", columns: catalogTaskOrderColumns("runner_id", "text")},
	{name: "mantis_execution_runner_task_by_run", comment: "mantis-execution:runner-task-by-run:v3", columns: catalogTaskOrderColumns("run_id", "text")},
	{name: "mantis_execution_runner_task_catalog", comment: "mantis-execution:runner-task-catalog:v3", columns: catalogTaskOrderColumns("bucket", "int")},
	{name: "mantis_execution_runner_task_active", comment: "mantis-execution:runner-task-active:v3", columns: catalogClusteredColumns("bucket", "int", "task_id", "text", nil)},
	{name: "mantis_execution_artifact_blobs", comment: "mantis-execution:artifact-blobs:v3", columns: catalogColumns("artifact_key", "text", map[string]string{
		"run_id": "text", "blob_id": "text", "upload_id": "uuid", "size": "bigint", "chunks": "int", "digest": "text",
	})},
	{name: "mantis_execution_artifact_chunks", comment: "mantis-execution:artifact-chunks:v3", columns: catalogClusteredColumns("upload_id", "uuid", "sequence", "int", map[string]string{
		"data": "blob", "digest": "text",
	})},
}, {
	{name: "mantis_execution_workflows", comment: "mantis-execution:workflows:v4", columns: catalogWorkflowColumns()},
	{name: "mantis_execution_workflows_by_bucket", comment: "mantis-execution:workflows-by-bucket:v4", columns: catalogWorkflowBucketColumns()},
}, {
	{name: projectResourceIDsTable, comment: "mantis-execution:project-resource-ids:v5", columns: catalogColumns("resource_id", "text", map[string]string{"project_id": "text"})},
}, {
	{name: repositoryDirectoryTable, comment: "mantis-execution:repository-directory:v6", columns: catalogClusteredColumns("repository_id", "text", "record_id", "text", map[string]string{
		"project_id": "text", "scope_id": "uuid", "row_version": "bigint", "operation_id": "uuid", "move_id": "text", "phase": "text", "payload": "blob",
	})},
}, {
	{name: "mantis_execution_sandboxes", comment: "mantis-execution:sandboxes:v7", columns: catalogColumns("sandbox_id", "text", map[string]string{
		"project_id": "text", "row_version": "bigint", "operation_id": "uuid", "deleted": "boolean", "payload": "blob",
	})},
	{name: "mantis_execution_sandboxes_by_bucket", comment: "mantis-execution:sandboxes-by-bucket:v7", columns: catalogClusteredColumns("bucket", "int", "sandbox_id", "text", nil)},
}, {
	{name: "mantis_execution_run_index_buckets", comment: "mantis-execution:run-index-buckets:v8", columns: map[string]catalogColumn{
		"scope": {"text", "partition_key", "none", 0},
		"shard": {"int", "partition_key", "none", 1},
		"month": {"int", "clustering", "desc", 0},
	}},
	{name: "mantis_execution_run_index", comment: "mantis-execution:run-index:v8", columns: map[string]catalogColumn{
		"scope":         {"text", "partition_key", "none", 0},
		"shard":         {"int", "partition_key", "none", 1},
		"month":         {"int", "partition_key", "none", 2},
		"created_at_ns": {"bigint", "clustering", "desc", 0},
		"command_id":    {"text", "clustering", "asc", 1},
	}},
}, {
	{name: "mantis_execution_fixed_admission", comment: "mantis-execution:fixed-admission:v9", columns: map[string]catalogColumn{
		"runner_id": {"text", "partition_key", "none", 0},
		"kind":      {"int", "clustering", "asc", 0},
		"sequence":  {"bigint", "clustering", "asc", 1},
		"run_id":    {"text", "clustering", "asc", 2},
		"version":   {"bigint", "regular", "none", -1},
		"next_seq":  {"bigint", "regular", "none", -1},
		"occupied":  {"int", "regular", "none", -1},
		"receipt":   {"blob", "regular", "none", -1},
	}},
}, {}, {}, {}, {
	{name: "mantis_execution_issues", comment: "mantis-execution:issues:v13", columns: catalogIssueColumns()},
	{name: "mantis_execution_issue_index", comment: "mantis-execution:issue-index:v13", columns: map[string]catalogColumn{
		"scope":    {"text", "partition_key", "none", 0},
		"bucket":   {"int", "partition_key", "none", 1},
		"issue_id": {"text", "clustering", "asc", 0},
	}},
	{name: "mantis_execution_issue_image_chunks", comment: "mantis-execution:issue-image-chunks:v13", columns: catalogIssueImageColumns()},
	{name: "mantis_execution_issue_counters", comment: "mantis-execution:issue-counters:v13", columns: catalogColumns("project_id", "text", map[string]string{
		"value": "bigint", "operation_id": "uuid",
	})},
	{name: "mantis_execution_issue_comment_ids", comment: "mantis-execution:issue-comment-ids:v13", columns: catalogColumns("comment_id", "text", map[string]string{
		"issue_id": "text",
	})},
	{name: "mantis_execution_engine_instances", comment: "mantis-execution:engine-instances:v13", columns: catalogClusteredColumns("bucket", "int", "instance_id", "text", map[string]string{
		"role": "text", "control_url": "text", "workspace_host": "text", "heartbeat_ms": "bigint",
	})},
}, {
	{name: "mantis_execution_asset_catalog", comment: "mantis-execution:asset-catalog:v14", columns: catalogAssetColumns()},
	{name: "mantis_execution_asset_files", comment: "mantis-execution:asset-files:v14", columns: catalogAssetFileColumns()},
}, {}, {
	{name: "mantis_execution_workspace_checkpoint_chunks", comment: "mantis-execution:workspace-checkpoint-chunks:v16", columns: map[string]catalogColumn{
		"archive_id":  {"uuid", "partition_key", "none", 0},
		"bucket":      {"int", "partition_key", "none", 1},
		"chunk_index": {"int", "clustering", "asc", 0},
		"run_id":      {"text", "regular", "none", -1},
		"data":        {"blob", "regular", "none", -1},
		"sha256":      {"text", "regular", "none", -1},
	}},
}, {}, {
	{name: issueDispatchRecoveryTable, comment: "mantis-execution:issue-dispatch-recovery:v18", columns: map[string]catalogColumn{
		"bucket":        {"int", "partition_key", "none", 0},
		"issue_id":      {"text", "clustering", "asc", 0},
		"head_revision": {"bigint", "clustering", "asc", 1},
		"request_key":   {"text", "clustering", "asc", 2},
		"created_ms":    {"bigint", "regular", "none", -1},
	}},
}, {}, {
	{name: issueCalendarAuthorityTable, comment: "mantis-execution:issue-calendar:v20", columns: map[string]catalogColumn{
		"schedule_id":    {"text", "partition_key", "none", 0},
		"kind":           {"int", "clustering", "asc", 0},
		"due_ms":         {"bigint", "clustering", "desc", 1},
		"project_id":     {"text", "regular", "none", -1},
		"revision":       {"bigint", "regular", "none", -1},
		"operation_id":   {"uuid", "regular", "none", -1},
		"ready_ms":       {"bigint", "regular", "none", -1},
		"lease_until_ms": {"bigint", "regular", "none", -1},
		"payload":        {"blob", "regular", "none", -1},
	}},
	{name: issueCalendarProjectTable, comment: "mantis-execution:issue-calendar-project:v20", columns: catalogClusteredColumns("project_id", "text", "schedule_id", "text", map[string]string{
		"predecessor_revision": "bigint", "operation_id": "uuid", "staged_ms": "bigint",
	})},
	{name: issueCalendarDueTable, comment: "mantis-execution:issue-calendar-due:v20", columns: map[string]catalogColumn{
		"bucket":               {"int", "partition_key", "none", 0},
		"ready_ms":             {"bigint", "clustering", "asc", 0},
		"schedule_id":          {"text", "clustering", "asc", 1},
		"operation_id":         {"uuid", "clustering", "asc", 2},
		"project_id":           {"text", "regular", "none", -1},
		"predecessor_revision": {"bigint", "regular", "none", -1},
		"staged_ms":            {"bigint", "regular", "none", -1},
	}},
}, {
	{name: projectAutoQueueTable, comment: "mantis-execution:project-auto-queue:v21", columns: map[string]catalogColumn{
		"dispatch_key": {"text", "regular", "none", -1},
		"scope":        {"text", "partition_key", "none", 0},
		"bucket":       {"int", "partition_key", "none", 1},
		"queued_ns":    {"bigint", "clustering", "asc", 0},
		"run_id":       {"text", "clustering", "asc", 1},
		"project_id":   {"text", "regular", "none", -1},
	}},
}, {
	{name: mySQLRunAliasTable, comment: "mantis-execution:mysql-run-aliases:v22", columns: catalogColumns("run_id", "text", map[string]string{
		"command_id": "text", "batch_id": "uuid", "operation_id": "uuid",
	})},
	{name: mySQLRunPublicationTable, comment: "mantis-execution:mysql-run-publications:v22", columns: catalogColumns("project_id", "text", map[string]string{
		"batch_id": "uuid", "source_identity_sha256": "text", "source_sha256": "text", "dispatch_manifest": "blob",
	})},
}, {
	{name: mySQLStageClaimTable, comment: "mantis-execution:mysql-stage-claim:v23", columns: catalogColumns("scope", "text", map[string]string{
		"intent": "blob",
	})},
	{name: mySQLStageRowsTable, comment: "mantis-execution:mysql-stage-rows:v23", columns: map[string]catalogColumn{
		"batch_id":  {"uuid", "partition_key", "none", 0},
		"kind":      {"text", "partition_key", "none", 1},
		"position":  {"bigint", "clustering", "asc", 0},
		"source_id": {"text", "regular", "none", -1},
		"data":      {"blob", "regular", "none", -1},
		"digest":    {"text", "regular", "none", -1},
	}},
}, {
	{name: mySQLHandoffTable, comment: "mantis-execution:mysql-handoff:v24", columns: catalogColumns("scope", "text", map[string]string{
		"receipt": "blob",
	})},
}, {
	{name: gitHTTPSHostTable, comment: "mantis-execution:git-https-hosts:v25", columns: catalogClusteredColumns("bucket", "int", "authority", "text", map[string]string{
		"platform": "text", "addresses": "blob", "revision": "uuid",
	})},
	{name: gitHTTPSCredentialTable, comment: "mantis-execution:git-https-credentials:v25", columns: catalogClusteredColumns("owner_user_id", "bigint", "credential_id", "text", map[string]string{
		"authority": "text", "name": "text", "username": "text", "platform": "text", "token_box": "text", "revision": "uuid",
	})},
}}

func catalogAssetColumns() map[string]catalogColumn {
	columns := catalogClusteredColumns("catalog", "text", "kind", "int", map[string]string{
		"revision": "bigint", "operation_id": "uuid", "payload": "blob", "files": "blob",
	})
	columns["asset_id"] = catalogColumn{"text", "clustering", "asc", 1}
	columns["variant"] = catalogColumn{"text", "clustering", "asc", 2}
	return columns
}

func catalogAssetFileColumns() map[string]catalogColumn {
	columns := catalogClusteredColumns("snapshot_id", "uuid", "file_path", "text", map[string]string{
		"data": "blob", "digest": "text",
	})
	columns["sequence"] = catalogColumn{"int", "clustering", "asc", 1}
	return columns
}

func catalogIssueColumns() map[string]catalogColumn {
	columns := catalogClusteredColumns("issue_id", "text", "kind", "int", map[string]string{
		"project_id": "text", "issue_number": "bigint", "revision": "bigint", "operation_id": "uuid",
		"created_ns": "bigint", "payload": "blob", "images": "blob",
	})
	columns["entry_id"] = catalogColumn{"text", "clustering", "asc", 1}
	return columns
}

func catalogIssueImageColumns() map[string]catalogColumn {
	columns := catalogClusteredColumns("snapshot_id", "uuid", "image_position", "int", map[string]string{
		"data": "blob", "digest": "text",
	})
	columns["sequence"] = catalogColumn{"int", "clustering", "asc", 1}
	return columns
}

func catalogWorkflowColumns() map[string]catalogColumn {
	columns := catalogClusteredColumns("workflow_id", "text", "generic", "boolean", map[string]string{
		"row_version": "bigint", "generation": "bigint", "revision": "int", "project_id": "text", "deleted": "boolean", "operation_id": "uuid",
		"updated_ns": "bigint", "payload": "blob",
	})
	columns["revision_key"] = catalogColumn{"int", "clustering", "asc", 1}
	return columns
}

func catalogWorkflowBucketColumns() map[string]catalogColumn {
	columns := catalogClusteredColumns("bucket", "int", "workflow_id", "text", nil)
	columns["generic"] = catalogColumn{"boolean", "clustering", "asc", 1}
	return columns
}

func readCatalogPlan() ([]catalogMigration, error) {
	files, err := catalogFiles.ReadDir("migrations")
	if err != nil || len(files) != len(releaseTables) || len(files) == 0 {
		return nil, errors.New("invalid embedded ScyllaDB execution migration directory")
	}
	result := make([]catalogMigration, 0, len(files))
	seen := make(map[string]catalogTable)
	for i, file := range files {
		name := file.Name()
		if !strings.HasPrefix(name, fmt.Sprintf("%03d_", i+1)) || !strings.HasSuffix(name, ".cql") {
			return nil, fmt.Errorf("invalid embedded ScyllaDB execution migration at version %d", i+1)
		}
		contents, err := catalogFiles.ReadFile("migrations/" + name)
		if err != nil {
			return nil, err
		}
		tables := releaseTables[i]
		additions := releaseAdditions[i+1]
		parts := strings.Split(strings.TrimSpace(string(contents)), ";")
		statementCount := len(tables) + len(additions)
		if len(parts) != statementCount+1 || parts[statementCount] != "" || statementCount == 0 {
			return nil, fmt.Errorf("invalid CQL statements in ScyllaDB execution migration %q", name)
		}
		for j, table := range tables {
			parts[j] = strings.TrimSpace(parts[j])
			prefix := "CREATE TABLE IF NOT EXISTS @keyspace@." + table.name + " ("
			if _, exists := seen[table.name]; exists || !strings.HasPrefix(parts[j], prefix) {
				return nil, fmt.Errorf("ScyllaDB execution migration %q must add its declared tables", name)
			}
			seen[table.name] = table
		}
		for j, addition := range additions {
			original, exists := seen[addition.table]
			_, hasColumn := original.columns[addition.name]
			if !exists || addition.table == catalogHistoryTable || hasColumn || strings.TrimSpace(parts[len(tables)+j]) != addition.statement() {
				return nil, fmt.Errorf("invalid ScyllaDB column addition in migration %q", name)
			}
			seen[addition.table] = addition.apply(original)
		}
		result = append(result, catalogMigration{
			Migration: executionstorage.Migration{Version: i + 1, Filename: name, SHA256: fmt.Sprintf("%x", sha256.Sum256(contents))},
			tables:    tables, statements: parts[:len(tables)], additions: additions,
		})
	}
	if result[0].tables[0].name != catalogHistoryTable {
		return nil, errors.New("invalid ScyllaDB execution migration ledger bootstrap")
	}
	return result, nil
}

// catalogTableShapes includes exact intermediate shapes only while the next
// revision has a durable prepared receipt. Applied changes are mandatory.
func catalogTableShapes(table catalogTable, plan []catalogMigration, applied int, prepared bool) []catalogTable {
	shapes := []catalogTable{table}
	for _, step := range plan {
		if step.Version > applied && (!prepared || step.Version != applied+1) {
			break
		}
		for _, addition := range step.additions {
			if addition.table != table.name {
				continue
			}
			table = addition.apply(table)
			if step.Version <= applied {
				shapes[0] = table
			} else {
				shapes = append(shapes, table)
			}
		}
	}
	return shapes
}

func newCatalogAudit(plan []catalogMigration) executionstorage.Audit {
	audit := executionstorage.Audit{Service: "mantis-execution", Driver: "scylladb", TargetVersion: len(plan), History: []executionstorage.Migration{}, Pending: []executionstorage.Migration{}}
	for _, step := range plan {
		audit.Pending = append(audit.Pending, step.Migration)
	}
	return audit
}

func inspectCatalogRecords(records []catalogRecord, plan []catalogMigration) (executionstorage.Audit, error) {
	audit := newCatalogAudit(plan)
	slices.SortFunc(records, func(a, b catalogRecord) int { return cmp.Compare(a.version, b.version) })
	for index, row := range records {
		if index >= len(plan) || row.version != index+1 || audit.Version != index {
			return audit, errors.New("ScyllaDB execution migration ledger has a skipped or unsupported version")
		}
		step := plan[index]
		if row.filename != step.Filename || row.digest != step.SHA256 || row.batch == "" || row.startedAt.IsZero() {
			return audit, fmt.Errorf("ScyllaDB execution migration %d digest or audit metadata differs from the embedded CQL", row.version)
		}
		applied := step.Migration
		applied.BatchID = row.batch
		switch {
		case row.state == catalogPrepared && row.appliedAt.IsZero() && index == len(records)-1:
			audit.Attempts = append(audit.Attempts, executionstorage.MigrationAttempt{
				Migration: applied, State: catalogPrepared, StartedAt: catalogTime(row.startedAt),
			})
		case row.state == catalogApplied && !row.appliedAt.IsZero() && !row.appliedAt.Before(row.startedAt):
			applied.Applied = catalogTime(row.appliedAt)
			audit.History = append(audit.History, applied)
			audit.Pending = audit.Pending[1:]
			audit.Version = row.version
		default:
			return audit, fmt.Errorf("ScyllaDB execution migration %d has invalid or skipped application state", row.version)
		}
	}
	return audit, nil
}

func catalogTime(value time.Time) string { return value.UTC().Format(time.RFC3339Nano) }
