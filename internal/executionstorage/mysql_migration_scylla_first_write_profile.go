// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"maps"
	"regexp"
	"slices"
	"strings"
)

const scyllaMySQLFirstWriteTable = "execution_scylladb_first_write_grants"
const scyllaMySQLFirstWriteScope = "project-dispatch-runner-execution-and-approval"
const mySQLExecutionReleaseHistory = "mantis_execution_schema_history"

var scyllaMySQLBusinessTablePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

type ScyllaMySQLFirstWriteTableGrant struct {
	Table      string   `json:"table"`
	Privileges []string `json:"privileges"`
}

type ScyllaMySQLFirstWriteRoleGrants struct {
	Role    string                            `json:"role"`
	Account string                            `json:"account"`
	TLS     string                            `json:"tls"`
	Tables  []ScyllaMySQLFirstWriteTableGrant `json:"tables"`
}

type ScyllaMySQLFirstWriteGrantManifest struct {
	Version                 int                             `json:"version"`
	Scope                   string                          `json:"scope"`
	ProjectID               string                          `json:"projectId"`
	Database                string                          `json:"database"`
	CandidateIdentitySHA256 string                          `json:"candidateIdentitySha256"`
	API                     ScyllaMySQLFirstWriteRoleGrants `json:"api"`
	Worker                  ScyllaMySQLFirstWriteRoleGrants `json:"worker"`
	WorkspaceCheckpoints    bool                            `json:"workspaceCheckpoints,omitempty"`
}

// NewScyllaMySQLFirstWriteGrantManifest scopes the normal project, dispatch,
// Runner execution and approval path. Catalog uses the tables parsed from
// all GORM models because startup verifies their columns and indexes.
// This profile must be exercised in a real fixture before runtime admission.
func NewScyllaMySQLFirstWriteGrantManifest(i ScyllaMySQLOrdinaryReturnIntent, catalog []string) (ScyllaMySQLFirstWriteGrantManifest, error) {
	return newScyllaMySQLFirstWriteGrantManifest(i, catalog, false)
}

func newScyllaMySQLFirstWriteGrantManifest(i ScyllaMySQLOrdinaryReturnIntent, catalog []string, checkpoints bool) (ScyllaMySQLFirstWriteGrantManifest, error) {
	var zero ScyllaMySQLFirstWriteGrantManifest
	if err := i.Validate(); err != nil {
		return zero, err
	}
	tables := make([]string, 0, len(catalog)+4)
	for _, table := range catalog {
		// The GORM model list must never introduce read access to maintenance
		// archives, account metadata or arbitrary MySQL schemas.
		if !scyllaMySQLBusinessTablePattern.MatchString(table) || strings.HasPrefix(table, "execution_") || table == mySQLExecutionReleaseHistory {
			return zero, errFirstWriteGrantRelease
		}
		tables = append(tables, table)
	}
	if !catalogContainsFirstWriteTables(tables) {
		return zero, errFirstWriteGrantRelease
	}
	workerMutations := firstWriteWorkerMutations
	if checkpoints {
		workerMutations = scyllaCheckpointWorkerMutations(tables)
		if workerMutations == nil {
			return zero, errFirstWriteGrantRelease
		}
	}
	tables = append(tables, mySQLExecutionReleaseHistory, scyllaMySQLActivationBaselineTable, scyllaMySQLOrdinaryReturnTable, scyllaMySQLFirstWriteTable)
	slices.Sort(tables)
	tables = slices.Compact(tables)
	api := ScyllaMySQLFirstWriteRoleGrants{Role: "api", Account: i.ProspectiveAPI, TLS: "required"}
	worker := ScyllaMySQLFirstWriteRoleGrants{Role: "worker", Account: i.Baseline.ProspectiveRuntime, TLS: "required"}
	for _, table := range tables {
		api.Tables = append(api.Tables, firstWriteTableGrant(table, firstWriteAPIMutations))
		worker.Tables = append(worker.Tables, firstWriteTableGrant(table, workerMutations))
	}
	binding := i.Baseline.Return.Binding()
	return ScyllaMySQLFirstWriteGrantManifest{
		Version: 1, Scope: scyllaMySQLFirstWriteScope, ProjectID: binding.Source.ProjectID, Database: binding.CandidateDatabase,
		CandidateIdentitySHA256: binding.CandidateIdentitySHA256, API: api, Worker: worker, WorkspaceCheckpoints: checkpoints,
	}, nil
}

// Both roles may commit Run snapshots and their node, event, observation and
// artifact projections. Both interact with durable Runner task results. The
// API creates dispatches and approves Runs, and the Worker claims and advances
// them. Do not grant either account general access to administrative writes.
var firstWriteSharedMutations = map[string][]string{
	"run_admission_locks":      {"INSERT", "UPDATE"},
	"runs":                     {"INSERT", "UPDATE"},
	"run_nodes":                {"INSERT", "UPDATE"},
	"run_events":               {"INSERT", "UPDATE"},
	"run_logs":                 {"INSERT", "UPDATE"},
	"run_telemetry":            {"INSERT", "UPDATE"},
	"run_artifacts":            {"INSERT", "UPDATE"},
	"run_artifact_blobs":       {"INSERT", "UPDATE", "DELETE"},
	"run_artifact_blob_chunks": {"INSERT", "UPDATE", "DELETE"},
	"runner_tasks":             {"INSERT", "UPDATE"},
	"runner_task_events":       {"INSERT", "UPDATE"},
}

var firstWriteAPIMutations = map[string][]string{
	"projects":                         {"INSERT", "UPDATE"},
	"project_members":                  {"INSERT", "UPDATE", "DELETE"},
	"tasks":                            {"INSERT", "UPDATE"},
	"issues":                           {"UPDATE"},
	"issue_dispatch_attempts":          {"INSERT", "UPDATE"},
	"run_dispatch_keys":                {"INSERT", "UPDATE"},
	"runners":                          {"INSERT", "UPDATE"},
	"notification_deliveries":          {"INSERT", "UPDATE"},
	"notification_retry_receipts":      {"INSERT", "UPDATE"},
	"notification_bot_target_receipts": {"INSERT", "UPDATE"},
}

var firstWriteWorkerMutations = map[string][]string{
	"engine_instances": {"INSERT", "UPDATE", "DELETE"},
	"run_asset_pins":   {"INSERT", "UPDATE"},
}

func scyllaCheckpointWorkerMutations(tables []string) map[string][]string {
	if !slices.Contains(tables, "run_workspace_checkpoints") || !slices.Contains(tables, "run_workspace_checkpoint_chunks") {
		return nil
	}
	worker := maps.Clone(firstWriteWorkerMutations)
	worker["run_workspace_checkpoints"] = []string{"INSERT", "UPDATE"}
	worker["run_workspace_checkpoint_chunks"] = []string{"INSERT", "DELETE"}
	return worker
}

func catalogContainsFirstWriteTables(tables []string) bool {
	for _, mutations := range []map[string][]string{firstWriteSharedMutations, firstWriteAPIMutations, firstWriteWorkerMutations} {
		for table := range mutations {
			if !slices.Contains(tables, table) {
				return false
			}
		}
	}
	return true
}

func firstWriteTableGrant(table string, role map[string][]string) ScyllaMySQLFirstWriteTableGrant {
	privileges := append([]string{"SELECT"}, firstWriteSharedMutations[table]...)
	privileges = append(privileges, role[table]...)
	slices.Sort(privileges)
	return ScyllaMySQLFirstWriteTableGrant{Table: table, Privileges: slices.Compact(privileges)}
}
