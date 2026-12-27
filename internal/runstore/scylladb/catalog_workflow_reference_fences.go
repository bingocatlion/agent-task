// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/executionstorage"
)

const (
	workflowReferenceCatalogSuffix = "execution_workflow_reference_fences.cql"
	workflowReferenceFenceTable    = "mantis_execution_workflow_reference_fences"
)

//go:embed business_domain_migrations/execution_workflow_reference_fences.cql
var workflowReferenceFenceCQL string

func workflowReferenceCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, workflowReferenceCatalogSuffix)
}

func isWorkflowReferenceCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == workflowReferenceCatalogFilename(release.Version)
}

func hasWorkflowReferenceCatalogRelease(release executionstorage.Migration) bool {
	return isWorkflowReferenceCatalogRelease(release) || hasRunFamilyCatalogRelease(release)
}

func extendWorkflowReferenceCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isNativeMRTrackerCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB workflow reference catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(workflowReferenceFenceCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+workflowReferenceFenceTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB workflow reference catalog release")
	}
	columns := catalogClusteredColumns("workflow_id", "text", "kind", "int", map[string]string{
		"epoch": "bigint", "closed": "boolean", "operation_id": "uuid", "command_kind": "text",
		"command_key": "text", "fingerprint": "text", "settled": "boolean",
	})
	columns["generation"] = catalogColumn{"bigint", "partition_key", "none", 1}
	columns["shard"] = catalogColumn{"int", "partition_key", "none", 2}
	columns["entry_key"] = catalogColumn{"text", "clustering", "asc", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: workflowReferenceCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(workflowReferenceFenceCQL)))},
		tables:     []catalogTable{{name: workflowReferenceFenceTable, comment: "mantis-execution:workflow-reference-fences:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}
