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
	runFamilyCatalogSuffix = "execution_run_families.cql"
	runFamilyTable         = "mantis_execution_run_families"
)

//go:embed business_domain_migrations/execution_run_families.cql
var runFamilyCatalogCQL string

func runFamilyCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, runFamilyCatalogSuffix)
}

func isRunFamilyCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == runFamilyCatalogFilename(release.Version)
}

func hasRunFamilyCatalogRelease(release executionstorage.Migration) bool {
	return isRunFamilyCatalogRelease(release) || hasRunFamilyChildrenRelease(release)
}

func extendRunFamilyCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isWorkflowReferenceCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB run family catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(runFamilyCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+runFamilyTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB run family catalog release")
	}
	columns := catalogClusteredColumns("root_id", "text", "kind", "int", map[string]string{
		"project_id": "text", "runner_id": "text", "version": "bigint", "operation_id": "uuid",
		"lease_owner": "text", "lease_generation": "int", "lease_until_ms": "bigint", "payload": "blob",
	})
	columns["entry_id"] = catalogColumn{"text", "clustering", "asc", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: runFamilyCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(runFamilyCatalogCQL)))},
		tables:     []catalogTable{{name: runFamilyTable, comment: "mantis-execution:run-families:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}
