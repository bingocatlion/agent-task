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
	insightSourcesCatalogSuffix = "execution_insight_sources.cql"
	insightSourceTable          = "mantis_execution_insight_sources"
	insightSourceHashTable      = "mantis_execution_insight_source_hashes"
	insightSourceProjectTable   = "mantis_execution_insight_sources_by_project"
)

//go:embed business_domain_migrations/execution_insight_sources.cql
var insightSourcesCatalogCQL string

func insightSourcesCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, insightSourcesCatalogSuffix)
}

func isInsightSourcesCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == insightSourcesCatalogFilename(release.Version)
}

func hasInsightSourcesCatalogRelease(last executionstorage.Migration) bool {
	return isInsightSourcesCatalogRelease(last) || hasInsightExecutionWriteCatalogRelease(last)
}

func extendInsightSourcesCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isBusinessReportIssueCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB Insight sources catalog predecessor")
	}
	sourceColumns := catalogClusteredColumns("source_id", "text", "entry_kind", "int", map[string]string{
		"project_id": "text", "token_hash": "text", "payload": "blob", "expires_ns": "bigint",
		"revoked_ns": "bigint", "published": "boolean", "operation_id": "uuid",
	})
	sourceColumns["entry_id"] = catalogColumn{"text", "clustering", "asc", 1}
	tables := []catalogTable{
		{name: insightSourceTable, comment: "mantis-execution:insight-sources:v1", columns: sourceColumns},
		{name: insightSourceHashTable, comment: "mantis-execution:insight-source-hashes:v1",
			columns: catalogColumns("token_hash", "text", map[string]string{"source_id": "text"})},
		{name: insightSourceProjectTable, comment: "mantis-execution:insight-sources-by-project:v1",
			columns: catalogClusteredColumns("project_id", "text", "source_id", "text", nil)},
	}
	text, ok := strings.CutSuffix(strings.TrimSpace(insightSourcesCatalogCQL), ";")
	statements := strings.Split(text, ";")
	if !ok || len(statements) != len(tables) {
		return nil, errors.New("invalid embedded ScyllaDB Insight sources catalog release")
	}
	for i := range statements {
		statements[i] = strings.TrimSpace(statements[i])
		if !strings.HasPrefix(statements[i], "CREATE TABLE IF NOT EXISTS @keyspace@."+tables[i].name+" (") {
			return nil, errors.New("invalid embedded ScyllaDB Insight sources catalog table")
		}
	}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: insightSourcesCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(insightSourcesCatalogCQL)))},
		tables: tables, statements: statements,
	}), nil
}
