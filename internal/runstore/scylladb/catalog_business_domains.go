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
	businessDomainTable         = "mantis_execution_business_domains"
	businessDomainCatalogSuffix = "execution_business_domains.cql"
)

//go:embed business_domain_migrations/execution_business_domains.cql
var businessDomainCatalogCQL string

func businessDomainCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, businessDomainCatalogSuffix)
}

func isBusinessDomainCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == businessDomainCatalogFilename(release.Version)
}

func extendBusinessDomainCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	// The ordinary and Issue import prefixes remain immutable. Dedicated
	// restore and recommission catalogs keep their own separate lineages.
	if len(base) != catalogMySQLIssueDispatchVersion-1 &&
		(len(base) != catalogMySQLIssueDispatchVersion || base[len(base)-1].Filename != mysqlIssueDispatchCatalogFile) {
		return nil, errors.New("unsupported ScyllaDB business domain catalog predecessor")
	}
	return appendBusinessDomainCatalogRelease(base)
}

func appendBusinessDomainCatalogRelease(base []catalogMigration) ([]catalogMigration, error) {
	statement, ok := strings.CutSuffix(strings.TrimSpace(businessDomainCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") ||
		!strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+businessDomainTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB business domain catalog release")
	}
	columns := catalogClusteredColumns("catalog", "text", "entry_kind", "int", map[string]string{
		"domain_id": "text", "name": "text", "payload": "blob", "active": "boolean", "updated_ns": "bigint", "operation_id": "uuid",
	})
	columns["entry_key"] = catalogColumn{"text", "clustering", "asc", 1}
	version := len(base) + 1
	step := catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: businessDomainCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(businessDomainCatalogCQL)))},
		tables:     []catalogTable{{name: businessDomainTable, comment: "mantis-execution:business-domains:v1", columns: columns}},
		statements: []string{statement},
	}
	return append(base, step), nil
}
