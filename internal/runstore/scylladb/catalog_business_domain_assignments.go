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
	businessDomainAssignmentCatalogSuffix = "execution_business_domain_assignments.cql"
	businessDomainHistoryTable            = "mantis_execution_business_domain_history"
	businessDomainProjectCandidatesTable  = "mantis_execution_projects_by_business_domain"
)

//go:embed business_domain_migrations/execution_business_domain_assignments.cql
var businessDomainAssignmentCatalogCQL string

func businessDomainAssignmentCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, businessDomainAssignmentCatalogSuffix)
}

func isBusinessDomainAssignmentCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == businessDomainAssignmentCatalogFilename(release.Version)
}

func extendBusinessDomainAssignmentCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isBusinessDomainCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB business domain assignment catalog predecessor")
	}
	additions := []catalogColumnAddition{{projectTable, "business_domain_command", "blob"}, {businessDomainTable, "assignment_reservation", "blob"}}
	statements := strings.Split(strings.TrimSuffix(strings.TrimSpace(businessDomainAssignmentCatalogCQL), ";"), ";")
	for i := range statements {
		statements[i] = strings.TrimSpace(statements[i])
	}
	if len(statements) != 4 || statements[0] != additions[0].statement() || statements[1] != additions[1].statement() ||
		!strings.HasPrefix(statements[2], "CREATE TABLE IF NOT EXISTS @keyspace@."+businessDomainHistoryTable+" (") ||
		!strings.HasPrefix(statements[3], "CREATE TABLE IF NOT EXISTS @keyspace@."+businessDomainProjectCandidatesTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB business domain assignment catalog release")
	}
	columns := catalogClusteredColumns("project_id", "text", "entry_kind", "int", map[string]string{"payload": "blob"})
	columns["entry_key"] = catalogColumn{"text", "clustering", "desc", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: businessDomainAssignmentCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(businessDomainAssignmentCatalogCQL)))},
		additions: additions, statements: statements[2:], tables: []catalogTable{
			{name: businessDomainHistoryTable, comment: "mantis-execution:business-domain-history:v1", columns: columns},
			{name: businessDomainProjectCandidatesTable, comment: "mantis-execution:projects-by-business-domain:v1",
				columns: catalogClusteredColumns("domain_id", "text", "project_id", "text", nil)},
		},
	}), nil
}
