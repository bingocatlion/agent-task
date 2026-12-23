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

const insightManagementCatalogSuffix = "execution_insight_management.cql"

//go:embed business_domain_migrations/execution_insight_management.cql
var insightManagementCatalogCQL string

func insightManagementCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, insightManagementCatalogSuffix)
}

func isInsightManagementCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == insightManagementCatalogFilename(release.Version)
}

func hasInsightManagementCatalogRelease(release executionstorage.Migration) bool {
	return isInsightManagementCatalogRelease(release) || hasNativeMRObservationsCatalogRelease(release)
}

func extendInsightManagementCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isInsightProjectHistoryCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB Insight management catalog predecessor")
	}
	additions := []catalogColumnAddition{
		{accountsTable, "insight_management_guard", "blob"},
		{projectTable, "insight_management_guard", "blob"},
		{insightSourceTable, "management_state", "text"},
	}
	parts := strings.Split(strings.TrimSpace(insightManagementCatalogCQL), ";")
	if len(parts) != len(additions)+1 || parts[len(additions)] != "" {
		return nil, errors.New("invalid embedded ScyllaDB Insight management release")
	}
	for i, addition := range additions {
		if strings.TrimSpace(parts[i]) != addition.statement() {
			return nil, errors.New("invalid embedded ScyllaDB Insight management catalog column")
		}
	}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: insightManagementCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(insightManagementCatalogCQL)))},
		additions: additions,
	}), nil
}
