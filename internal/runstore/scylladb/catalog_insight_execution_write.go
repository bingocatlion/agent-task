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

const insightExecutionWriteCatalogSuffix = "execution_insight_execution_write.cql"

//go:embed business_domain_migrations/execution_insight_execution_write.cql
var insightExecutionWriteCatalogCQL string

func insightExecutionWriteCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, insightExecutionWriteCatalogSuffix)
}

func isInsightExecutionWriteCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == insightExecutionWriteCatalogFilename(release.Version)
}

func hasInsightExecutionWriteCatalogRelease(last executionstorage.Migration) bool {
	return isInsightExecutionWriteCatalogRelease(last) || hasInsightSourceHistoryCatalogRelease(last)
}

func extendInsightExecutionWriteCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isInsightSourcesCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB Insight execution write catalog predecessor")
	}
	additions := []catalogColumnAddition{
		{insightSourceTable, "intake_expires_ms", "bigint"},
		{insightSourceTable, "execution_received_ms", "bigint"},
		{insightSourceTable, "execution_user_id", "bigint"},
	}
	parts := strings.Split(strings.TrimSpace(insightExecutionWriteCatalogCQL), ";")
	if len(parts) != len(additions)+1 || parts[len(additions)] != "" {
		return nil, errors.New("invalid embedded ScyllaDB Insight execution write catalog release")
	}
	for i, addition := range additions {
		if strings.TrimSpace(parts[i]) != addition.statement() {
			return nil, errors.New("invalid embedded ScyllaDB Insight execution write catalog column")
		}
	}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: insightExecutionWriteCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(insightExecutionWriteCatalogCQL)))},
		additions: additions,
	}), nil
}
