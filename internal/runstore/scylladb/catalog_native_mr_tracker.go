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
	nativeMRTrackerCatalogSuffix = "execution_native_mr_tracker.cql"
	nativeMRTrackerTable         = "mantis_execution_native_mr_tracker"
)

//go:embed business_domain_migrations/execution_native_mr_tracker.cql
var nativeMRTrackerCatalogCQL string

func nativeMRTrackerCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, nativeMRTrackerCatalogSuffix)
}

func isNativeMRTrackerCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == nativeMRTrackerCatalogFilename(release.Version)
}

func hasNativeMRTrackerCatalogRelease(release executionstorage.Migration) bool {
	return isNativeMRTrackerCatalogRelease(release) || hasWorkflowReferenceCatalogRelease(release)
}

func extendNativeMRTrackerCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isBusinessReportRunCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB native MR tracker catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(nativeMRTrackerCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+nativeMRTrackerTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB native MR tracker catalog release")
	}
	columns := catalogColumns("provider_project", "text", map[string]string{"receipt": "blob", "receipt_sha256": "text"})
	columns["review_iid"] = catalogColumn{"bigint", "partition_key", "none", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: nativeMRTrackerCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(nativeMRTrackerCatalogCQL)))},
		tables:     []catalogTable{{name: nativeMRTrackerTable, comment: "mantis-execution:native-mr-tracker:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}
