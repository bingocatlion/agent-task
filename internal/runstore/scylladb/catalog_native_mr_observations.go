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
	nativeMRObservationsCatalogSuffix = "execution_native_mr_observations.cql"
	nativeMRObservationTable          = "mantis_execution_native_mr_observations"
)

//go:embed business_domain_migrations/execution_native_mr_observations.cql
var nativeMRObservationsCatalogCQL string

func nativeMRObservationsCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, nativeMRObservationsCatalogSuffix)
}

func isNativeMRObservationsCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == nativeMRObservationsCatalogFilename(release.Version)
}

func hasNativeMRObservationsCatalogRelease(release executionstorage.Migration) bool {
	return isNativeMRObservationsCatalogRelease(release) || hasNativeMRDiscoveryCatalogRelease(release)
}

func extendNativeMRObservationsCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isInsightManagementCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB native MR observations catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(nativeMRObservationsCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+nativeMRObservationTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB native MR observations catalog release")
	}
	columns := catalogColumns("provider_project", "text", map[string]string{
		"revision": "bigint", "operation_id": "uuid", "checked_ns": "bigint", "receipt": "blob", "receipt_sha256": "text",
	})
	columns["review_iid"] = catalogColumn{"bigint", "partition_key", "none", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: nativeMRObservationsCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(nativeMRObservationsCatalogCQL)))},
		tables:     []catalogTable{{name: nativeMRObservationTable, comment: "mantis-execution:native-mr-observations:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}
