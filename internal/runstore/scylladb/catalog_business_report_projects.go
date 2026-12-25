// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	businessReportProjectCatalogSuffix = "execution_business_report_project_catalog.cql"
	businessReportProjectTable         = "mantis_execution_business_report_projects"
)

//go:embed business_domain_migrations/execution_business_report_project_catalog.cql
var businessReportProjectCatalogCQL string

func businessReportProjectCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, businessReportProjectCatalogSuffix)
}

func isBusinessReportProjectCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == businessReportProjectCatalogFilename(release.Version)
}

func hasBusinessReportProjectCatalogRelease(last executionstorage.Migration) bool {
	return isBusinessReportProjectCatalogRelease(last) || hasBusinessReportIssueCatalogRelease(last)
}

func extendBusinessReportProjectCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isBusinessDomainAssignmentCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB business report project catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(businessReportProjectCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+businessReportProjectTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB business report project catalog release")
	}
	columns := catalogClusteredColumns("bucket", "int", "entry_kind", "int", map[string]string{"entry_count": "bigint"})
	columns["project_id"] = catalogColumn{"text", "clustering", "asc", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: businessReportProjectCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(businessReportProjectCatalogCQL)))},
		tables:     []catalogTable{{name: businessReportProjectTable, comment: "mantis-execution:business-report-projects:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}

// populateBusinessReportProjects is a paged offline migration. It enumerates
// project authority directly, including ownerless and archived rows. A second
// authoritative scan checks every candidate before the schema ledger is sealed.
func (db catalogDB) populateBusinessReportProjects(ctx context.Context) error {
	catalog := newBusinessReportProjectIndex(db.session, db.keyspace)
	for bucket := range businessReportProjectBuckets {
		if err := catalog.initializeBucket(ctx, bucket); err != nil {
			return err
		}
	}
	if err := db.walkBusinessReportProjectAuthority(ctx, catalog.prepareCandidate); err != nil {
		return err
	}
	return db.verifyBusinessReportProjects(ctx)
}

func (db catalogDB) verifyBusinessReportProjects(ctx context.Context) error {
	catalog := newBusinessReportProjectIndex(db.session, db.keyspace)
	if err := db.walkBusinessReportProjectAuthority(ctx, func(ctx context.Context, id string) error {
		found, err := catalog.contains(ctx, businessReportProjectBucket(id), id)
		if err != nil {
			return err
		}
		if !found {
			return errBusinessReportProjectCatalog
		}
		return nil
	}); err != nil {
		return err
	}
	for bucket := range businessReportProjectBuckets {
		if err := catalog.walkBucket(ctx, bucket, func(string) {}); err != nil {
			return err
		}
	}
	return nil
}

func (db catalogDB) walkBusinessReportProjectAuthority(ctx context.Context, visit func(context.Context, string) error) error {
	query := "SELECT project_id FROM " + qualifiedTable(db.keyspace, projectTable)
	rows := db.session.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
	var id string
	for rows.Scan(&id) {
		if !validProjectID(id) {
			return errors.Join(errBusinessReportProjectCatalog, rows.Close())
		}
		if err := visit(ctx, id); err != nil {
			return errors.Join(err, rows.Close())
		}
	}
	return rows.Close()
}
