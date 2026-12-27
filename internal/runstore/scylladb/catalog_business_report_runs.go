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
	businessReportRunCatalogSuffix = "execution_business_report_run_catalog.cql"
	businessReportRunTable         = "mantis_execution_business_report_runs"
)

//go:embed business_domain_migrations/execution_business_report_run_catalog.cql
var businessReportRunCatalogCQL string

func businessReportRunCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, businessReportRunCatalogSuffix)
}

func isBusinessReportRunCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == businessReportRunCatalogFilename(release.Version)
}

func hasBusinessReportRunCatalog(audit executionstorage.Audit) bool {
	return audit.Version > 0 && audit.Version == len(audit.History) && hasBusinessReportRunCatalogRelease(audit.History[audit.Version-1])
}

func hasBusinessReportRunCatalogRelease(release executionstorage.Migration) bool {
	return isBusinessReportRunCatalogRelease(release) || hasNativeMRTrackerCatalogRelease(release)
}

func extendBusinessReportRunCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isNativeMRDiscoveryCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB business report Run catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(businessReportRunCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+businessReportRunTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB business report Run catalog release")
	}
	columns := catalogClusteredColumns("scope", "text", "entry_kind", "int", map[string]string{"entry_count": "bigint"})
	columns["command_id"] = catalogColumn{"text", "clustering", "asc", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: businessReportRunCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(businessReportRunCatalogCQL)))},
		tables:     []catalogTable{{name: businessReportRunTable, comment: "mantis-execution:business-report-runs:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}

func (db catalogDB) populateBusinessReportRuns(ctx context.Context, version int) error {
	return db.populateBusinessReportRunsFor(ctx, version, nil)
}

func (db catalogDB) populateBusinessReportRunsFor(ctx context.Context, version int, imported cutoverReportRunPartition) error {
	index := newBusinessReportRunIndex(db.session, db.keyspace)
	runs := versionedRunsRepo(db.session, db.keyspace, version)
	if err := db.walkBusinessReportProjectAuthority(ctx, index.initializeProject); err != nil {
		return err
	}
	if err := db.walkBusinessReportRunAuthority(ctx, runs, imported, index.prepareCandidate); err != nil {
		return err
	}
	return db.verifyBusinessReportRunsFor(ctx, version, imported)
}

func (db catalogDB) verifyBusinessReportRunsFor(ctx context.Context, version int, imported cutoverReportRunPartition) error {
	index := newBusinessReportRunIndex(db.session, db.keyspace)
	runs := versionedRunsRepo(db.session, db.keyspace, version)
	if version == scyllaCutoverRunFamilyVersion {
		runs.familyHandoff = true
		runs.families = runFamilyAuthority{session: db.session, table: qualifiedTable(db.keyspace, runFamilyTable), requireSource: true}
	}
	if err := imported.verifyImported(ctx, runs); err != nil {
		return errors.Join(errBusinessReportRunCatalog, err)
	}
	if err := db.walkBusinessReportRunAuthority(ctx, runs, imported, func(ctx context.Context, project, address string) error {
		found, err := index.bucket(project, businessReportRunBucket(address)).contains(ctx, address)
		if err != nil || !found {
			return errors.Join(errBusinessReportRunCatalog, err)
		}
		return nil
	}); err != nil {
		return err
	}
	return db.walkBusinessReportProjectAuthority(ctx, func(ctx context.Context, project string) error {
		for bucket := range businessReportRunBuckets {
			var proof error
			err := index.bucket(project, bucket).walk(ctx, func(address string) {
				if proof != nil {
					return
				}
				command, err := runs.readBusinessReportCommandHeader(ctx, address)
				if err != nil || command.projectID != project || command.mySQLOrigin != nil {
					proof = errors.Join(errBusinessReportRunCatalog, err)
				}
			})
			if err != nil || proof != nil {
				return errors.Join(err, proof)
			}
		}
		return nil
	})
}

func (db catalogDB) walkBusinessReportRunAuthority(ctx context.Context, runs *RunsRepo, imported cutoverReportRunPartition,
	visit func(context.Context, string, string) error,
) error {
	query := "SELECT command_id,project_id FROM " + runs.table
	rows := runs.query(ctx, query).Consistency(gocql.LocalQuorum).PageSize(projectPageSize).Iter()
	var address, project string
	for rows.Scan(&address, &project) {
		if _, err := commandAddress(runIDPrefix + address); err != nil || !validProjectID(project) {
			return errors.Join(errBusinessReportRunCatalog, rows.Close())
		}
		command, err := runs.readBusinessReportCommandHeader(ctx, address)
		if err != nil || command.projectID != project {
			return errors.Join(errBusinessReportRunCatalog, err, rows.Close())
		}
		native, err := imported.includeNative(ctx, runs, command)
		if err != nil {
			return errors.Join(errBusinessReportRunCatalog, err, rows.Close())
		}
		if native {
			if err := visit(ctx, project, address); err != nil {
				return errors.Join(err, rows.Close())
			}
		}
	}
	return rows.Close()
}
