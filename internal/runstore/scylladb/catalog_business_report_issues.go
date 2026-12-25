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
	businessReportIssueCatalogSuffix = "execution_business_report_issue_catalog.cql"
	businessReportIssueTable         = "mantis_execution_business_report_issues"
)

//go:embed business_domain_migrations/execution_business_report_issue_catalog.cql
var businessReportIssueCatalogCQL string

func businessReportIssueCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, businessReportIssueCatalogSuffix)
}

func isBusinessReportIssueCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == businessReportIssueCatalogFilename(release.Version)
}

func hasBusinessReportIssueCatalogRelease(last executionstorage.Migration) bool {
	return isBusinessReportIssueCatalogRelease(last) || hasInsightSourcesCatalogRelease(last)
}

func extendBusinessReportIssueCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isBusinessReportProjectCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB business report Issue catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(businessReportIssueCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+businessReportIssueTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB business report Issue catalog release")
	}
	columns := catalogClusteredColumns("scope", "text", "entry_kind", "int", map[string]string{"entry_count": "bigint"})
	columns["issue_id"] = catalogColumn{"text", "clustering", "asc", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: businessReportIssueCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(businessReportIssueCatalogCQL)))},
		tables:     []catalogTable{{name: businessReportIssueTable, comment: "mantis-execution:business-report-issues:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}

// populateBusinessReportIssues visits authoritative project and Issue heads
// during an explicitly offline migration. A project with no Issues still has
// initialized bucket ledgers, independent of whether a report discovers rows.
func (db catalogDB) populateBusinessReportIssues(ctx context.Context) error {
	index := newBusinessReportIssueIndex(db.session, db.keyspace)
	if err := db.walkBusinessReportProjectAuthority(ctx, index.initializeProject); err != nil {
		return err
	}
	if err := db.walkBusinessReportIssueAuthority(ctx, index.prepareCandidate); err != nil {
		return err
	}
	return db.verifyBusinessReportIssues(ctx)
}

func (db catalogDB) verifyBusinessReportIssues(ctx context.Context) error {
	index := newBusinessReportIssueIndex(db.session, db.keyspace)
	if err := db.walkBusinessReportIssueAuthority(ctx, func(ctx context.Context, project, issue string) error {
		found, err := index.contains(ctx, project, businessReportIssueBucket(issue), issue)
		if err != nil || !found {
			return errors.Join(errBusinessReportIssueCatalog, err)
		}
		return nil
	}); err != nil {
		return err
	}
	return db.walkBusinessReportProjectAuthority(ctx, func(ctx context.Context, project string) error {
		for bucket := range businessReportIssueBuckets {
			if err := index.walkBucket(ctx, project, bucket, func(string) {}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db catalogDB) walkBusinessReportIssueAuthority(ctx context.Context, visit func(context.Context, string, string) error) error {
	query := "SELECT issue_id,kind,entry_id,project_id FROM " + qualifiedTable(db.keyspace, issueContentTable)
	rows := db.session.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(issueIndexPageSize).Iter()
	var id, entryID, project string
	var kind int
	for rows.Scan(&id, &kind, &entryID, &project) {
		if kind != 0 {
			continue
		}
		if !validProjectID(id) || entryID != "" || project != "" && !validProjectID(project) {
			return errors.Join(errBusinessReportIssueCatalog, rows.Close())
		}
		if project != "" {
			if err := visit(ctx, project, id); err != nil {
				return errors.Join(err, rows.Close())
			}
		}
	}
	return rows.Close()
}
