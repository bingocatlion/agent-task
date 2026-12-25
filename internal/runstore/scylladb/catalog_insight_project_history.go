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
	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
)

const (
	insightProjectHistoryCatalogSuffix = "execution_insight_project_history.cql"
	insightProjectSourceTable          = "mantis_execution_insight_project_sources"
)

//go:embed business_domain_migrations/execution_insight_project_history.cql
var insightProjectHistoryCatalogCQL string

func insightProjectHistoryCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, insightProjectHistoryCatalogSuffix)
}

func isInsightProjectHistoryCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == insightProjectHistoryCatalogFilename(release.Version)
}

func hasInsightProjectHistoryCatalogRelease(last executionstorage.Migration) bool {
	return isInsightProjectHistoryCatalogRelease(last) || hasInsightManagementCatalogRelease(last)
}

func extendInsightProjectHistoryCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isInsightSourceHistoryCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB Insight project history catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(insightProjectHistoryCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+insightProjectSourceTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB Insight project history catalog release")
	}
	columns := catalogClusteredColumns("scope", "text", "entry_kind", "int", map[string]string{"entry_count": "bigint"})
	columns["source_id"] = catalogColumn{"text", "clustering", "asc", 1}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: insightProjectHistoryCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(insightProjectHistoryCatalogCQL)))},
		tables:     []catalogTable{{name: insightProjectSourceTable, comment: "mantis-execution:insight-project-sources:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}

func (db catalogDB) populateInsightProjectHistory(ctx context.Context) error {
	index := newInsightProjectSourceIndex(db.session, db.keyspace)
	sources := &InsightSourcesRepo{session: db.session, authority: qualifiedTable(db.keyspace, insightSourceTable),
		hashes:   qualifiedTable(db.keyspace, insightSourceHashTable),
		projects: &ProjectsRepo{session: db.session, projects: qualifiedTable(db.keyspace, projectTable)}}
	if err := db.walkBusinessReportProjectAuthority(ctx, index.initializeProject); err != nil {
		return err
	}
	if err := sources.walkInsightRosterAuthority(ctx, func(ctx context.Context, project, id string) error {
		if _, err := sources.insightProject(ctx, project); err != nil {
			return errors.Join(errInsightProjectHistoryUnavailable, err)
		}
		return index.sourceBucket(project, id).prepareCandidate(ctx, id)
	}); err != nil {
		return err
	}
	return db.verifyInsightProjectHistory(ctx)
}

func (db catalogDB) verifyInsightProjectHistory(ctx context.Context) error {
	index := newInsightProjectSourceIndex(db.session, db.keyspace)
	sources := &InsightSourcesRepo{session: db.session, authority: qualifiedTable(db.keyspace, insightSourceTable),
		hashes: qualifiedTable(db.keyspace, insightSourceHashTable)}
	if err := sources.walkInsightRosterAuthority(ctx, func(ctx context.Context, project, id string) error {
		found, err := index.sourceBucket(project, id).contains(ctx, id)
		if err != nil || !found {
			return errors.Join(errInsightProjectHistoryUnavailable, err)
		}
		return nil
	}); err != nil {
		return err
	}
	return db.walkBusinessReportProjectAuthority(ctx, func(ctx context.Context, project string) error {
		for bucket := range insightProjectSourceBuckets {
			var proofErr error
			err := index.bucket(project, bucket).walk(ctx, func(id string) {
				if proofErr == nil {
					_, proofErr = sources.readInsightRosterSource(ctx, project, id)
				}
			})
			if err := errors.Join(err, proofErr); err != nil {
				return err
			}
		}
		return nil
	})
}

// Visit source authority under the offline upgrade. The old by-project index
// can miss observations and cannot establish a project's coverage.
func (r *InsightSourcesRepo) walkInsightRosterAuthority(ctx context.Context, visit func(context.Context, string, string) error) error {
	query := "SELECT DISTINCT source_id FROM " + r.authority
	rows := r.session.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
	defer rows.Close()
	var id string
	for rows.Scan(&id) {
		if !validProjectID(id) {
			return errInsightProjectHistoryUnavailable
		}
		row, err := r.readInsightHistoryHead(ctx, id)
		if err != nil {
			return errors.Join(errInsightProjectHistoryUnavailable, err)
		}
		owner, err := r.sourceIDForHash(ctx, row.hash)
		// Before a reservation owns its hash it cannot have published any
		// history. A retry will enter the new roster once it owns the hash.
		if !row.published && (errors.Is(err, insightstore.ErrNotFound) || err == nil && owner != id) {
			continue
		}
		if err != nil || owner != id {
			return errors.Join(errInsightProjectHistoryUnavailable, err)
		}
		if err := visit(ctx, row.source.ProjectID, id); err != nil {
			return err
		}
	}
	return rows.Close()
}
