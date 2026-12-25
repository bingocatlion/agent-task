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

const insightSourceHistoryCatalogSuffix = "execution_insight_source_history.cql"

//go:embed business_domain_migrations/execution_insight_source_history.cql
var insightSourceHistoryCatalogCQL string

func insightSourceHistoryCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, insightSourceHistoryCatalogSuffix)
}

func isInsightSourceHistoryCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == insightSourceHistoryCatalogFilename(release.Version)
}

func hasInsightSourceHistoryCatalogRelease(last executionstorage.Migration) bool {
	return isInsightSourceHistoryCatalogRelease(last) || hasInsightProjectHistoryCatalogRelease(last)
}

func extendInsightSourceHistoryCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isInsightExecutionWriteCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB Insight source history catalog predecessor")
	}
	additions := []catalogColumnAddition{
		{insightSourceTable, "history_count", "bigint"},
		{insightSourceTable, "history_complete", "boolean"},
		{insightSourceTable, "history_sequence", "bigint"},
	}
	parts := strings.Split(strings.TrimSpace(insightSourceHistoryCatalogCQL), ";")
	if len(parts) != len(additions)+1 || parts[len(additions)] != "" {
		return nil, errors.New("invalid embedded ScyllaDB Insight source history catalog release")
	}
	for i, addition := range additions {
		if strings.TrimSpace(parts[i]) != addition.statement() {
			return nil, errors.New("invalid embedded ScyllaDB Insight source history catalog column")
		}
	}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: insightSourceHistoryCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(insightSourceHistoryCatalogCQL)))},
		additions: additions,
	}), nil
}

// A predecessor writer needed the intake expiry guard to commit. A legacy
// source with that guard might have accepted observations before a cardinality
// witness existed. It keeps its old facts and begins sequencing new writes,
// while its entire history remains unproved.
func (db catalogDB) initializeInsightSourceHistory(ctx context.Context) error {
	r := &InsightSourcesRepo{session: db.session, authority: qualifiedTable(db.keyspace, insightSourceTable)}
	query := "SELECT DISTINCT source_id FROM " + r.authority
	rows := db.session.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
	var id string
	for rows.Scan(&id) {
		if err := r.seedHistory(ctx, id); err != nil {
			return errors.Join(err, rows.Close())
		}
	}
	return rows.Close()
}

func (r *InsightSourcesRepo) seedHistory(ctx context.Context, id string) error {
	clock := insightSourceClock{includeHistory: true}
	row, err := r.readSourceWithClock(ctx, id, &clock)
	if err != nil {
		return errInsightSourceHistoryUnavailable
	}
	complete := clock.intakeExpiryMS == nil
	if complete {
		query := "SELECT entry_id FROM " + r.authority + " WHERE source_id=? AND entry_kind>0 LIMIT 1"
		var entry string
		if err := assignmentRead(r.session, ctx, query, id).Scan(&entry); !errors.Is(err, gocql.ErrNotFound) {
			return errInsightSourceHistoryUnavailable
		}
	}
	if row.historyCount != nil && row.historyComplete != nil && *row.historyCount == 0 && *row.historyComplete == complete {
		return nil
	}
	if row.historyCount != nil || row.historyComplete != nil {
		return errInsightSourceHistoryUnavailable
	}
	query := "UPDATE " + r.authority + " SET history_count=0,history_complete=? WHERE source_id=? AND entry_kind=0 AND entry_id=''" +
		" IF operation_id=? AND history_count=null AND history_complete=null"
	args := []any{complete, id, row.operation}
	if complete {
		query += " AND intake_expires_ms=null"
	} else {
		query += " AND intake_expires_ms=?"
		args = append(args, *clock.intakeExpiryMS)
	}
	applied, err := assignmentCAS(r.session, ctx, query, args...)
	if err == nil && applied {
		return nil
	}
	after, readErr := r.readSourceWithClock(ctx, id, &clock)
	if readErr != nil || after.operation != row.operation || after.historyCount == nil || after.historyComplete == nil ||
		*after.historyCount != 0 || *after.historyComplete != complete || (clock.intakeExpiryMS == nil) != complete {
		return errInsightSourceHistoryUnavailable
	}
	return nil
}
