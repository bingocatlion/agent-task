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
	scyllaProjectRecommissionCatalogVersion = 28
	scyllaProjectRecommissionCatalogFile    = "028_execution_mysql_worker_recommission.cql"
	scyllaProjectRecommissionTable          = "mantis_execution_mysql_worker_recommission"
)

//go:embed recommission_migrations/028_execution_mysql_worker_recommission.cql
var scyllaProjectRecommissionCQL string

// Keep this extension out of both the normal and restore-only plans. An
// applied release provides storage only, never permission to run a Worker.
func readProjectRecommissionCatalogPlan() ([]catalogMigration, error) {
	plan, err := readProjectRestoreCatalogPlanForSource(catalogMySQLIssueDispatchVersion)
	if err != nil {
		return nil, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(scyllaProjectRecommissionCQL)))
	if len(plan) != scyllaProjectRecommissionCatalogVersion-1 ||
		plan[len(plan)-1].Version != scyllaNativeIssueProjectRestoreCatalogVersion ||
		plan[len(plan)-1].SHA256 != "2db9cbb51866732ab1f39a21f1ee11e174eed16bcd95107be71f1013d1545598" ||
		digest != "9bc4293eb2b6e26dda9a7d5795b976f1f7ec7372afc478cf09baaf55a8e44373" {
		return nil, errors.New("ScyllaDB Worker recommission requires its exact native Issue restore and v28 release")
	}
	table := catalogTable{name: scyllaProjectRecommissionTable, comment: "mantis-execution:mysql-worker-recommission:v28",
		columns: catalogColumns("scope", "text", map[string]string{"receipt": "blob"})}
	step := catalogMigration{Migration: executionstorage.Migration{Version: scyllaProjectRecommissionCatalogVersion,
		Filename: scyllaProjectRecommissionCatalogFile, SHA256: digest},
		tables: []catalogTable{table}, statements: []string{strings.TrimSuffix(strings.TrimSpace(scyllaProjectRecommissionCQL), ";")}}
	return append(plan, step), nil
}

type scyllaProjectRecommissionCatalog struct {
	restore scyllaProjectRestoreCatalog
	record  catalogRecord
	tableID gocql.UUID
}

func (catalog scyllaProjectRecommissionCatalog) matchCatalogRow(columns []string, cells []reverseSourceCell) (bool, error) {
	step := scyllaProjectRestoreCatalog{sourceCatalog: catalog.restore.sourceCatalog,
		restoreVersion: scyllaProjectRecommissionCatalogVersion, record: catalog.record}
	return step.matchCatalogRow(columns, cells)
}

func (target *mySQLScyllaTarget) recommissionJournalTable() string {
	return qualifiedTable(target.candidate.Administrator.Keyspace, scyllaProjectRecommissionTable)
}

// Confirm the serial receipt against the quorum audit and independently
// identify the physical journal. Only an interrupted v28 may lack its table.
func (target *mySQLScyllaTarget) recommissionStep(ctx context.Context, db catalogDB, audit executionstorage.Audit,
	step catalogMigration,
) (catalogRecord, gocql.UUID, error) {
	var id gocql.UUID
	row, err := db.serialRecord(ctx, step.Version)
	if err != nil {
		return catalogRecord{}, id, err
	}
	valid := row.version == step.Version && row.filename == step.Filename && row.digest == step.SHA256 &&
		row.batch != "" && !row.startedAt.IsZero()
	if audit.Version >= step.Version {
		entry := audit.History[step.Version-1]
		valid = valid && row.state == catalogApplied && !row.appliedAt.Before(row.startedAt) &&
			row.batch == entry.BatchID && catalogTime(row.appliedAt) == entry.Applied
	} else {
		valid = valid && step.Version == scyllaProjectRecommissionCatalogVersion && len(audit.Attempts) == 1 &&
			row.state == catalogPrepared && row.appliedAt.IsZero() && row.batch == audit.Attempts[0].BatchID &&
			catalogTime(row.startedAt) == audit.Attempts[0].StartedAt
	}
	if !valid {
		return catalogRecord{}, id, fmt.Errorf("ScyllaDB Worker recommission v%d serial release differs from its audit", step.Version)
	}
	table := step.tables[0]
	present, err := db.checkTable(ctx, table)
	if err != nil || !present && row.state == catalogApplied {
		return catalogRecord{}, id, fmt.Errorf("ScyllaDB Worker recommission v%d journal differs from its audited shape", step.Version)
	}
	if present {
		id, err = target.handoffTableID(ctx, db.keyspace, table.name)
	}
	return row, id, err
}

func (target *mySQLScyllaTarget) recommissionSourceFormat() int {
	if state := target.recommission; state != nil && state.sourceFormat == executionstorage.ScyllaMySQLReverseReportFormat {
		return state.sourceFormat
	}
	return executionstorage.ScyllaMySQLReverseNativeIssueFormat
}

func (target *mySQLScyllaTarget) loadProjectRecommissionCatalog(ctx context.Context, installing bool) (scyllaProjectRecommissionCatalog, error) {
	var zero, result scyllaProjectRecommissionCatalog
	plan, err := readProjectRecommissionCatalogPlan()
	if err != nil {
		return zero, err
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	if db.session == nil || validateKeyspace(db.keyspace) != nil {
		return zero, errors.New("ScyllaDB Worker recommission requires a connected dedicated keyspace")
	}
	if err := db.checkKeyspace(ctx); err != nil {
		return zero, err
	}
	state, err := db.inspect(ctx, plan)
	if err != nil {
		return zero, err
	}
	audit := state.audit
	if audit.Version != scyllaProjectRecommissionCatalogVersion &&
		!(installing && audit.Version == scyllaNativeIssueProjectRestoreCatalogVersion) {
		return zero, errors.New("ScyllaDB Worker recommission requires the dedicated v28 catalog after native Issue restore")
	}
	result.restore = scyllaProjectRestoreCatalog{sourceCatalog: catalogMySQLIssueDispatchVersion,
		sourceFormat: target.recommissionSourceFormat(), restoreVersion: scyllaNativeIssueProjectRestoreCatalogVersion}
	result.restore.record, result.restore.tableID, err = target.recommissionStep(ctx, db, audit, plan[result.restore.restoreVersion-1])
	if err != nil {
		return zero, err
	}
	if audit.Version == scyllaProjectRecommissionCatalogVersion || len(audit.Attempts) != 0 {
		result.record, result.tableID, err = target.recommissionStep(ctx, db, audit, plan[scyllaProjectRecommissionCatalogVersion-1])
		if err != nil {
			return zero, err
		}
	}
	return result, nil
}

// Dedicated offline maintenance only. The caller must verify the pinned
// restore receipt, snapshot and isolation at every boundary, including resume.
func (target *mySQLScyllaTarget) installProjectRecommissionCatalog(ctx context.Context,
	recheck func(context.Context, scyllaProjectRecommissionCatalog) error,
) (scyllaProjectRecommissionCatalog, error) {
	var zero scyllaProjectRecommissionCatalog
	if recheck == nil || target.admin == nil || target.candidate.Administrator.Password == "" {
		return zero, errors.New("ScyllaDB Worker recommission installation requires maintenance credentials and pinned restore verification")
	}
	plan, err := readProjectRecommissionCatalogPlan()
	if err != nil {
		return zero, err
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	step := plan[scyllaProjectRecommissionCatalogVersion-1]
	current, err := target.loadProjectRecommissionCatalog(ctx, true)
	if err != nil {
		return zero, err
	}
	for {
		if err := recheck(ctx, current); err != nil {
			return zero, err
		}
		if current.tableID != (gocql.UUID{}) {
			var scope string
			err := db.session.QueryWithContext(ctx, "SELECT scope FROM "+target.recommissionJournalTable()+" LIMIT 1").
				Consistency(gocql.LocalQuorum).Scan(&scope)
			if !errors.Is(err, gocql.ErrNotFound) {
				return zero, errors.New("ScyllaDB Worker recommission installation requires a verified empty authority journal")
			}
		}
		preparing := current.record.version == 0
		sealing := current.tableID != (gocql.UUID{})
		switch {
		case current.record.state == catalogApplied:
			return current, nil
		case preparing:
			current.record, err = db.prepare(ctx, step)
		case !sealing:
			err = db.ensureMigrationSchema(ctx, plan, step)
		default:
			err = db.seal(ctx, current.record)
		}
		if err != nil {
			return zero, err
		}
		next, err := target.loadProjectRecommissionCatalog(ctx, !sealing)
		if err != nil {
			return zero, err
		}
		if current.restore != next.restore || current.record.batch != next.record.batch ||
			!current.record.startedAt.Equal(next.record.startedAt) ||
			!preparing && next.tableID == (gocql.UUID{}) || sealing && current.tableID != next.tableID {
			return zero, errors.New("ScyllaDB Worker recommission catalog identity changed during installation")
		}
		current = next
	}
}
