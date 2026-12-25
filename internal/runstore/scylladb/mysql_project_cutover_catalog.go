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
	scyllaProjectCutoverCatalogVersion = 29
	scyllaProjectCutoverCatalogFile    = "029_execution_mysql_runtime_cutover.cql"
	scyllaProjectCutoverTable          = "mantis_execution_mysql_runtime_cutover"
)

//go:embed cutover_migrations/029_execution_mysql_runtime_cutover.cql
var scyllaProjectCutoverCQL string

// Only the native Issue restore and commissioned Worker lineage can describe
// this journal. Ordinary catalog discovery and the v28 plan stay unchanged.
func readProjectCutoverCatalogPlan() ([]catalogMigration, error) {
	plan, err := readProjectRecommissionCatalogPlan()
	if err != nil {
		return nil, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(scyllaProjectCutoverCQL)))
	if len(plan) != scyllaProjectCutoverCatalogVersion-1 ||
		plan[len(plan)-1].Version != scyllaProjectRecommissionCatalogVersion ||
		plan[len(plan)-1].Filename != scyllaProjectRecommissionCatalogFile ||
		plan[len(plan)-1].SHA256 != "9bc4293eb2b6e26dda9a7d5795b976f1f7ec7372afc478cf09baaf55a8e44373" ||
		digest != "316da89b8dd12d4a61d0f22aef3bf43a9862cb2e8fbfdf155e8cd3d2162bd4b5" {
		return nil, errors.New("ScyllaDB runtime cutover requires its exact v28 predecessor and v29 release")
	}
	table := catalogTable{name: scyllaProjectCutoverTable, comment: "mantis-execution:mysql-runtime-cutover:v29",
		columns: catalogColumns("scope", "text", map[string]string{"receipt": "blob"})}
	step := catalogMigration{Migration: executionstorage.Migration{Version: scyllaProjectCutoverCatalogVersion,
		Filename: scyllaProjectCutoverCatalogFile, SHA256: digest},
		tables: []catalogTable{table}, statements: []string{strings.TrimSuffix(strings.TrimSpace(scyllaProjectCutoverCQL), ";")}}
	return append(plan, step), nil
}

type scyllaProjectCutoverCatalog struct {
	recommission scyllaProjectRecommissionCatalog
	release      executionstorage.Migration
	record       catalogRecord
	tableID      gocql.UUID
}

// Read only stable endpoints. A prepared migration, even with a table already
// present, is neither a planning baseline nor an installed cutover journal.
func (target *mySQLScyllaTarget) loadProjectCutoverCatalog(ctx context.Context) (scyllaProjectCutoverCatalog, error) {
	return target.readProjectCutoverCatalog(ctx, false)
}

func (target *mySQLScyllaTarget) loadProjectCutoverCatalogForInstall(ctx context.Context) (scyllaProjectCutoverCatalog, error) {
	return target.readProjectCutoverCatalog(ctx, true)
}

func (target *mySQLScyllaTarget) readProjectCutoverCatalog(ctx context.Context, installing bool) (scyllaProjectCutoverCatalog, error) {
	var zero scyllaProjectCutoverCatalog
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		return zero, err
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	if db.session == nil || validateKeyspace(db.keyspace) != nil {
		return zero, errors.New("ScyllaDB runtime cutover requires a connected dedicated keyspace")
	}
	if err := db.checkKeyspace(ctx); err != nil {
		return zero, err
	}
	state, err := db.inspect(ctx, plan)
	if err != nil {
		return zero, err
	}
	return target.readCutoverCatalogState(ctx, db, plan, state.audit, installing)
}

// The caller must inspect the complete allowed schema before extracting the
// v29 authority. An extension cannot replace the original release or journal.
func (target *mySQLScyllaTarget) readCutoverCatalogState(ctx context.Context, db catalogDB, plan []catalogMigration,
	audit executionstorage.Audit, installing bool,
) (scyllaProjectCutoverCatalog, error) {
	var zero, result scyllaProjectCutoverCatalog
	var err error
	step := plan[scyllaProjectCutoverCatalogVersion-1]
	prepared := installing && audit.Version == scyllaProjectRecommissionCatalogVersion && len(audit.Attempts) == 1 &&
		audit.Attempts[0].Version == step.Version && audit.Attempts[0].State == catalogPrepared
	if !prepared && (len(audit.Attempts) != 0 || audit.Version != scyllaProjectRecommissionCatalogVersion && audit.Version != step.Version) {
		return zero, errors.New("ScyllaDB runtime cutover requires a fully applied v28 or v29 catalog")
	}
	restore := &result.recommission.restore
	*restore = scyllaProjectRestoreCatalog{sourceCatalog: catalogMySQLIssueDispatchVersion,
		sourceFormat: target.recommissionSourceFormat(), restoreVersion: scyllaNativeIssueProjectRestoreCatalogVersion}
	restore.record, restore.tableID, err = target.recommissionStep(ctx, db, audit, plan[restore.restoreVersion-1])
	if err != nil {
		return zero, err
	}
	worker := &result.recommission
	worker.record, worker.tableID, err = target.recommissionStep(ctx, db, audit, plan[scyllaProjectRecommissionCatalogVersion-1])
	if err != nil {
		return zero, err
	}
	if worker.tableID == restore.tableID {
		return zero, errors.New("ScyllaDB runtime cutover requires distinct restore and Worker journals")
	}
	result.release = step.Migration
	switch {
	case prepared:
		row, err := db.serialRecord(ctx, step.Version)
		if err != nil {
			return zero, err
		}
		attempt := audit.Attempts[0]
		if row.version != step.Version || row.filename != step.Filename || row.digest != step.SHA256 ||
			row.state != catalogPrepared || row.batch != attempt.BatchID || row.startedAt.IsZero() ||
			catalogTime(row.startedAt) != attempt.StartedAt || !row.appliedAt.IsZero() {
			return zero, errors.New("ScyllaDB runtime cutover v29 serial preparation differs from its audit")
		}
		result.record = row
		present, err := db.checkTable(ctx, step.tables[0])
		if err != nil {
			return zero, err
		}
		if present {
			result.tableID, err = target.handoffTableID(ctx, db.keyspace, scyllaProjectCutoverTable)
			if err != nil {
				return zero, err
			}
		}
	case audit.Version == step.Version:
		result.record, result.tableID, err = target.recommissionStep(ctx, db, audit, step)
		if err != nil {
			return zero, err
		}
	default:
		return result, nil
	}
	if !validMySQLHistorySHA256(result.record.batch) {
		return zero, errCutoverInstallBatch
	}
	if result.tableID == restore.tableID || result.tableID == worker.tableID {
		return zero, errors.New("ScyllaDB runtime cutover requires a distinct v29 journal")
	}
	return result, nil
}

func (catalog scyllaProjectCutoverCatalog) plannedRelease(expected scyllaProjectRecommissionCatalog) (executionstorage.Migration, error) {
	if catalog.recommission != expected || catalog.record != (catalogRecord{}) || catalog.tableID != (gocql.UUID{}) ||
		catalog.release.Version != scyllaProjectCutoverCatalogVersion {
		return executionstorage.Migration{}, errors.New("ScyllaDB cutover planning requires the pinned v28 catalog before v29 installation")
	}
	return catalog.release, nil
}

func (catalog scyllaProjectCutoverCatalog) matchCatalogRow(columns []string, cells []reverseSourceCell) (bool, error) {
	step := scyllaProjectRestoreCatalog{sourceCatalog: catalog.recommission.restore.sourceCatalog,
		restoreVersion: scyllaProjectCutoverCatalogVersion, record: catalog.record}
	return step.matchCatalogRow(columns, cells)
}

var (
	errCutoverInstallBatch    = errors.New("ScyllaDB runtime cutover requires the verified plan SHA-256 as its v29 installation batch")
	errCutoverInstallIdentity = errors.New("ScyllaDB runtime cutover catalog identity changed during installation")
)

func (target *mySQLScyllaTarget) checkEmptyCutoverJournal(ctx context.Context, catalog scyllaProjectCutoverCatalog) error {
	if catalog.tableID == (gocql.UUID{}) {
		return nil
	}
	table := qualifiedTable(target.candidate.Administrator.Keyspace, scyllaProjectCutoverTable)
	var scope string
	err := target.admin.QueryWithContext(ctx, "SELECT scope FROM "+table+" LIMIT 1").Consistency(gocql.LocalQuorum).Scan(&scope)
	if !errors.Is(err, gocql.ErrNotFound) {
		return catalogFailure(ctx, "ScyllaDB runtime cutover installation requires an empty v29 journal")
	}
	return nil
}

// The caller holds both maintenance locks and independently verifies the
// original plan, offline roles and evidence at every boundary. The v29 batch
// persists the same pin across interruption, including before CREATE TABLE.
func (target *mySQLScyllaTarget) installProjectCutoverCatalog(ctx context.Context, initial scyllaProjectCutoverCatalog,
	planSHA256 string, recheck func(context.Context, scyllaProjectCutoverCatalog) error,
) (scyllaProjectCutoverCatalog, error) {
	var zero scyllaProjectCutoverCatalog
	if recheck == nil || target.admin == nil || target.candidate.Administrator.Password == "" {
		return zero, errors.New("ScyllaDB runtime cutover installation requires maintenance credentials and pinned plan verification")
	}
	if !validMySQLHistorySHA256(planSHA256) {
		return zero, errCutoverInstallBatch
	}
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		return zero, err
	}
	db := catalogDB{session: target.admin, keyspace: target.candidate.Administrator.Keyspace}
	step := plan[scyllaProjectCutoverCatalogVersion-1]
	current, err := target.loadProjectCutoverCatalogForInstall(ctx)
	if err != nil {
		return zero, err
	}
	if current != initial {
		return zero, errCutoverInstallIdentity
	}
	for {
		if current.record.version != 0 && current.record.batch != planSHA256 {
			return zero, errCutoverInstallBatch
		}
		if err := target.checkEmptyCutoverJournal(ctx, current); err != nil {
			return zero, err
		}
		if err := recheck(ctx, current); err != nil {
			return zero, err
		}
		confirmed, err := target.loadProjectCutoverCatalogForInstall(ctx)
		if err != nil {
			return zero, err
		}
		if confirmed != current {
			return zero, errCutoverInstallIdentity
		}
		if err := target.checkEmptyCutoverJournal(ctx, confirmed); err != nil {
			return zero, err
		}

		// Permit only the single intended change, retaining all prior UUIDs,
		// the serial preparation timestamp and the release through sealing.
		expected := current
		preparing := current.record.version == 0
		creating := !preparing && current.tableID == (gocql.UUID{})
		switch {
		case current.record.state == catalogApplied:
			return current, nil
		case preparing:
			expected.record, err = db.prepareWithBatch(ctx, step, planSHA256)
			if err == nil && expected.record.batch != planSHA256 {
				return zero, errCutoverInstallBatch
			}
			if err == nil && expected.record.state != catalogPrepared {
				return zero, errCutoverInstallIdentity
			}
		case creating:
			err = db.ensureMigrationSchema(ctx, plan, step)
		default:
			err = db.seal(ctx, current.record)
		}
		if err != nil {
			return zero, err
		}
		next, err := target.loadProjectCutoverCatalogForInstall(ctx)
		if err != nil {
			return zero, err
		}
		if creating {
			if next.tableID == (gocql.UUID{}) {
				return zero, errCutoverInstallIdentity
			}
			expected.tableID = next.tableID
		} else if !preparing {
			expected.record.state = catalogApplied
			expected.record.appliedAt = next.record.appliedAt
		}
		if next != expected {
			return zero, errCutoverInstallIdentity
		}
		current = next
	}
}
