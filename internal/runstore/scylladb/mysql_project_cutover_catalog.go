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
	var zero, result scyllaProjectCutoverCatalog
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
	audit := state.audit
	if len(audit.Attempts) != 0 || audit.Version != scyllaProjectRecommissionCatalogVersion && audit.Version != scyllaProjectCutoverCatalogVersion {
		return zero, errors.New("ScyllaDB runtime cutover requires a fully applied v28 or v29 catalog")
	}
	restore := &result.recommission.restore
	*restore = scyllaProjectRestoreCatalog{sourceCatalog: catalogMySQLIssueDispatchVersion,
		sourceFormat: executionstorage.ScyllaMySQLReverseNativeIssueFormat, restoreVersion: scyllaNativeIssueProjectRestoreCatalogVersion}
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
	step := plan[scyllaProjectCutoverCatalogVersion-1]
	result.release = step.Migration
	if audit.Version == step.Version {
		result.record, result.tableID, err = target.recommissionStep(ctx, db, audit, step)
		if err != nil {
			return zero, err
		}
		if result.tableID == restore.tableID || result.tableID == worker.tableID {
			return zero, errors.New("ScyllaDB runtime cutover requires a distinct v29 journal")
		}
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
