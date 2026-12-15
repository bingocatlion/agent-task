// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestScyllaProjectRecommissionCatalogLineage(t *testing.T) {
	base, err := readCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := readProjectRestoreCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	restore, err := readProjectRestoreCatalogPlanForSource(catalogMySQLIssueDispatchVersion)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := readProjectRecommissionCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	if len(base) != 25 || len(legacy) != 26 || len(restore) != 27 || len(plan) != 28 ||
		!reflect.DeepEqual(restore, plan[:27]) || !reflect.DeepEqual(base, plan[:25]) ||
		plan[25].Filename == legacy[25].Filename || plan[26].Filename != "027_execution_mysql_native_issue_project_restore.cql" {
		t.Fatal("v28 must extend only the native Issue restore release")
	}
	step := plan[27]
	if step.Version != 28 || step.Filename != "028_execution_mysql_worker_recommission.cql" ||
		step.SHA256 != "9bc4293eb2b6e26dda9a7d5795b976f1f7ec7372afc478cf09baaf55a8e44373" ||
		len(step.statements) != 1 || len(step.tables) != 1 || len(step.additions) != 0 ||
		step.tables[0].name != "mantis_execution_mysql_worker_recommission" {
		t.Fatal("unexpected Worker recommission release")
	}
	if err := compareCatalogTable(step.tables[0], catalogTable{comment: "mantis-execution:mysql-worker-recommission:v28",
		columns: catalogColumns("scope", "text", map[string]string{"receipt": "blob"})}); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaProjectRecommissionCatalogResume(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace); err != nil {
		t.Fatal(err)
	}
	target := mySQLScyllaTarget{admin: session,
		candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: keyspace, Password: "fixture"}}}
	if _, err := target.loadProjectRecommissionCatalog(ctx, true); err == nil {
		t.Fatal("v26 Issue dispatch alone allowed installation")
	}
	db := catalogDB{session: session, keyspace: keyspace}
	restore, err := readProjectRestoreCatalogPlanForSource(catalogMySQLIssueDispatchVersion)
	if err != nil {
		t.Fatal(err)
	}
	row, err := db.prepare(ctx, restore[26])
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ensureMigrationSchema(ctx, restore, restore[26]); err != nil {
		t.Fatal(err)
	}
	if err := db.seal(ctx, row); err != nil {
		t.Fatal(err)
	}
	if _, err := target.loadProjectRecommissionCatalog(ctx, false); err == nil {
		t.Fatal("v27 restore was accepted as applied v28")
	}
	if _, err := target.installProjectRecommissionCatalog(ctx, nil); err == nil {
		t.Fatal("installation without a pinned restore verifier succeeded")
	}
	before, err := target.loadProjectRecommissionCatalog(ctx, true)
	if err != nil || before.record.version != 0 || before.restore.tableID == (gocql.UUID{}) {
		t.Fatalf("missing isolated v27 starting state: %v", err)
	}
	stop := errors.New("verification stopped")
	for boundary := 0; boundary < 3; boundary++ {
		_, err := target.installProjectRecommissionCatalog(ctx, func(_ context.Context, catalog scyllaProjectRecommissionCatalog) error {
			if catalog.restore != before.restore {
				t.Fatal("restore identity changed")
			}
			stage := 0
			if catalog.record.version != 0 {
				stage++
			}
			if catalog.tableID != (gocql.UUID{}) {
				stage++
			}
			if stage == boundary {
				return stop
			}
			return nil
		})
		if !errors.Is(err, stop) {
			t.Fatalf("missed verification boundary %d: %v", boundary, err)
		}
		if _, err := target.loadProjectRecommissionCatalog(ctx, false); err == nil {
			t.Fatal("an interrupted installation became authoritative")
		}
	}
	verify := func(_ context.Context, catalog scyllaProjectRecommissionCatalog) error {
		if catalog.restore != before.restore {
			t.Fatal("resuming installation changed v27")
		}
		return nil
	}
	applied, err := target.installProjectRecommissionCatalog(ctx, verify)
	if err != nil || applied.record.state != catalogApplied || applied.tableID == (gocql.UUID{}) || applied.tableID == before.restore.tableID {
		t.Fatalf("failed to seal isolated v28 journal: %v", err)
	}
	if again, err := target.installProjectRecommissionCatalog(ctx, verify); err != nil || again != applied {
		t.Fatalf("v28 did not replay exactly: %v", err)
	}
	if _, err := AuditCatalog(ctx, session, keyspace); err == nil {
		t.Fatal("normal runtime catalog accepted v28")
	}
	if err := target.loadProjectRestoreCatalog(ctx, false, executionstorage.ScyllaMySQLReverseNativeIssueFormat); err == nil {
		t.Fatal("restore-only path accepted v28")
	}
	if err := session.QueryWithContext(ctx, "ALTER TABLE "+target.recommissionJournalTable()+" ADD unexpected text").Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := target.loadProjectRecommissionCatalog(ctx, false); err == nil {
		t.Fatal("modified authority journal shape was accepted")
	}
}
