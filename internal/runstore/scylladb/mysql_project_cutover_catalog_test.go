// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestScyllaCutoverCatalogLineage(t *testing.T) {
	normal, err := readCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	issue, err := readMySQLIssueDispatchCatalogPlan(normal)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := readProjectRecommissionCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	if len(normal) != 25 || len(issue) != 26 || len(worker) != 28 || len(plan) != 29 ||
		!reflect.DeepEqual(worker, plan[:28]) || !reflect.DeepEqual(issue, plan[:26]) {
		t.Fatal("cutover must extend only the dedicated v28 Worker manifest")
	}
	step := plan[28]
	want := executionstorage.Migration{Version: 29, Filename: "029_execution_mysql_runtime_cutover.cql",
		SHA256: "316da89b8dd12d4a61d0f22aef3bf43a9862cb2e8fbfdf155e8cd3d2162bd4b5"}
	if step.Migration != want || len(step.statements) != 1 || len(step.tables) != 1 || len(step.additions) != 0 ||
		step.tables[0].name != "mantis_execution_mysql_runtime_cutover" || strings.Contains(step.statements[0], ";") ||
		!strings.HasPrefix(step.statements[0], "CREATE TABLE IF NOT EXISTS @keyspace@."+step.tables[0].name+" (") {
		t.Fatal("unexpected runtime cutover storage release")
	}
	if err := compareCatalogTable(step.tables[0], catalogTable{comment: "mantis-execution:mysql-runtime-cutover:v29",
		columns: catalogColumns("scope", "text", map[string]string{"receipt": "blob"})}); err != nil {
		t.Fatal(err)
	}

	now := time.Unix(1700000000, 0).UTC()
	records := make([]catalogRecord, len(plan))
	for i, release := range plan {
		records[i] = catalogRecord{version: release.Version, filename: release.Filename, digest: release.SHA256,
			state: catalogApplied, batch: "batch", startedAt: now, appliedAt: now}
	}
	if audit, err := inspectCatalogRecords(records[:28], plan); err != nil || audit.Version != 28 || len(audit.Pending) != 1 || audit.Pending[0] != want {
		t.Fatalf("v28 did not propose exactly one future cutover release: %v", err)
	}
	if audit, err := inspectCatalogRecords(records, plan); err != nil || audit.Version != 29 || len(audit.Pending) != 0 {
		t.Fatalf("dedicated catalog rejected applied v29: %v", err)
	}
	for _, prior := range [][]catalogMigration{normal, issue, worker} {
		if _, err := inspectCatalogRecords(records, prior); err == nil {
			t.Fatalf("catalog with %d steps accepted v29", len(prior))
		}
	}
	for _, index := range []int{26, 27, 28} {
		saved := records[index]
		records[index].digest = strings.Repeat("0", 64)
		if _, err := inspectCatalogRecords(records, plan); err == nil {
			t.Fatalf("accepted altered v%d", index+1)
		}
		records[index] = saved
	}
}

// Only the disposable catalog fixture installs these steps directly. The
// product reader is read-only and provides no installation entrypoint.
func TestScyllaCutoverCatalogReadback(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace); err != nil {
		t.Fatal(err)
	}
	target := mySQLScyllaTarget{admin: session, candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: keyspace}}}
	db := catalogDB{session: session, keyspace: keyspace}
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	var before scyllaProjectRecommissionCatalog
	for _, step := range plan[26:] {
		if step.Version == 29 {
			before, err = target.loadProjectRecommissionCatalog(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			current, err := target.loadProjectCutoverCatalog(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if release, err := current.plannedRelease(before); err != nil || release != step.Migration {
				t.Fatalf("missing v29 proposal: %v", err)
			}
			replaced := before
			replaced.tableID[0] ^= 1
			if _, err := current.plannedRelease(replaced); err == nil {
				t.Fatal("accepted changed v28 identity")
			}
		} else if _, err := target.loadProjectCutoverCatalog(ctx); err == nil {
			t.Fatal("premature cutover planning without v28")
		}
		row, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		if step.Version == 29 {
			if _, err := target.loadProjectCutoverCatalog(ctx); err == nil {
				t.Fatal("accepted a prepared v29 release")
			}
		}
		if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
			t.Fatal(err)
		}
		if step.Version == 29 {
			if _, err := target.loadProjectCutoverCatalog(ctx); err == nil {
				t.Fatal("accepted a table without a sealed v29 release")
			}
		}
		if err := db.seal(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	applied, err := target.loadProjectCutoverCatalog(ctx)
	if err != nil || applied.recommission != before || applied.record.state != catalogApplied || applied.record.version != 29 ||
		applied.tableID == (gocql.UUID{}) || applied.tableID == before.tableID || applied.tableID == before.restore.tableID {
		t.Fatalf("unverified v29 lineage or journal identity: %v", err)
	}
	if _, err := applied.plannedRelease(before); err == nil {
		t.Fatal("installed v29 reused for a pre-install plan")
	}
	if _, err := target.loadProjectRecommissionCatalog(ctx, false); err == nil {
		t.Fatal("v28 Worker accepted v29")
	}
	if _, err := AuditCatalog(ctx, session, keyspace); err == nil {
		t.Fatal("ordinary runtime accepted v29")
	}
	table := qualifiedTable(keyspace, scyllaProjectCutoverTable)
	if err := session.QueryWithContext(ctx, "ALTER TABLE "+table+" WITH default_time_to_live = 60").Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := target.loadProjectCutoverCatalog(ctx); err == nil {
		t.Fatal("accepted a TTL-managed cutover journal")
	}
}
