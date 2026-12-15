// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func TestScyllaIssueCalendarRefusesLiveOlderWorkerBeforeCatalogWrites(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	for _, step := range plan[4:catalogIssueExecutionVersion] {
		receipt, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
			t.Fatal(err)
		}
		if err := db.seal(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != catalogIssueExecutionVersion || len(before.Attempts) != 0 {
		t.Fatalf("fixture did not install a clean v17 catalog: %+v, %v", before, err)
	}
	instances := EngineInstancesRepo{session: session, table: qualifiedTable(keyspace, engineInstanceTable)}
	const id = "prior-scylla-issue-worker"
	if err := instances.HeartbeatInstance(ctx, runstore.Instance{InstanceID: id, Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyCatalog(ctx, session, keyspace, false); err == nil || !strings.Contains(err.Error(), "registered worker is still active") {
		t.Fatalf("v20 upgrade did not refuse a registered older Worker: %v", err)
	}
	after, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !reflect.DeepEqual(after, before) {
		t.Fatalf("refused upgrade changed the catalog ledger or installed intermediate schema: %+v, %v", after, err)
	}
	if err := instances.DeleteEngineInstance(id); err != nil {
		t.Fatal(err)
	}
	upgraded, err := ApplyCatalog(ctx, session, keyspace, false)
	if err != nil || upgraded.Version < catalogIssueCalendarVersion || upgraded.Version != upgraded.TargetVersion || len(upgraded.Pending) != 0 ||
		!reflect.DeepEqual(upgraded.History[:before.Version], before.History) {
		t.Fatalf("offline upgrade did not preserve history: %+v, %v", upgraded, err)
	}
}
