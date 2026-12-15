// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func TestScyllaIssueDispatchImportCatalogPreservesV25AndResumesPreparedRelease(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	if err != nil || base.Version != mySQLReverseSourceCatalog || base.TargetVersion != base.Version {
		t.Fatalf("initialize legacy execution catalog: %+v, %v", base, err)
	}
	db := catalogDB{session: session, keyspace: keyspace}
	instances := EngineInstancesRepo{session: session, table: qualifiedTable(keyspace, engineInstanceTable)}
	const worker = "before-issue-import"
	if err := instances.HeartbeatInstance(ctx, runstore.Instance{InstanceID: worker, Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace); err == nil || !strings.Contains(err.Error(), "registered worker is still active") {
		t.Fatalf("Issue import release did not fence an existing Worker: %v", err)
	}
	unchanged, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !reflect.DeepEqual(unchanged, base) {
		t.Fatalf("blocked migration changed v25 audit: %+v, %v", unchanged, err)
	}
	if err := instances.DeleteEngineInstance(worker); err != nil {
		t.Fatal(err)
	}

	plan, err := readCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	plan, err = readMySQLIssueDispatchCatalogPlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	step := plan[len(plan)-1]
	record, err := db.prepare(ctx, step)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || prepared.Version != base.Version || prepared.TargetVersion != step.Version ||
		len(prepared.Attempts) != 1 || prepared.Attempts[0].BatchID != record.batch {
		t.Fatalf("prepared Issue import release not independently visible: %+v, %v", prepared, err)
	}
	applied, err := ApplyCatalog(ctx, session, keyspace, false)
	if err != nil || applied.Version != step.Version || len(applied.Pending) != 0 || len(applied.Attempts) != 0 ||
		!reflect.DeepEqual(applied.History[:base.Version], base.History) ||
		applied.History[base.Version].Filename != step.Filename || applied.History[base.Version].SHA256 != step.SHA256 {
		t.Fatalf("Issue import resume changed the base catalog or release receipt: %+v, %v", applied, err)
	}
	restorePlan, err := readProjectRestoreCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.inspect(ctx, restorePlan); err == nil {
		t.Fatal("project restore accepted the distinct Issue import release")
	}
}

func TestScyllaIssueDispatchImportCatalogRejectsLegacyRestoreReceipt(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	restore, err := readProjectRestoreCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	db := catalogDB{session: session, keyspace: keyspace}
	step := restore[len(restore)-1]
	original, err := db.prepare(ctx, step)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace); err == nil {
		t.Fatal("Issue import accepted the separate project restore receipt")
	}
	stillPrepared, err := db.serialRecord(ctx, step.Version)
	if err != nil || stillPrepared != original {
		t.Fatalf("refused import altered the project restore ledger: %+v, %v", stillPrepared, err)
	}
	tables, err := db.listTables(ctx)
	if err != nil || tables[mysqlIssueDispatchImportTable] {
		t.Fatalf("refused import created its archive table: %v", err)
	}
}
