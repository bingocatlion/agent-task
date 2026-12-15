// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestScyllaNativeIssueProjectRestoreCatalogLineage(t *testing.T) {
	legacy, err := readProjectRestoreCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	issue, err := reverseSourceCatalogPlan(catalogMySQLIssueDispatchVersion)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := readProjectRestoreCatalogPlanForSource(catalogMySQLIssueDispatchVersion)
	if err != nil {
		t.Fatal(err)
	}
	if len(legacy) != 26 || len(issue) != 26 || len(restore) != 27 ||
		!reflect.DeepEqual(legacy[:25], issue[:25]) || !reflect.DeepEqual(restore[:26], issue) {
		t.Fatal("project restore plans changed the immutable source catalog lineage")
	}
	for _, item := range []struct {
		step   catalogMigration
		file   string
		digest string
	}{
		{legacy[25], "026_execution_mysql_project_restore.cql", "7f7c6aa518675bd51391f3f3245fabb3ef4485c0876590e9c2b80f013ab85d76"},
		{issue[25], "026_execution_mysql_issue_dispatch_imports.cql", "25809e2cfc3554ae8ea97cf9eb36d3221bd73e33a8197d808d959c7785be3159"},
		{restore[26], "027_execution_mysql_native_issue_project_restore.cql", "2db9cbb51866732ab1f39a21f1ee11e174eed16bcd95107be71f1013d1545598"},
	} {
		if item.step.Filename != item.file || item.step.SHA256 != item.digest || len(item.step.tables) != 1 || len(item.step.additions) != 0 {
			t.Fatalf("unexpected sealed release metadata for %s: %+v", item.file, item.step)
		}
	}
	if err := compareCatalogTable(restore[26].tables[0], catalogTable{
		name: scyllaProjectRestoreTable, comment: "mantis-execution:mysql-project-restore:v27",
		columns: catalogColumns("scope", "text", map[string]string{"receipt": "blob"}),
	}); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaNativeIssueProjectRestoreCatalogPreservesSealedSnapshot(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace); err != nil {
		t.Fatal(err)
	}
	const catalog = catalogMySQLIssueDispatchVersion
	const format = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	target := mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: keyspace}},
		admin: session, runs: versionedRunsRepo(session, keyspace, catalog)}
	importTable := qualifiedTable(keyspace, mysqlIssueDispatchImportTable)
	putHistory := func(body string) {
		t.Helper()
		query := "INSERT INTO " + importTable + " (issue_id,kind,entry_id,project_id,payload) VALUES (?,?,?,?,?)"
		if err := session.QueryWithContext(ctx, query, "issue", 0, "attempt", "project", []byte(body)).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	const originalHistory = "original Issue history"
	putHistory(originalHistory)
	tables, err := reverseSourceTablesForCatalog(catalog)
	if err != nil {
		t.Fatal(err)
	}
	scan := func() (reverseSourceSnapshot, error) {
		return target.digestReverseSnapshotForFormat(ctx, catalog, format, tables, nil)
	}
	before, err := scan()
	if err != nil {
		t.Fatal(err)
	}
	if err := target.loadProjectRestoreCatalog(ctx, true, 0); err == nil {
		t.Fatal("the legacy restore plan accepted the distinct v26 Issue release")
	}
	if err := target.loadProjectRestoreCatalog(ctx, true, executionstorage.ScyllaMySQLReverseIssueDispatchFormat); err == nil {
		t.Fatal("the restore plan accepted the baseline Issue proof format")
	}
	if err := target.loadProjectRestoreCatalog(ctx, false, format); err == nil {
		t.Fatal("project restore accepted a missing v27 release")
	}
	if err := target.loadProjectRestoreCatalog(ctx, true, format); err != nil || target.restoreCatalog.record.version != 0 {
		t.Fatalf("v26 Issue was not accepted for maintenance installation: %v", err)
	}
	if _, err := scan(); err == nil {
		t.Fatal("native Issue restore accepted a snapshot before binding the exact return")
	}

	handoff := MySQLScyllaHandoffIntent{RuntimeRole: "forward_worker"}
	target.handoff = &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnRestorer: "project_restorer"}
	fence := MySQLScyllaReverseSourceReceipt{Kind: mySQLReverseSourceKind, Version: format, Scope: mySQLReverseSourceScope,
		Handoff: handoff, AuthorizationSHA256: strings.Repeat("a", 64), Keyspace: keyspace, CatalogVersion: catalog,
		NativeSnapshotSHA256: before.digest, Tables: len(tables), Rows: before.rows, SealedAt: time.Now().UTC().Truncate(time.Millisecond)}
	fenceRaw, err := json.Marshal(fence)
	if err != nil {
		t.Fatal(err)
	}
	fenceSHA, err := hashMySQLScyllaReport(fence)
	if err != nil {
		t.Fatal(err)
	}
	intent := executionstorage.ScyllaMySQLReturnIntent{Stage: executionstorage.ScyllaMySQLReverseCandidateIntent{
		Source: executionstorage.ScyllaMySQLReverseSourceProof{Format: format, AuthorizationSHA256: fence.AuthorizationSHA256,
			Keyspace: keyspace, FenceSHA256: fenceSHA},
	}}
	db := catalogDB{session: session, keyspace: keyspace}
	insert := "INSERT INTO " + target.handoffTable() + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
	if _, err := db.catalogLWT(ctx, insert, mySQLReverseSourceScope, fenceRaw); err != nil {
		t.Fatal(err)
	}
	binding, err := mySQLScyllaReturnBindingFromFence(fenceRaw, handoff, intent)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.bindMySQLScyllaReturn(ctx, binding); err != nil {
		t.Fatal(err)
	}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent, true); err != nil {
		t.Fatal(err)
	}
	confirmSnapshot := func() {
		t.Helper()
		if got, err := scan(); err != nil || got != before {
			t.Fatalf("restore catalog changed the original native snapshot: %+v %v", got, err)
		}
	}
	confirmSnapshot()

	plan, err := readProjectRestoreCatalogPlanForSource(catalog)
	if err != nil {
		t.Fatal(err)
	}
	step := plan[catalog]
	prepared, err := db.prepare(ctx, step)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.loadProjectRestoreCatalog(ctx, true, format); err != nil || target.restoreCatalog.record != prepared ||
		target.restoreCatalog.tableID != (gocql.UUID{}) {
		t.Fatalf("prepared release without DDL could not be resumed: %v", err)
	}
	confirmSnapshot()
	if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
		t.Fatal(err)
	}
	if err := target.loadProjectRestoreCatalog(ctx, true, format); err != nil || target.restoreCatalog.record != prepared ||
		target.restoreCatalog.tableID == (gocql.UUID{}) {
		t.Fatalf("prepared release with DDL could not be resumed: %v", err)
	}
	confirmSnapshot()
	if err := db.seal(ctx, prepared); err != nil {
		t.Fatal(err)
	}
	if err := target.loadProjectRestoreCatalog(ctx, false, format); err != nil {
		t.Fatal(err)
	}
	confirmSnapshot()
	if _, err := AuditCatalog(ctx, session, keyspace); err == nil {
		t.Fatal("ordinary catalog audit accepted the restore release")
	}
	if _, err := OpenRunsRepo(ctx, session, keyspace); err == nil {
		t.Fatal("ordinary execution startup accepted the restore release")
	}
	if got, err := target.readReverseSourceRecord(ctx); err != nil || !bytes.Equal(got, fenceRaw) {
		t.Fatalf("restore catalog changed the source fence bytes: %v", err)
	}
	if _, err := target.digestReverseSnapshotForFormat(ctx, catalog, executionstorage.ScyllaMySQLReverseIssueDispatchFormat, tables, nil); err == nil {
		t.Fatal("restore reinterpreted its v3 seal as v2")
	}
	bindingRaw, err := json.Marshal(binding)
	if err != nil {
		t.Fatal(err)
	}
	replaceHandoff := "UPDATE " + target.handoffTable() + " SET receipt=? WHERE scope=? IF receipt=?"
	for scope, raw := range map[string][]byte{mySQLReverseSourceScope: fenceRaw, mySQLReverseReturnScope: bindingRaw} {
		changed := append(bytes.Clone(raw), ' ')
		if applied, err := db.catalogLWT(ctx, replaceHandoff, changed, scope, raw); err != nil || !applied {
			t.Fatalf("could not change the %s fixture: %v", scope, err)
		}
		if _, err := scan(); err == nil {
			t.Fatalf("snapshot accepted different raw %s proof", scope)
		}
		if applied, err := db.catalogLWT(ctx, replaceHandoff, raw, scope, changed); err != nil || !applied {
			t.Fatalf("could not reset the %s fixture: %v", scope, err)
		}
		confirmSnapshot()
	}
	putHistory("changed Issue history")
	if got, err := scan(); err != nil || got.digest == before.digest || got.rows != before.rows {
		t.Fatalf("restore snapshot excluded an original Issue archive row: %+v %v", got, err)
	}
	putHistory(originalHistory)
	confirmSnapshot()

	updateBatch := "UPDATE " + db.historyTable() + " SET batch_id=? WHERE version=?"
	if err := session.QueryWithContext(ctx, updateBatch, "tampered-source", catalog).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if got, err := scan(); err != nil || got.digest == before.digest || got.rows != before.rows {
		t.Fatalf("the projected snapshot failed to hash the sealed Issue v26 ledger row: %+v %v", got, err)
	}
	if err := session.QueryWithContext(ctx, updateBatch, "tampered-restore", step.Version).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := scan(); err == nil || !strings.Contains(err.Error(), "catalog record changed") {
		t.Fatalf("snapshot excluded a v27 ledger row with different raw proof: %v", err)
	}
}
