// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// testScyllaCatalog provisions an empty, used-only-by-this-test vnode keyspace.
// Mutation commands in this package use the real native loopback test endpoint.
func testScyllaCatalog(t *testing.T) (context.Context, *gocql.Session, string) {
	t.Helper()
	return testScyllaCatalogWithReplication(t, 1)
}

func testScyllaCatalogWithReplication(t *testing.T, replication int) (context.Context, *gocql.Session, string) {
	t.Helper()
	keyspace := "mantis_exec_test_" + strings.ToLower(rand.Text())
	cfg := testScyllaConnection(t, keyspace)
	cluster, err := cfg.cluster()
	if err != nil {
		t.Fatal(err)
	}
	cluster.Keyspace = ""
	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal("could not connect to the local ScyllaDB execution fixture")
	}
	t.Cleanup(session.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	ddl := fmt.Sprintf(`CREATE KEYSPACE "%s" WITH replication = {'class':'NetworkTopologyStrategy','%s':%d}
		AND durable_writes = true AND tablets = {'enabled':false}`, keyspace, cfg.DataCenter, replication)
	if err := session.QueryWithContext(ctx, ddl).DefaultTimestamp(false).Exec(); err != nil {
		t.Fatalf("provision dedicated ScyllaDB execution fixture: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		if err := session.QueryWithContext(cleanup, `DROP KEYSPACE "`+keyspace+`"`).DefaultTimestamp(false).Exec(); err != nil {
			t.Errorf("remove dedicated ScyllaDB test keyspace: %v", err)
		}
	})
	if err := session.AwaitSchemaAgreement(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, session, keyspace
}

func testScyllaConnection(t *testing.T, keyspace string) ConnectionConfig {
	t.Helper()
	host := os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_HOST")
	if host == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_SCYLLADB_HOST to a loopback ScyllaDB fixture")
	}
	address, err := netip.ParseAddr(host)
	if err != nil || !address.Unmap().IsLoopback() || address.Zone() != "" {
		t.Fatal("ScyllaDB execution tests require a literal loopback address")
	}
	port, err := strconv.Atoi(os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_PORT"))
	if err != nil || port < 1 || port > 65535 {
		t.Fatal("set MANTIS_EXECUTION_TEST_SCYLLADB_PORT to the isolated fixture port")
	}
	dc := os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER")
	if !executionDCName.MatchString(dc) {
		t.Fatal("set MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER to the fixture data center")
	}
	return ConnectionConfig{Hosts: []string{host}, Port: port, DataCenter: dc, Development: true, Keyspace: keyspace}
}

func TestScyllaExecutionCatalogAuditsInitUpgradeAndPhysicalDrift(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	plan, err := readCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	empty, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || empty.Driver != "scylladb" || empty.Service != "mantis-execution" || empty.Version != 0 ||
		empty.TargetVersion != len(plan) || len(empty.Pending) != len(plan) || len(empty.History) != 0 || len(empty.Attempts) != 0 {
		t.Fatalf("empty physical keyspace status: %+v %v", empty, err)
	}
	if _, err := ApplyCatalog(ctx, session, keyspace, false); err == nil {
		t.Fatal("upgrade adopted an uninitialized keyspace")
	}
	db := catalogDB{session: session, keyspace: keyspace}
	if names, err := db.listTables(ctx); err != nil || len(names) != 0 {
		t.Fatalf("status or refused upgrade mutated the empty keyspace: %v %v", names, err)
	}
	installed, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, installed, len(plan), err)

	for _, read := range []func() (executionstorage.Audit, error){
		func() (executionstorage.Audit, error) { return AuditCatalog(ctx, session, keyspace) },
		func() (executionstorage.Audit, error) { return ApplyCatalog(ctx, session, keyspace, true) },
		func() (executionstorage.Audit, error) { return ApplyCatalog(ctx, session, keyspace, false) },
	} {
		again, err := read()
		assertScyllaCatalogInstalled(t, again, len(plan), err)
		if !slices.Equal(installed.History, again.History) {
			t.Fatal("repeat operations changed an applied digest, batch or timestamp")
		}
	}
	if err := db.executeSchema(ctx, `ALTER TABLE @keyspace@.`+catalogCommandsTable+` ADD unauthorized_column text`); err != nil {
		t.Fatal(err)
	}
	for _, verify := range []func() (executionstorage.Audit, error){
		func() (executionstorage.Audit, error) { return AuditCatalog(ctx, session, keyspace) },
		func() (executionstorage.Audit, error) { return ApplyCatalog(ctx, session, keyspace, false) },
	} {
		result, err := verify()
		if err == nil || !strings.Contains(err.Error(), "unexpected columns, types or primary key") || !slices.Equal(installed.History, result.History) {
			t.Fatalf("physical drift did not fail closed with the valid ledger prefix: %+v %v", result, err)
		}
	}
}

func TestScyllaExecutionCatalogResumesPreparedReceiptAcrossConnections(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	plan, err := readCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	const index = 0
	db := catalogDB{session: session, keyspace: keyspace}
	if err := db.executeSchema(ctx, plan[0].statements[0]); err != nil {
		t.Fatal(err)
	}
	prepared, err := db.prepare(ctx, plan[index])
	if err != nil || prepared.state != catalogPrepared || prepared.batch == "" {
		t.Fatalf("cannot prepare the initial audit receipt: %+v %v", prepared, err)
	}
	status, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || status.Version != 0 || len(status.Pending) != len(plan) || len(status.Attempts) != 1 || status.Attempts[0].BatchID != prepared.batch {
		t.Fatalf("interrupted migration did not expose its original prepared batch: %+v %v", status, err)
	}
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	result := runConcurrentScyllaCatalog(t, ctx, keyspace, []*gocql.Session{session, second}, false)
	if result.History[0].BatchID != prepared.batch {
		t.Fatal("resume fabricated a new history batch for existing CQL")
	}
}

func TestScyllaExecutionCatalogConcurrentFreshInitialization(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	runConcurrentScyllaCatalog(t, ctx, keyspace, []*gocql.Session{session, second}, true)
}

func runConcurrentScyllaCatalog(t *testing.T, ctx context.Context, keyspace string, sessions []*gocql.Session, initialize bool) executionstorage.Audit {
	t.Helper()
	plan, err := readCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		audit executionstorage.Audit
		err   error
	}
	results := make(chan result, len(sessions))
	start := make(chan struct{})
	var waiting sync.WaitGroup
	for _, session := range sessions {
		waiting.Go(func() {
			<-start
			audit, err := ApplyCatalog(ctx, session, keyspace, initialize)
			results <- result{audit, err}
		})
	}
	close(start)
	waiting.Wait()
	close(results)
	var observed executionstorage.Audit
	for result := range results {
		assertScyllaCatalogInstalled(t, result.audit, len(plan), result.err)
		if observed.Version != 0 && !slices.Equal(observed.History, result.audit.History) {
			t.Fatal("concurrent installers did not reconcile the same immutable receipt")
		}
		observed = result.audit
	}
	return observed
}

func assertScyllaCatalogInstalled(t *testing.T, audit executionstorage.Audit, target int, err error) {
	t.Helper()
	if err != nil || audit.Version != target || audit.TargetVersion != target || len(audit.History) != target ||
		len(audit.Pending) != 0 || len(audit.Attempts) != 0 {
		t.Fatalf("ScyllaDB execution migration did not finish: %+v %v", audit, err)
	}
	for _, item := range audit.History {
		_, err := time.Parse(time.RFC3339Nano, item.Applied)
		if err != nil || item.BatchID == "" || item.Filename == "" || len(item.SHA256) != 64 {
			t.Fatalf("invalid applied audit evidence: %+v", item)
		}
	}
}

func TestScyllaExecutionCatalogRefusesUnownedAndCorruptSchemas(t *testing.T) {
	t.Run("hub namespace", func(t *testing.T) {
		for _, name := range []string{"mantis", "mantis_hub", "system_schema", `bad"keyspace`} {
			if _, err := ApplyCatalog(context.Background(), nil, name, true); err == nil || strings.Contains(err.Error(), "connected session") {
				t.Fatalf("unsafe ScyllaDB keyspace %q reached database bootstrap: %v", name, err)
			}
		}
	})
	t.Run("foreign domain", func(t *testing.T) {
		ctx, session, keyspace := testScyllaCatalog(t)
		db := catalogDB{session: session, keyspace: keyspace}
		if err := db.executeSchema(ctx, `CREATE TABLE @keyspace@.tenant_heads (tenant_id text PRIMARY KEY, revision bigint)`); err != nil {
			t.Fatal(err)
		}
		if _, err := ApplyCatalog(ctx, session, keyspace, true); err == nil || !strings.Contains(err.Error(), "outside its catalog") {
			t.Fatalf("foreign Hub table accepted for adoption: %v", err)
		}
		if tables, err := db.listTables(ctx); err != nil || len(tables) != 1 || !tables["tenant_heads"] {
			t.Fatalf("refused bootstrap mutated another domain: %v %v", tables, err)
		}
	})
	t.Run("unowned physical run table", func(t *testing.T) {
		ctx, session, keyspace := testScyllaCatalog(t)
		db := catalogDB{session: session, keyspace: keyspace}
		plan, err := readCatalogPlan()
		if err != nil || len(plan) == 0 {
			t.Fatal(err)
		}
		if err := db.executeSchema(ctx, plan[0].statements[1]); err != nil {
			t.Fatal(err)
		}
		if _, err := ApplyCatalog(ctx, session, keyspace, true); err == nil || !strings.Contains(err.Error(), "no prepared migration receipt") {
			t.Fatalf("exact table without a prepared migration was adopted: %v", err)
		}
		if tables, err := db.listTables(ctx); err != nil || len(tables) != 1 || !tables[catalogCommandsTable] {
			t.Fatalf("refused adoption fabricated an audit ledger: %v %v", tables, err)
		}
	})
	t.Run("wrong primary key in prepared table", func(t *testing.T) {
		ctx, session, keyspace := testScyllaCatalog(t)
		db := catalogDB{session: session, keyspace: keyspace}
		plan, err := readCatalogPlan()
		if err != nil || len(plan) == 0 {
			t.Fatal(err)
		}
		if err := db.executeSchema(ctx, plan[0].statements[0]); err != nil {
			t.Fatal(err)
		}
		if _, err := db.prepare(ctx, plan[0]); err != nil {
			t.Fatal(err)
		}
		wrongKey := strings.Replace(plan[0].statements[1], "command_id text PRIMARY KEY,\n    project_id text,", "command_id text,\n    project_id text PRIMARY KEY,", 1)
		if wrongKey == plan[0].statements[1] {
			t.Fatal("cannot construct wrong primary-key fixture from embedded CQL")
		}
		if err := db.executeSchema(ctx, wrongKey); err != nil {
			t.Fatal(err)
		}
		if audit, err := ApplyCatalog(ctx, session, keyspace, false); err == nil || audit.Version != 0 || len(audit.Attempts) != 1 ||
			!strings.Contains(err.Error(), "unexpected columns, types or primary key") {
			t.Fatalf("wrong primary key did not block migration sealing: %+v %v", audit, err)
		}
	})
	t.Run("skipped history", func(t *testing.T) {
		ctx, session, keyspace := testScyllaCatalog(t)
		db := catalogDB{session: session, keyspace: keyspace}
		plan, err := readCatalogPlan()
		if err != nil || len(plan) == 0 {
			t.Fatal(err)
		}
		if err := db.executeSchema(ctx, plan[0].statements[0]); err != nil {
			t.Fatal(err)
		}
		insert := `INSERT INTO ` + db.historyTable() + ` (version,filename,sha256,batch_id,state,started_at)
			VALUES (2, '002_unrelated.cql', 'invalid', 'outside-history', 'prepared', toTimestamp(now()))`
		if err := session.QueryWithContext(ctx, insert).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
		if audit, err := ApplyCatalog(ctx, session, keyspace, false); err == nil || audit.Version != 0 || len(audit.Pending) != len(plan) ||
			!strings.Contains(err.Error(), "skipped or unsupported version") {
			t.Fatalf("skipped migration did not fail with pending status: %+v %v", audit, err)
		}
		if tables, err := db.listTables(ctx); err != nil || len(tables) != 1 || !tables[catalogHistoryTable] {
			t.Fatalf("invalid history authorized physical DDL: %v %v", tables, err)
		}
	})
}

func TestScyllaExecutionCatalogV2PreservesV1RunAndAudit(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	plan, err := readCatalogPlan()
	if err != nil || len(plan) < 2 {
		t.Fatalf("execution catalog does not include v2: %v", err)
	}
	const originalV1SHA = "1a66ad3e7b543d9de3af2627cd56931abccf5a3d1a2f7da2db0365b3483546be"
	if plan[0].SHA256 != originalV1SHA {
		t.Fatalf("original installed v1 CQL changed: %s", plan[0].SHA256)
	}
	db := catalogDB{session: session, keyspace: keyspace}
	if err := db.executeSchema(ctx, plan[0].statements[0]); err != nil {
		t.Fatal(err)
	}
	receipt, err := db.prepare(ctx, plan[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range plan[0].statements[1:] {
		if err := db.executeSchema(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.seal(ctx, receipt); err != nil {
		t.Fatal(err)
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != 1 || len(before.Pending) != len(plan)-1 || before.Pending[0].Version != 2 ||
		len(before.History) != 1 || before.History[0].SHA256 != originalV1SHA || before.History[0].BatchID != receipt.batch {
		t.Fatalf("installed v1 audit did not expose exact v2 upgrade: %+v %v", before, err)
	}
	if _, err := OpenRunsRepo(ctx, session, keyspace); err == nil {
		t.Fatal("current schema guard accepted a v1 catalog with pending migrations")
	}
	// The fixture writes through the v1 run command implementation before
	// applying v2. Its storage contract remains unchanged by the new tables.
	v1 := &RunsRepo{session: session, table: qualifiedTable(keyspace, catalogCommandsTable)}
	dispatch, originalRun := createScyllaRun(t, ctx, v1, "kept-on-v1", "running")
	if err := v1.TryAcquireRunLease(originalRun.ID, "v1-worker", originalRun.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	leased, err := v1.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || leased.OwnerInstanceID != "v1-worker" || leased.Generation == 0 {
		t.Fatalf("v1 run did not have a real durable lease before upgrade: %v", err)
	}
	upgraded, err := ApplyCatalog(ctx, session, keyspace, false)
	assertScyllaCatalogInstalled(t, upgraded, len(plan), err)
	if !slices.Equal(upgraded.History[:1], before.History) || upgraded.History[1].SHA256 != plan[1].SHA256 {
		t.Fatal("ScyllaDB v2 upgrade replaced existing history or recorded the wrong migration")
	}
	store, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	after, err := store.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || after.ID != leased.ID || after.Input != leased.Input || after.Revision != leased.Revision ||
		after.OwnerInstanceID != leased.OwnerInstanceID || after.Generation != leased.Generation || !after.LeaseUntil.Equal(leased.LeaseUntil) {
		t.Fatalf("v2 upgrade changed prior run graph, receipt or lease: %v", err)
	}
	if _, err := OpenProjectsRepo(ctx, session, keyspace); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaExecutionCatalogV3PreservesV2ProjectAndAudit(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	plan, err := readCatalogPlan()
	if err != nil || len(plan) < 3 {
		t.Fatalf("execution catalog does not include v3: %v", err)
	}
	const v2SHA = "010fc2fbaf3e7e12a62340b0d58c45fed0c72868a188f1e9281352732c8319c3"
	if plan[1].SHA256 != v2SHA {
		t.Fatal("installed v2 CQL was edited")
	}
	db := catalogDB{session: session, keyspace: keyspace}
	if err := db.executeSchema(ctx, plan[0].statements[0]); err != nil {
		t.Fatal(err)
	}
	for _, step := range plan[:2] {
		receipt, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		for _, statement := range step.statements {
			if err := db.executeSchema(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.seal(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != 2 || len(before.History) != 2 || before.History[1].SHA256 != v2SHA ||
		len(before.Pending) != len(plan)-2 || before.Pending[0].Version != 3 {
		t.Fatalf("installed v2 catalog did not expose v3 migration: %+v %v", before, err)
	}
	accounts := &AccountsRepo{session: session, table: qualifiedTable(keyspace, accountsTable), bootstrapTable: qualifiedTable(keyspace, accountBootstrapTable)}
	projects := &ProjectsRepo{session: session, projects: qualifiedTable(keyspace, projectTable), candidates: qualifiedTable(keyspace, projectCandidateTable)}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "ready-on-v2"})
	if err != nil || owner.ID <= 0 {
		t.Fatalf("failed to create durable account before v3: %v", err)
	}
	if err := projects.PutProject(domain.Project{ID: "kept-v2-authority", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	current, found, err := projects.ProjectMembership("kept-v2-authority")
	if err != nil || !found || current.OwnerID != owner.ID {
		t.Fatalf("failed to establish a v2 project scope: %v", err)
	}
	if _, err := OpenRunnersRepo(ctx, session, keyspace, accounts, projects); err == nil {
		t.Fatal("v3 Runner registry opened against v2 CQL")
	}
	upgraded, err := ApplyCatalog(ctx, session, keyspace, false)
	assertScyllaCatalogInstalled(t, upgraded, len(plan), err)
	if !slices.Equal(before.History, upgraded.History[:2]) || upgraded.History[2].SHA256 != plan[2].SHA256 {
		t.Fatal("v3 upgrade did not preserve v1/v2 audit history or v3 digest")
	}
	runners, err := OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	after, found, err := runners.projects.ProjectMembership(current.ID)
	if err != nil || !found || after.OwnerID != owner.ID || after.MembersVersion != current.MembersVersion {
		t.Fatalf("v3 physical migration disturbed the v2 membership snapshot: %v", err)
	}
	if err := runners.RegisterRunner(domain.Runner{ID: "first-runner-after-v3", OwnerUserID: owner.ID,
		SessionTokenHash: strings.Repeat("a", 64)}, false); err != nil {
		t.Fatal(err)
	}
}
