// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionOptionalCatalogRejectsOutOfOrderUpgrades(t *testing.T) {
	_, session, keyspace := testScyllaCatalog(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db := catalogDB{session: session, keyspace: keyspace}
	type migration func(context.Context, *gocql.Session, string) (executionstorage.Audit, error)
	type optionalMigration struct {
		name  string
		apply migration
	}
	domains := optionalMigration{"business-domains", ApplyBusinessDomainCatalog}
	later := []optionalMigration{
		{"domain-assignments", ApplyBusinessDomainAssignmentCatalog},
		{"report-projects", ApplyBusinessReportProjectCatalog},
		{"report-issues", ApplyBusinessReportIssueCatalog},
		{"insight-sources", ApplyInsightSourcesCatalog},
		{"insight-execution-write", ApplyInsightExecutionWriteCatalog},
		{"insight-source-history", ApplyInsightSourceHistoryCatalog},
		{"insight-project-history", ApplyInsightProjectHistoryCatalog},
		{"insight-management", ApplyInsightManagementCatalog},
		{"native-mr-observations", ApplyNativeMRObservationsCatalog},
		{"native-mr-discovery", ApplyNativeMRDiscoveryCatalog},
		{"report-runs", ApplyBusinessReportRunCatalog},
		{"native-mr-tracker", ApplyNativeMRTrackerCatalog},
	}
	confirmRefusals := func(t *testing.T, upgrades []optionalMigration, reason string) {
		t.Helper()
		before, err := AuditCatalog(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		beforeTables, err := db.listTables(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, upgrade := range upgrades {
			t.Run(upgrade.name, func(t *testing.T) {
				if _, err := upgrade.apply(ctx, session, keyspace); err == nil || !strings.Contains(err.Error(), reason) {
					t.Fatalf("expected an upgrade-order refusal containing %q, got %v", reason, err)
				}
			})
		}
		after, err := AuditCatalog(ctx, session, keyspace)
		if err != nil || !reflect.DeepEqual(before, after) {
			t.Fatalf("refused upgrades changed the audit ledger: before=%+v after=%+v err=%v", before, after, err)
		}
		afterTables, err := db.listTables(ctx)
		if err != nil || !maps.Equal(beforeTables, afterTables) {
			t.Fatalf("refused upgrades changed the physical catalog: before=%v after=%v err=%v", beforeTables, afterTables, err)
		}
	}
	t.Run("empty-keyspace", func(t *testing.T) {
		confirmRefusals(t, append([]optionalMigration{domains}, later...), "fully upgraded")
	})

	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	t.Run("initialized-base", func(t *testing.T) {
		confirmRefusals(t, later, "catalog predecessor")
	})
	t.Run("foreign-table-preserves-base-audit", func(t *testing.T) {
		const table = "unrelated_project_heads"
		if err := db.executeSchema(ctx, `CREATE TABLE @keyspace@.unrelated_project_heads (id text PRIMARY KEY, revision bigint)`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.executeSchema(ctx, `DROP TABLE @keyspace@.unrelated_project_heads`); err != nil {
				t.Error(err)
			}
		})
		q := qualifiedTable(keyspace, table)
		if err := session.QueryWithContext(ctx, "INSERT INTO "+q+" (id, revision) VALUES (?, ?)", "foreign", int64(7)).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
		before, err := db.listTables(ctx)
		if err != nil || !before[table] {
			t.Fatalf("foreign-table fixture was not visible: %v %v", before, err)
		}
		upgrades := append([]optionalMigration{domains, {"run-family", ApplyRunFamilyExecutionCatalog}}, later...)
		for _, upgrade := range upgrades {
			t.Run(upgrade.name, func(t *testing.T) {
				audit, err := upgrade.apply(ctx, session, keyspace)
				if err == nil || !strings.Contains(err.Error(), "outside its catalog") || !reflect.DeepEqual(base, audit) {
					t.Fatalf("foreign table did not preserve and refuse the base catalog: %+v %v", audit, err)
				}
			})
		}
		after, err := db.listTables(ctx)
		if err != nil || !maps.Equal(before, after) {
			t.Fatalf("refused upgrades changed physical tables: before=%v after=%v err=%v", before, after, err)
		}
		var revision int64
		if err := session.QueryWithContext(ctx, "SELECT revision FROM "+q+" WHERE id = ?", "foreign").Consistency(gocql.LocalQuorum).Scan(&revision); err != nil || revision != 7 {
			t.Fatalf("refused upgrades changed unrelated data: revision=%d err=%v", revision, err)
		}
	})

	upgraded, err := domains.apply(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, upgraded, base.Version+1, err)
	if !reflect.DeepEqual(upgraded.History[:base.Version], base.History) {
		t.Fatal("applying the valid next step rewrote the sealed base history")
	}
}
