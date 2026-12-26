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

	upgraded, err := domains.apply(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, upgraded, base.Version+1, err)
	if !reflect.DeepEqual(upgraded.History[:base.Version], base.History) {
		t.Fatal("applying the valid next step rewrote the sealed base history")
	}
}
