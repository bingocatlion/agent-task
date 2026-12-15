// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"slices"
	"testing"
)

func TestScyllaCutoverGrantsKeepMigrationEvidenceReadOnly(t *testing.T) {
	const keyspace = "cutover_grants_fixture"
	api, worker := mysqlScyllaCutoverGrants(keyspace)
	if api.SelectKeyspace != keyspace || worker.SelectKeyspace != keyspace || len(api.ModifyTables) != 41 || len(worker.ModifyTables) != 18 {
		t.Fatal("missing the proposed API or Worker grant manifest")
	}
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	tables := make(map[string]bool)
	for _, migration := range plan {
		for _, table := range migration.tables {
			tables[table.name] = true
		}
	}
	protected := []string{catalogHistoryTable, mySQLStageClaimTable, mySQLStageRowsTable, mySQLRunAliasTable,
		mySQLRunPublicationTable, mySQLHandoffTable, mysqlIssueDispatchImportTable, scyllaProjectRestoreTable,
		scyllaProjectRecommissionTable, scyllaProjectCutoverTable}
	for _, grants := range []MySQLScyllaCutoverRoleGrants{api, worker} {
		if !slices.IsSorted(grants.ModifyTables) || len(slices.Compact(slices.Clone(grants.ModifyTables))) != len(grants.ModifyTables) {
			t.Fatal("role grant manifest is not sorted and unique")
		}
		for _, table := range grants.ModifyTables {
			if !tables[table] || slices.Contains(protected, table) {
				t.Fatalf("unexpected table MODIFY grant: %s", table)
			}
		}
	}
	for name := range tables {
		writable := slices.Contains(api.ModifyTables, name) || slices.Contains(worker.ModifyTables, name)
		if writable == slices.Contains(protected, name) {
			t.Fatalf("unclassified or writable migration table: %s", name)
		}
	}
	if slices.Contains(worker.ModifyTables, runnerSessionTable) || slices.Contains(api.ModifyTables, taskByRunTable) ||
		!slices.Contains(api.ModifyTables, runnerSessionTable) || !slices.Contains(worker.ModifyTables, taskByRunTable) {
		t.Fatal("API-only session and Worker-only task publication permissions were mixed")
	}
}
