// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"slices"
	"testing"
)

func TestCutoverFamilyReturnBindsNativeCatalog(t *testing.T) {
	tables, err := cutoverFamilyReturnTables()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{runCommandTable, runFamilyTable, runFamilyChildrenTable, fixedAdmissionQueueTable,
		workflowReferenceFenceTable, artifactChunkTable, taskAuthorityTable} {
		index := slices.IndexFunc(tables, func(table catalogTable) bool { return table.name == name })
		if index < 0 {
			t.Fatalf("missing native table %s", name)
		}
		if name == runCommandTable && tables[index].columns["family_handoff"].dataType != "blob" {
			t.Fatal("family return omitted the original dispatch-to-family handoff")
		}
	}
	if slices.ContainsFunc(tables, func(table catalogTable) bool { return table.name == mySQLHandoffTable }) {
		t.Fatal("the existing v26 handoff journal must remain in the original authorization domain")
	}
}

func TestCutoverFamilyReturnRejectsOrphansAndCycles(t *testing.T) {
	newInventory := func() cutoverFamilyReturnInventory {
		return cutoverFamilyReturnInventory{commands: map[string]bool{"root": true}, heads: map[string]bool{"root": true}, partitions: map[string]bool{"root": true},
			graphs:   map[string]string{"root": "root", "child": "root", "second": "root"},
			receipts: map[string]string{"child": "root", "second": "root", "unpublished": "root"},
			locators: map[string]familyChildLocator{
				"child":       {Root: "root", Attempt: runFamilyAttempt{Parent: "root"}},
				"second":      {Root: "root", Attempt: runFamilyAttempt{Parent: "child"}},
				"unpublished": {Root: "root", Attempt: runFamilyAttempt{Parent: "root"}},
			}}
	}
	if err := newInventory().verifyCoordinates(); err != nil {
		t.Fatalf("rejected a complete family with an unpublished receipt: %v", err)
	}
	for _, scenario := range []struct {
		name   string
		mutate func(cutoverFamilyReturnInventory)
	}{
		{"orphan partition", func(i cutoverFamilyReturnInventory) { i.partitions["unknown"] = true }},
		{"missing dispatch", func(i cutoverFamilyReturnInventory) { delete(i.commands, "root") }},
		{"lost child locator", func(i cutoverFamilyReturnInventory) { delete(i.locators, "second") }},
		{"cycle", func(i cutoverFamilyReturnInventory) {
			i.locators["child"] = familyChildLocator{Root: "root", Attempt: runFamilyAttempt{Parent: "second"}}
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			i := newInventory()
			scenario.mutate(i)
			if err := i.verifyCoordinates(); !errors.Is(err, errCutoverFamilyReturnLineage) {
				t.Fatalf("expected incomplete lineage refusal, got %v", err)
			}
		})
	}
}
