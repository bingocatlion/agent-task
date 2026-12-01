// SPDX-License-Identifier: GPL-3.0-only
package repo

import "testing"

func TestWorkflowCatalogReadsLegacyNullEdgesAsAnEmptyList(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const id = "single-node-legacy-workflow"
	row := workflowRow{
		ID:      id,
		Name:    "Legacy workflow",
		Payload: []byte(`{"id":"single-node-legacy-workflow","nodes":[{"id":"only-node","type":"script"}],"edges":null}`),
	}
	if err := store.DB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	workflow, ok := store.Workflow(id)
	if !ok || len(workflow.Nodes) != 1 || workflow.Edges == nil || len(workflow.Edges) != 0 {
		t.Fatalf("unexpected single-node workflow: %#v", workflow)
	}
	for _, entry := range store.Workflows() {
		if entry.ID == id {
			if entry.Edges == nil || len(entry.Edges) != 0 {
				t.Fatalf("catalog entry has unexpected edges: %#v", entry.Edges)
			}
			return
		}
	}
	t.Fatal("legacy workflow is missing from the catalog")
}
