// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import "testing"

func TestArchivedLegacyFilePinWritesUnknownProvenanceAsNull(t *testing.T) {
	project := projectID{Tenant: "tenant", Project: "project"}
	id := memoryRevisionID{Memory: memoryID{Project: project, Scope: "file", Key: "fixture/AGENTS.md"}, Version: 1}
	pin := archivedMemoryFilePin{ID: id}
	rows := mongoArchiveRows{tenant: project.Tenant, memoryFilePins: map[memoryRevisionID]archivedMemoryFilePin{id: pin},
		memoryRevisions: map[memoryRevisionID]memoryRevision{id: {ID: id}}}
	var image RuntimeArchive
	if err := rows.projectMemoryFiles(t.Context(), &image); err != nil {
		t.Fatal(err)
	}
	tables := image.memoryFileTables(nil)
	if len(tables) != 1 {
		t.Fatalf("archive returned %d pin tables, want 1", len(tables))
	}
	stream, err := tables[0].Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stream.Close(); err != nil {
			t.Error(err)
		}
	})
	if !stream.Next() {
		t.Fatalf("missing archived pin: %v", stream.Err())
	}
	values, err := stream.Values()
	if err != nil || len(values) != 6 || values[0] != project.Tenant || values[1] != project.Project ||
		values[2] != id.Memory.Key || values[3] != id.Version || values[4] != nil || values[5] != nil {
		t.Fatalf("archived pin did not preserve its revision with unknown provenance: %v, %v", values, err)
	}
}
