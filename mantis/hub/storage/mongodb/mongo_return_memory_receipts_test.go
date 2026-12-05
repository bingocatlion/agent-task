// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoReturnKeepsReceiptForPrunedWorkspaceBackup(t *testing.T) {
	project := projectID{Tenant: "tenant", Project: "project"}
	file := memoryKey(project, storage.MemoryRef{Project: project.Project, Scope: "file", Key: "machine/AGENTS.md"})
	key := projectCommandReceiptID(project, storage.CommandKey{Project: project.Project, Principal: "@owner",
		Kind: storage.MemoryWriteKind, RequestID: "file-backup"})
	created := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	body, err := json.Marshal(map[string]any{"version": 1, "author": "owner", "created_at": created, "file_key": file.Key})
	if err != nil {
		t.Fatal(err)
	}
	receipt := storage.Receipt{Fingerprint: strings.Repeat("a", 64), Body: body}
	rows, err := newMongoReturnMemoryRows(project.Tenant, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows.projects[project] = true
	rows.writeEvidence.add(memoryRevisionID{Memory: file, Version: 2}, "owner", created.Add(time.Hour))
	if !matchesMongoReturnMemoryReceipt(key, receipt, &rows) {
		t.Fatal("the write receipt for the pruned revision must survive when its exact file has a later head")
	}
	rows.writeEvidence.add(memoryRevisionID{Memory: file, Version: 1}, "owner", created.Add(time.Second))
	if matchesMongoReturnMemoryReceipt(key, receipt, &rows) {
		t.Fatal("a newer head cannot excuse invalid metadata for a revision that still exists")
	}
	rows.writeEvidence = newMemoryWriteArchiveEvidence()
	other := file
	other.Key = "another/AGENTS.md"
	rows.writeEvidence.add(memoryRevisionID{Memory: other, Version: 2}, "owner", created.Add(time.Hour))
	if matchesMongoReturnMemoryReceipt(key, receipt, &rows) {
		t.Fatal("an unrelated file cannot prove the old revision was pruned")
	}
}
