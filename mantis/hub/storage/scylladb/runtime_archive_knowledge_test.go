// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

type archiveKnowledgeFixture struct {
	key, neighbor storage.ProjectKey
	file, removed storage.MemoryFileRef
	document      storage.RuntimeDocumentDraft
	documentMeta  storage.DocumentMeta
	memory        storage.RuntimeMemoryWrite
	deletion      storage.RuntimeMemoryDelete
	deleted       storage.MemoryDeletion
	offline       storage.RuntimeMemoryFileSync
	pending       storage.MemoryFileSyncResult
	decision      storage.RuntimeMemoryFileResolution
	resolved      storage.MemoryFileSyncResult
	retention     storage.RuntimeKnowledgeRetention
	observer      string
}

func seedArchiveKnowledge(t *testing.T, source *TenantStore) archiveKnowledgeFixture {
	t.Helper()
	ctx := t.Context()
	var f archiveKnowledgeFixture
	f.key, f.neighbor = setupRuntimeFixture(t, source)
	f.observer = "read-only-archive-fixture-credential"
	if _, _, err := source.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: f.key, OwnerCredential: testOwnerBearer,
		Credential: f.observer, ID: "observer", Name: "Observer", Scope: "read"}); err != nil {
		t.Fatal(err)
	}
	tasks, err := source.CreateRuntimeTasks(ctx, taskBatch(f.key, testOwnerBearer, "knowledge-task"))
	if err != nil || len(tasks) != 1 {
		t.Fatalf("source task = %+v, %v", tasks, err)
	}
	scope := storage.DocumentScope{Project: f.key.Project, TaskID: tasks[0].ID}
	f.document = storage.RuntimeDocumentDraft{DocumentRef: storage.DocumentRef{DocumentScope: scope, Name: "manual"},
		MediaType: "text/plain", Content: []byte("Original task instructions"), RequestID: "original-manual"}
	f.documentMeta, err = source.PutRuntimeDocument(ctx, f.key, testOwnerBearer, f.document)
	if err != nil {
		t.Fatal(err)
	}
	next := f.document
	next.Content, next.RequestID = []byte("Current task instructions"), "next-manual"
	if _, err := source.PutRuntimeDocument(ctx, f.key, testOwnerBearer, next); err != nil {
		t.Fatal(err)
	}
	f.memory = storage.RuntimeMemoryWrite{MemoryRef: storage.MemoryRef{Project: f.key.Project, Scope: "project", Key: "reference"},
		Body: "Earlier project knowledge", RequestID: "write-reference"}
	if _, err := source.PutRuntimeMemory(ctx, f.key, testAgentBearer, f.memory); err != nil {
		t.Fatal(err)
	}
	nextMemory := f.memory
	nextMemory.Body, nextMemory.RequestID = "Searchable project knowledge", "update-reference"
	if _, err := source.PutRuntimeMemory(ctx, f.key, testAgentBearer, nextMemory); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []storage.MemoryRef{
		{Project: f.key.Project, Scope: "agent", Owner: "agent", Key: "private"},
		{Project: f.key.Project, Scope: "task", TaskID: tasks[0].ID, Key: "handoff"},
	} {
		if _, err := source.PutRuntimeMemory(ctx, f.key, testOwnerBearer, storage.RuntimeMemoryWrite{
			MemoryRef: ref, Body: "Protected knowledge scope",
		}); err != nil {
			t.Fatal(err)
		}
	}
	f.file = storage.MemoryFileRef{Project: f.key.Project, Machine: "peer", LogicalPath: "AGENTS.md"}
	for version := 1; version <= 4; version++ {
		expected := version - 1
		if _, err := source.PutRuntimeMemory(ctx, f.key, testOwnerBearer, storage.RuntimeMemoryWrite{MemoryRef: f.file.Address(),
			Body: fmt.Sprintf("Workspace revision %d", version), ExpectedVersion: &expected}); err != nil {
			t.Fatal(err)
		}
	}
	pin := f.file
	pin.Version = 2
	if err := source.PinRuntimeMemoryFile(ctx, f.key, testOwnerBearer, pin, true); err != nil {
		t.Fatal(err)
	}
	ageMemoryFileRevisions(t, source, f.key, f.file)
	if result, err := source.RetainRuntimeMemoryFiles(ctx, f.key, testOwnerBearer, storage.MemoryFileRetentionInput{
		Project: f.key.Project, FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 1, Apply: true,
	}); err != nil || result.FileVersions != 1 {
		t.Fatalf("prune original offline base = %+v, %v", result, err)
	}
	f.offline = storage.RuntimeMemoryFileSync{MemoryFileRef: f.file, ExpectedVersion: 1,
		Body: "First offline candidate", RequestID: "pending-offline", Fingerprint: strings.Repeat("1", 64)}
	f.pending, err = source.SyncRuntimeMemoryFile(ctx, f.key, testOwnerBearer, f.offline)
	if err != nil || f.pending.State != "conflict" {
		t.Fatalf("pending candidate = %+v, %v", f.pending, err)
	}
	second := f.offline
	second.ExpectedVersion, second.Body, second.RequestID = 2, "Second offline candidate", "merged-offline"
	conflict, err := source.SyncRuntimeMemoryFile(ctx, f.key, testOwnerBearer, second)
	if err != nil || conflict.State != "conflict" {
		t.Fatalf("resolved candidate setup = %+v, %v", conflict, err)
	}
	f.decision = storage.RuntimeMemoryFileResolution{ConflictID: conflict.ConflictID, ExpectedVersion: 4, Resolution: "merged",
		Body: "Reviewed workspace merge", RequestID: "merge-offline", Fingerprint: strings.Repeat("2", 64)}
	f.resolved, err = source.ResolveRuntimeMemoryFileConflict(ctx, f.key, testOwnerBearer, f.decision)
	if err != nil || f.resolved.Head.Version != 5 {
		t.Fatalf("resolve candidate = %+v, %v", f.resolved, err)
	}
	f.removed = storage.MemoryFileRef{Project: f.key.Project, Machine: "peer", LogicalPath: "CLAUDE.md"}
	if _, err := source.PutRuntimeMemory(ctx, f.key, testOwnerBearer, storage.RuntimeMemoryWrite{MemoryRef: f.removed.Address()}); err != nil {
		t.Fatal(err)
	}
	f.deletion = storage.RuntimeMemoryDelete{MemoryRef: f.removed.Address(), ExpectedVersion: 1,
		RequestID: "retire-file", InputSHA256: strings.Repeat("3", 64)}
	f.deleted, err = source.DeleteRuntimeMemory(ctx, f.key, testOwnerBearer, f.deletion)
	if err != nil {
		t.Fatal(err)
	}
	f.retention = storage.RuntimeKnowledgeRetention{MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
		Project: f.key.Project, FileKeepVersions: 50, FileMaxAgeHours: 1, Limit: 1, Apply: true},
		BlobMinAgeHours: 1, RequestID: "knowledge-previewed"}
	if _, err := source.RetainRuntimeKnowledge(ctx, f.key, testOwnerBearer, f.retention); err != nil {
		t.Fatal(err)
	}
	return f
}

func archiveTargetContentKey(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "target-keys.json")
	if err := os.WriteFile(path, []byte(`{"active":"target","keys":{"target":"YmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmI="}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestScyllaArchiveKnowledgeRequiresCorrectSourceKey(t *testing.T) {
	_, keys := testGraphStorage(t)
	store := &TenantStore{db: newProtectionTestBackend(), contentKeys: keys}
	f := seedArchiveKnowledge(t, store)
	ctx := t.Context()
	view, err := store.Read(ctx, f.key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	unmapped, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || unmapped.Unmapped["document"] != 2 || unmapped.OpenDocuments != nil || len(unmapped.MemoryTables) != 0 {
		t.Fatalf("without original key = %+v, %v", unmapped.Unmapped, err)
	}
	wrong, err := storage.LoadContentKeys(archiveTargetContentKey(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchiveWithContentKeys(ctx, archive, wrong); err == nil || errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("wrong source key did not fail authentication: %v", err)
	}
	mapped, err := ProjectRuntimeArchiveWithContentKeys(ctx, archive, keys)
	if err != nil || len(mapped.Unmapped) != 0 || mapped.Knowledge != (storage.RuntimeArchiveKnowledgeCounts{
		Documents: 2, MemoryVersions: 9, Tombstones: 1, FileConflicts: 2, FilePins: 1, Receipts: 9,
	}) {
		t.Fatalf("with original key = %+v, unmapped %+v, error %v", mapped.Knowledge, mapped.Unmapped, err)
	}
}
