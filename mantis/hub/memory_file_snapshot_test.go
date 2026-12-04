// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestSQLiteWorkspaceFileViews_KeepCommittedConflictDuringPeerResolution(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "workspace.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, reader := open(), open()
	check(writer.Init(ctx))
	_, err := reader.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)

	const project = "demo"
	owner := Actor{ID: "owner", Owner: true}
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	file := MemoryFileRef{Project: project, Machine: "shared", LogicalPath: "AGENTS.md"}
	for _, body := range []string{"Base rules", "Published rules"} {
		_, err = writer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: body})
		check(err)
	}
	base := 1
	staged, err := writer.SyncMemoryFile(ctx, owner, MemoryFileSyncInput{
		MemoryFileInput: MemoryFileInput{MemoryFileRef: file, Content: "Offline rules", ExpectedVersion: &base},
		RequestID:       "offline-rules",
	})
	check(err)
	if staged.State != "conflict" || staged.ConflictID == "" || staged.Head.Version != 2 {
		t.Fatalf("expected a conflict against version 2, got %+v", staged)
	}
	ref := MemoryFileConflictRef{Project: project, ConflictID: staged.ConflictID}
	pending, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = pending.Rollback() }()
	decision, err := writer.resolveMemoryFileInTx(ctx, pending, owner, MemoryFileResolutionInput{
		MemoryFileConflictRef: ref, ExpectedVersion: 2, Resolution: "incoming", RequestID: "accept-offline-rules",
	}, writer.now().UnixMilli())
	check(err)
	if decision.Head.Version != 3 {
		t.Fatalf("pending decision did not produce version 3: %+v", decision)
	}
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	list := MemoryFileConflictsQuery{Project: project, Machine: file.Machine}
	head, err := reader.GetMemoryFileHead(readCtx, owner, file)
	if err != nil || head != staged.Head {
		t.Fatalf("read committed workspace head while the writer holds the lock: %+v, %v", head, err)
	}
	page, err := reader.ListMemoryFileConflicts(readCtx, owner, list)
	if err != nil || len(page.Items) != 1 || page.Items[0].ConflictID != ref.ConflictID {
		t.Fatalf("read original unresolved conflict while another Hub decides: %+v, %v", page, err)
	}
	conflict, err := reader.GetMemoryFileConflict(readCtx, owner, ref)
	if err != nil || conflict.Resolution != "" || conflict.Base == nil || conflict.Base.Body != "Base rules" ||
		conflict.Current == nil || conflict.Current.Body != "Published rules" || conflict.Incoming != "Offline rules" {
		t.Fatalf("read the original review inputs from one committed snapshot: %+v, %v", conflict, err)
	}
	preview, err := reader.RetainMemoryFiles(readCtx, owner, MemoryFileRetentionInput{Project: project, FileKeepVersions: 1})
	if err != nil || preview.Applied || preview.FileVersions != 0 {
		t.Fatalf("preview file retention without claiming the writer slot: %+v, %v", preview, err)
	}
	knowledge, err := reader.RetainKnowledge(readCtx, owner, KnowledgeRetentionInput{Project: project, FileKeepVersions: 1})
	if err != nil || knowledge.Applied || knowledge.FileVersions != 0 || knowledge.GraphObjects != 0 {
		t.Fatalf("preview knowledge retention without claiming the writer slot: %+v, %v", knowledge, err)
	}

	check(pending.Commit())
	page, err = reader.ListMemoryFileConflicts(ctx, owner, list)
	if err != nil || len(page.Items) != 0 {
		t.Fatalf("resolved conflict stayed in the unresolved list: %+v, %v", page, err)
	}
	head, err = reader.GetMemoryFileHead(ctx, owner, file)
	if err != nil || head != decision.Head {
		t.Fatalf("committed resolution did not publish the new head: %+v, %v", head, err)
	}
}

func TestSQLiteWorkspaceRetention_RollsBackWhenASelectedVersionIsNotDeleted(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db := filepath.Join(t.TempDir(), "retention.sqlite")
	now := time.Now().UTC().Add(-48 * time.Hour)
	writer, err := Open(db, Options{Now: func() time.Time { return now }})
	check(err)
	t.Cleanup(func() { check(writer.Close()) })
	reader, err := Open(db, Options{})
	check(err)
	t.Cleanup(func() { check(reader.Close()) })
	check(writer.Init(ctx))
	owner := Actor{ID: "owner", Owner: true}
	const project = "demo"
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	ref := MemoryFileRef{Project: project, Machine: "shared", LogicalPath: "AGENTS.md"}
	for _, body := range []string{"First", "Second", "Third"} {
		_, err = writer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: ref, Content: body})
		check(err)
	}
	now = now.Add(48 * time.Hour)
	policy := MemoryFileRetentionInput{Project: project, Apply: true, FileKeepVersions: 1, FileMaxAgeHours: 24}
	_, err = writer.db.ExecContext(ctx, `CREATE TRIGGER fixture_ignore_prune BEFORE DELETE ON memories
		WHEN OLD.scope='file' AND OLD.version=2 BEGIN SELECT RAISE(IGNORE); END`)
	check(err)
	if report, err := writer.RetainMemoryFiles(ctx, owner, policy); err == nil {
		t.Fatalf("retention reported success despite a skipped delete: %+v", report)
	}
	for version := 1; version <= 3; version++ {
		ref.Version = version
		if _, err := reader.GetMemoryFile(ctx, owner, ref); err != nil {
			t.Fatalf("version %d was lost on a partial delete: %v", version, err)
		}
	}
	events, err := reader.Events(ctx, owner, project, 0)
	check(err)
	for _, event := range events.Items {
		if event.Kind == "knowledge_retention_applied" {
			t.Fatal("failed retention emitted a success event")
		}
	}

	_, err = writer.db.ExecContext(ctx, "DROP TRIGGER fixture_ignore_prune")
	check(err)
	report, err := reader.RetainMemoryFiles(ctx, owner, policy)
	check(err)
	if report.FileVersions != 2 {
		t.Fatalf("retry should remove both eligible versions: %+v", report)
	}
	ref.Version = 3
	if current, err := reader.GetMemoryFile(ctx, owner, ref); err != nil || current.Body != "Third" {
		t.Fatalf("retention did not preserve the current revision: %+v, %v", current, err)
	}
}
