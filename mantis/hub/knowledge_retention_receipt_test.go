// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage/graphblob"
	"mantis.local/mantis/hub/storage/sqlite"
)

type interruptedGraphRetention struct {
	graphblob.JournalStore
	removed string
}

func (s *interruptedGraphRetention) RemoveCandidate(ctx context.Context, repo string, candidate graphblob.Candidate) (bool, error) {
	removed, err := s.JournalStore.RemoveCandidate(ctx, repo, candidate)
	if err != nil || !removed {
		return removed, err
	}
	s.removed = candidate.ContentDigest()
	return removed, io.ErrUnexpectedEOF
}

func TestSQLiteKnowledgeRetention_ResumesOriginalBatchAfterObjectRemoval(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db := filepath.Join(t.TempDir(), "knowledge.sqlite")
	old := time.Now().UTC().Add(-72 * time.Hour)
	now := old
	open := func() *Store {
		t.Helper()
		store, err := Open(db, Options{Now: func() time.Time { return now }})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, peer := open(), open()
	check(writer.Init(ctx))
	const project = "demo"
	owner := Actor{ID: "owner", Owner: true}
	_, err := writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/demo/app.git"})
	check(err)
	file := MemoryFileRef{Project: project, Machine: "shared", LogicalPath: "AGENTS.md"}
	for _, body := range []string{"Oldest", "Older", "Current"} {
		_, err = writer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: body})
		check(err)
	}
	putObject := func(digest, body string) string {
		t.Helper()
		check(writer.graphBlobs.Put(ctx, repo.ID, digest, []byte(body)))
		path := filepath.Join(db+".graphs", repo.ID, digest+".json")
		check(os.Chtimes(path, old, old))
		return path
	}
	objectA, objectB, objectC := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	pathA := putObject(objectA, "discarded")
	pathB := putObject(objectB, "old graph")
	now = old.Add(72 * time.Hour)

	interrupted := &interruptedGraphRetention{JournalStore: writer.graphBlobs.(graphblob.JournalStore)}
	writer.graphBlobs = interrupted
	request := KnowledgeRetentionInput{Project: project, Apply: true, RequestID: "prune-original", Limit: 2,
		FileKeepVersions: 1, FileMaxAgeHours: 24, BlobMinAgeHours: 24}
	if _, err := writer.RetainKnowledge(ctx, owner, request); !errors.Is(err, io.ErrUnexpectedEOF) || interrupted.removed == "" {
		t.Fatalf("expected the first object to be removed before interruption, got %v", err)
	}

	// Publish a different file at the same locator, size and timestamp as the
	// second reserved object and add an unrelated object outside the batch.
	replacement := pathB
	if interrupted.removed == objectB {
		replacement = pathA
	}
	staging := replacement + ".fixture"
	check(os.WriteFile(staging, []byte("keep this"), 0o600))
	check(os.Chtimes(staging, old, old))
	check(os.Rename(staging, replacement))
	late := putObject(objectC, "not in original batch")
	changed := request
	changed.Limit = 1
	if _, err := peer.RetainKnowledge(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("different parameters resumed the pending batch: %v", err)
	}
	if _, err := sqlite.NewSchema(peer.db, nil).ChangeCutover(ctx, "freeze", "retention-interrupted", 1); err == nil {
		t.Fatal("cutover froze the database while a graph retention batch was pending")
	}
	snapshot := filepath.Join(t.TempDir(), "backup")
	if _, err := peer.Backup(ctx, snapshot); err == nil || !strings.Contains(err.Error(), "finish pending knowledge retention") {
		t.Fatalf("backup should reject a pending retention batch, got %v", err)
	}
	if _, err := os.Stat(snapshot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused backup published a bundle: %v", err)
	}
	_, err = peer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: "New current"})
	check(err)

	result, err := peer.RetainKnowledge(ctx, owner, request)
	check(err)
	if result.GraphObjects != 1 || result.FileVersions != 2 {
		t.Fatalf("resumed result did not account for the original batch: %+v", result)
	}
	for _, path := range []string{replacement, late} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("retention deleted a replacement or newly discovered object: %v", err)
		}
	}
	replay, err := peer.RetainKnowledge(ctx, owner, request)
	check(err)
	if replay != result {
		t.Fatalf("replay did not return the original final receipt: %+v", replay)
	}
	t.Run("settled receipt survives an unavailable maintenance lock", func(t *testing.T) {
		// given
		originalLock := peer.graphMaintenancePath
		peer.graphMaintenancePath = t.TempDir()
		t.Cleanup(func() { peer.graphMaintenancePath = originalLock })
		before, err := peer.Events(ctx, owner, project, 0)
		if err != nil {
			t.Fatal(err)
		}

		// when
		got, err := peer.RetainKnowledge(ctx, owner, request)

		// then
		if err != nil || got != result {
			t.Fatalf("settled SQLite receipt depended on the maintenance lock: %+v (%v)", got, err)
		}
		if _, err := peer.RetainKnowledge(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
			t.Fatalf("same request with a changed policy returned %v", err)
		}
		actor := Actor{ID: "worker", Project: project, Scope: "write"}
		if _, err := peer.RetainKnowledge(ctx, actor, request); PublicFault(err).Code != "FORBIDDEN" {
			t.Fatalf("a non-Owner could read the receipt: %v", err)
		}
		newRequest := request
		newRequest.RequestID = "needs-maintenance-lock"
		if _, err := peer.RetainKnowledge(ctx, owner, newRequest); err == nil {
			t.Fatal("a new cleanup ran without the maintenance lock")
		}
		after, err := peer.Events(ctx, owner, project, before.Next)
		if err != nil || after.Next != before.Next || len(after.Items) != 0 {
			t.Fatalf("replay or a rejected request changed the event stream: %+v (%v)", after, err)
		}
	})
	file.Version = 3
	current, err := peer.GetMemoryFile(ctx, owner, file)
	check(err)
	if current.Body != "Current" {
		t.Fatalf("retention did not preserve current file: %+v", current)
	}
	events, err := peer.Events(ctx, owner, project, 0)
	check(err)
	applied := 0
	for _, event := range events.Items {
		if event.Kind == "knowledge_retention_applied" {
			applied++
		}
	}
	if applied != 1 {
		t.Fatalf("expected one successful retention event, got %d", applied)
	}
	_, err = peer.Backup(ctx, snapshot)
	check(err)
}
