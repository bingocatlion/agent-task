// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
)

func TestLinkRepositoryRecoversTheOriginalCanonicalBindingAfterCommitLoss(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	writer, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	peer, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
	t.Cleanup(func() { _ = faultDB.Close() })
	failed := *writer
	failed.db = faultDB
	input := RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/project.git", RequestID: "link-original"}
	if _, err := failed.LinkRepository(interrupted, owner, input); PublicFault(err).Code != "COMMIT_UNKNOWN" || interrupted.Err() == nil {
		t.Fatalf("expected an unknown commit recoverable by request ID, got %v", err)
	}
	bindings, err := peer.ListRepositories(ctx, owner, project)
	if err != nil || len(bindings) != 1 {
		t.Fatalf("committed binding count = %d (%v)", len(bindings), err)
	}
	input.Remote, input.OpenSpecRoot = "git@fixture.invalid:team/project.git", "openspec"
	if got, err := peer.LinkRepository(ctx, owner, input); err != nil || got != bindings[0] {
		t.Fatalf("equivalent checkout did not recover the original binding: %+v (%v)", got, err)
	}
	input.OpenSpecRoot = "alt/openspec"
	if _, err := peer.LinkRepository(ctx, owner, input); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("same request ID accepted a different OpenSpec root: %v", err)
	}
	if _, err := peer.LinkRepository(ctx, Actor{ID: "agent", Project: project, Scope: "write"}, input); PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("non-Owner could check the receipt: %v", err)
	}
	var receipts, events int
	err = peer.db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM command_receipts WHERE project=? AND kind='repository-link'),
		(SELECT count(*) FROM events WHERE project=? AND kind='repository_linked')`, project, project).Scan(&receipts, &events)
	if err != nil || receipts != 1 || events != 1 {
		t.Fatalf("expected one receipt and link event, got %d and %d (%v)", receipts, events, err)
	}
}

func TestLinkRepositoryReusesAnImportedBindingWithAnOlderID(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "hub.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	const project = "demo"
	if _, err := store.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO repository_bindings(id,project,remote,openspec_root)
		VALUES('repo-imported',?,'fixture.invalid/team/project','openspec')`, project); err != nil {
		t.Fatal(err)
	}
	input := RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/project.git", RequestID: "link-imported"}
	for range 2 {
		binding, err := store.LinkRepository(ctx, owner, input)
		if err != nil || binding.ID != "repo-imported" {
			t.Fatalf("link replaced the imported binding: %q (%v)", binding.ID, err)
		}
	}
	events, err := store.Events(ctx, owner, project, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range events.Items {
		if row.Kind == "repository_linked" {
			t.Fatal("returning an existing binding emitted a new link event")
		}
	}
}
