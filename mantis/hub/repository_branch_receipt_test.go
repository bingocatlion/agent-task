// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestBranchInventoryReplaysAfterLostCommitResponse uses two real SQLite connections.
func TestBranchInventoryReplaysAfterLostCommitResponse(t *testing.T) {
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
	peer, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	owner := Actor{ID: "owner", Owner: true}
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/project.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := RepositoryRef{Project: project, RepositoryID: repo.ID}
	version := int64(0)
	input := BranchObservation{RepositoryRef: ref, ExpectedVersion: &version, DefaultBranch: "main", RequestID: "refs-original",
		Branches: []RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}, {Name: "dev", Commit: strings.Repeat("b", 40)}}}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
	t.Cleanup(func() { _ = faultDB.Close() })
	failed := *writer
	failed.db = faultDB
	if _, err := failed.SyncRepositoryBranches(canceled, owner, input); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected a committed observation with a lost reply: %v", err)
	}
	first, err := peer.ListRepositoryBranches(ctx, owner, ref)
	if err != nil || first.Version != 1 {
		t.Fatalf("could not recover committed observation one: %+v %v", first, err)
	}
	newVersion := first.Version
	next := BranchObservation{RepositoryRef: ref, ExpectedVersion: &newVersion, DefaultBranch: "main", RequestID: "refs-next",
		Branches: []RepositoryBranch{{Name: "main", Commit: strings.Repeat("c", 40)}}}
	second, err := peer.SyncRepositoryBranches(ctx, owner, next)
	if err != nil || second.Version != 2 {
		t.Fatalf("could not publish newer observation: %+v %v", second, err)
	}
	input.Branches[0], input.Branches[1] = input.Branches[1], input.Branches[0]
	replay, err := peer.SyncRepositoryBranches(ctx, owner, input)
	if err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("peer did not recover the original version: %+v %v", replay, err)
	}
	input.Branches[0].Commit = strings.Repeat("d", 40)
	if _, err := peer.SyncRepositoryBranches(ctx, owner, input); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed refs did not conflict with the original request: %v", err)
	}
	current, err := peer.ListRepositoryBranches(ctx, owner, ref)
	if err != nil || !reflect.DeepEqual(current, second) {
		t.Fatalf("replay changed the current branch version: %+v %v", current, err)
	}
	events, err := peer.Events(ctx, owner, project, 0)
	if err != nil {
		t.Fatal(err)
	}
	observations := 0
	for _, event := range events.Items {
		if event.Kind == "repository_branches_observed" {
			observations++
		}
	}
	if observations != 2 {
		t.Fatalf("expected one event per committed observation, got %d", observations)
	}
}
