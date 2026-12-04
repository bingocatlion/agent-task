// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
)

func TestGraphPublication_ReplaysOriginalResultAfterCurrentGraphChanges(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "graph.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	}
	writer, peer := open(), open()
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: "demo", Remote: "https://fixture.invalid/team/graph.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := RepositoryRef{Project: repo.Project, RepositoryID: repo.ID}
	profile := codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("a", 64)}
	upload := func(commit, symbol, request string) GraphArtifactInput {
		t.Helper()
		graph := codeindex.Artifact{Commit: commit, Profile: profile,
			Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
			Nodes:    []codeindex.Node{{ID: "entry", Name: symbol, Kind: "function", Path: "graph.go", Line: 1}},
			Edges:    []codeindex.Edge{}}
		raw, err := json.Marshal(graph)
		if err != nil {
			t.Fatal(err)
		}
		return GraphArtifactInput{ContentSHA256: graphByteDigest(raw), Artifact: raw, RequestID: request}
	}
	prepare := func(version int64, commit string) GraphBuild {
		t.Helper()
		if _, err := peer.SyncRepositoryBranches(ctx, owner, BranchObservation{RepositoryRef: ref, ExpectedVersion: &version,
			DefaultBranch: "main", Branches: []RepositoryBranch{{Name: "main", Commit: commit}}}); err != nil {
			t.Fatal(err)
		}
		build, err := peer.PrepareGraphBuild(ctx, owner, GraphBuildInput{RepositoryRef: ref, Profile: profile})
		if err != nil {
			t.Fatal(err)
		}
		return build
	}
	first := prepare(0, strings.Repeat("b", 40))
	proof := upload(first.Commit, "OriginalEntry", "publish-original")
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
	t.Cleanup(func() {
		if err := faultDB.Close(); err != nil {
			t.Error(err)
		}
	})
	disconnected := *writer
	disconnected.db = faultDB
	if _, err := disconnected.PublishRepositoryGraph(canceled, owner, ref, first.ID, proof); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected the graph commit with a lost reply: %v", err)
	}
	status := GraphStatusInput{RepositoryRef: ref}
	old, err := peer.RepositoryGraphStatus(ctx, owner, status)
	if err != nil || old.Snapshot == nil || old.Snapshot.Commit != first.Commit || old.Snapshot.ContentSHA256 != proof.ContentSHA256 {
		t.Fatalf("the original graph was not published: %+v %v", old, err)
	}
	next := prepare(1, strings.Repeat("c", 40))
	newest, err := peer.PublishRepositoryGraph(ctx, owner, ref, next.ID, upload(next.Commit, "NewEntry", "publish-next"))
	if err != nil || !newest.Current {
		t.Fatalf("publish newer default-branch graph: %+v %v", newest, err)
	}
	replayed, err := peer.PublishRepositoryGraph(ctx, owner, ref, first.ID, proof)
	if err != nil || !replayed.Current || !reflect.DeepEqual(replayed.Snapshot, *old.Snapshot) {
		t.Fatalf("original publication was not replayed: %+v %v", replayed, err)
	}
	changed := upload(first.Commit, "ChangedEntry", proof.RequestID)
	if _, err := peer.PublishRepositoryGraph(ctx, owner, ref, first.ID, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("different content did not conflict with the request: %v", err)
	}
	if _, err := peer.PublishRepositoryGraph(ctx, owner, ref, next.ID, upload(next.Commit, "NewEntry", proof.RequestID)); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("request ID was not bound to the original build: %v", err)
	}
	current, err := peer.RepositoryGraphStatus(ctx, owner, status)
	if err != nil || current.Snapshot == nil || current.Snapshot.ID != newest.Snapshot.ID {
		t.Fatalf("replay reverted the current graph: %+v %v", current, err)
	}
	events, err := peer.Events(ctx, owner, ref.Project, 0)
	if err != nil {
		t.Fatal(err)
	}
	published := 0
	for _, item := range events.Items {
		if item.Kind == "repository_graph_published" {
			published++
		}
	}
	if published != 2 {
		t.Fatalf("expected 2 project publication events, got %d", published)
	}
}
