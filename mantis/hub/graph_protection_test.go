// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage/graphblob"
)

type interruptedGraphCleanup struct {
	graphblob.Store
	err error
}

func (s interruptedGraphCleanup) Remove(ctx context.Context, repo, digest string) error {
	if err := s.Store.Remove(ctx, repo, digest); err != nil {
		return err
	}
	return s.err
}

func TestProtectedGraphBlob_UpgradesAndRestoresPublishedArtifact(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db := filepath.Join(dir, "hub.sqlite")
	store, err := Open(db, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.applyMigrations(ctx, scripts[:33]); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	bound, err := store.LinkRepository(ctx, owner, RepositoryInput{Project: "demo", Remote: "https://fixture.example/demo/repo.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := RepositoryRef{Project: bound.Project, RepositoryID: bound.ID}
	commit := strings.Repeat("a", 40)
	zero := int64(0)
	if _, err := store.SyncRepositoryBranches(ctx, owner, BranchObservation{RepositoryRef: ref, ExpectedVersion: &zero,
		DefaultBranch: "main", Branches: []RepositoryBranch{{Name: "main", Commit: commit}}}); err != nil {
		t.Fatal(err)
	}
	profile := codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("b", 64)}
	build, err := store.PrepareGraphBuild(ctx, owner, GraphBuildInput{RepositoryRef: ref, Profile: profile})
	if err != nil {
		t.Fatal(err)
	}
	const symbol = "LegacyGraphUniqueSymbol"
	graph := codeindex.Artifact{Commit: commit, Profile: profile,
		Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
		Nodes:    []codeindex.Node{{ID: "unique", Name: symbol, Kind: "function", Path: "source.go", Line: 1}},
		Edges:    []codeindex.Edge{}}
	raw, err := json.Marshal(graph)
	if err != nil {
		t.Fatal(err)
	}
	input := GraphArtifactInput{ContentSHA256: hash(string(raw)), Artifact: raw}
	if err := store.graphBlobs.Put(ctx, ref.RepositoryID, input.ContentSHA256, raw); err != nil {
		t.Fatal(err)
	}
	legacy, err := inTx(ctx, store.db, func(tx *sql.Tx) (GraphPublication, error) {
		return commitGraphArtifact(ctx, tx, ref, build.ID, input, graph.Coverage, 1000)
	})
	if err != nil {
		t.Fatal(err)
	}
	fixtureError := errors.New("interrupted after removing the verified plaintext copy")
	storage := store.graphBlobs
	store.graphBlobs = interruptedGraphCleanup{Store: storage, err: fixtureError}
	if _, err := store.Migrate(ctx); !errors.Is(err, fixtureError) {
		t.Fatalf("migration did not report an interrupted cleanup: %v", err)
	}
	if err := store.Ready(ctx); err == nil {
		t.Fatal("the Hub reported ready before completing legacy cleanup")
	}
	store.graphBlobs = storage
	if _, err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	oldPath := filepath.Join(db+".graphs", ref.RepositoryID, input.ContentSHA256+".json")
	if _, err := os.Stat(oldPath); !errors.Is(err, os.ErrNotExist) {
		t.Error("verified legacy plaintext graph remains in live blob storage")
	}
	backup := filepath.Join(dir, "snapshot")
	manifest, err := store.Backup(ctx, backup)
	if err != nil || len(manifest.Files) != 2 {
		t.Fatalf("backup did not include the graph object: %v", err)
	}
	object := manifest.Files[1]
	sealed, err := os.ReadFile(filepath.Join(backup, filepath.FromSlash(object.Path)))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, []byte(symbol)) || hash(string(sealed)) != object.SHA256 || object.SHA256 == input.ContentSHA256 {
		t.Error("graph backup retained plaintext or has incorrect physical identity")
	}
	restored := filepath.Join(dir, "restored")
	if _, err := RestoreSQLiteBundle(ctx, backup, restored); err != nil {
		t.Fatal(err)
	}
	target, err := Open(filepath.Join(restored, snapshotDatabase), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := target.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := target.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	query := GraphQueryInput{RepositoryRef: ref, Scope: "default", Symbol: symbol}
	loaded, err := target.QueryRepositoryGraph(ctx, owner, query)
	if err != nil || len(loaded.Nodes) != 1 || loaded.Status.Snapshot == nil || loaded.Status.Snapshot.ID != legacy.Snapshot.ID ||
		loaded.Status.Snapshot.ContentSHA256 != input.ContentSHA256 || loaded.Nodes[0].Name != symbol {
		t.Fatalf("restored encrypted graph lost the original snapshot or symbol: %v", err)
	}
	if err := os.Remove(filepath.Join(restored, filepath.FromSlash(object.Path))); err != nil {
		t.Fatal(err)
	}
	if _, err := target.QueryRepositoryGraph(ctx, owner, query); err == nil {
		t.Fatal("query accepted a missing graph object")
	}
	repaired, err := target.PublishRepositoryGraph(ctx, owner, ref, build.ID, input)
	if err != nil || repaired.Snapshot.ID != legacy.Snapshot.ID {
		t.Fatalf("republishing verified bytes should repair the stored graph without changing its snapshot ID: %v", err)
	}
	if loaded, err := target.QueryRepositoryGraph(ctx, owner, query); err != nil || len(loaded.Nodes) != 1 {
		t.Fatalf("repaired graph is not queryable: %v", err)
	}
}
