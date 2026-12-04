// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/codeindex"
)

func TestSQLiteRepositoryViews_UseCommittedRefPolicyDuringAnotherWrite(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db := filepath.Join(t.TempDir(), "repositories.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(db, Options{})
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
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/demo/app.git"})
	check(err)
	ref := RepositoryRef{Project: project, RepositoryID: repo.ID}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Release reader", Scope: "read"})
	check(err)
	actor, err := reader.Authenticate(ctx, issued.Token, "")
	check(err)
	zero := int64(0)
	main := RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	dev := RepositoryBranch{Name: "dev", Commit: strings.Repeat("b", 40)}
	_, err = writer.SyncRepositoryBranches(ctx, owner, BranchObservation{
		RepositoryRef: ref, ExpectedVersion: &zero, DefaultBranch: main.Name, Branches: []RepositoryBranch{main, dev},
	})
	check(err)
	_, err = writer.ReplaceRepositoryRefAccess(ctx, owner, RefAccessInput{
		RepositoryRef: ref, ExpectedVersion: &zero, Mode: "restricted", Grants: map[string][]string{actor.ID: {dev.Name}},
	})
	check(err)
	var mainArtifact []byte
	for _, branch := range []RepositoryBranch{main, dev} {
		profile := codeindex.Profile{IndexerVersion: "codegraph-fixture", IndexConfigSHA256: strings.Repeat("c", 64)}
		build, err := writer.PrepareGraphBuild(ctx, owner, GraphBuildInput{RepositoryRef: ref, Branch: branch.Name, Profile: profile})
		check(err)
		body, err := json.Marshal(codeindex.Artifact{
			Commit: branch.Commit, Profile: profile,
			Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
			Nodes:    []codeindex.Node{{ID: "build", Name: "build_" + branch.Name, Kind: "function", Path: "build.go", Line: 1}},
			Edges:    []codeindex.Edge{},
		})
		check(err)
		if branch == main {
			mainArtifact = body
		}
		_, err = writer.PublishRepositoryGraph(ctx, owner, ref, build.ID, GraphArtifactInput{ContentSHA256: graphByteDigest(body), Artifact: body})
		check(err)
	}

	pending, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = pending.Rollback() }()
	_, err = pending.ExecContext(ctx, "UPDATE repository_ref_grants SET branch=? WHERE repository_id=? AND agent_id=? AND branch=?", main.Name, repo.ID, actor.ID, dev.Name)
	check(err)

	assertViews := func(ctx context.Context, visible RepositoryBranch, defaultBranch string) {
		t.Helper()
		list, err := reader.ListRepositoryBranches(ctx, actor, ref)
		if err != nil || list.DefaultBranch != defaultBranch || !slices.Equal(list.Branches, []RepositoryBranch{visible}) {
			t.Fatalf("branch inventory must reflect the last committed grant: %+v, %v", list, err)
		}
		policy, err := reader.RepositoryRefAccess(ctx, owner, ref)
		if err != nil || !slices.Equal(policy.Grants[actor.ID], []string{visible.Name}) {
			t.Fatalf("Owner policy view must reflect the last committed grant: %+v, %v", policy, err)
		}
		status, err := reader.RepositoryGraphStatus(ctx, actor, GraphStatusInput{RepositoryRef: ref, Branch: visible.Name})
		if err != nil || status.RemoteHead != visible.Commit || status.State != "ready" {
			t.Fatalf("graph status must use the same grant and branch inventory: %+v, %v", status, err)
		}
		query, err := reader.QueryRepositoryGraph(ctx, actor, GraphQueryInput{RepositoryRef: ref, Scope: "branch", Branch: visible.Name, Symbol: "build"})
		if err != nil || query.Status.RemoteHead != visible.Commit || len(query.Nodes) != 1 || query.Nodes[0].Name != "build_"+visible.Name {
			t.Fatalf("graph query must use the same grant and branch inventory: %+v, %v", query, err)
		}
	}
	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	assertViews(readCtx, dev, "")
	_, err = reader.RepositoryGraphStatus(readCtx, actor, GraphStatusInput{RepositoryRef: ref})
	if PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("uncommitted grant exposed the default graph: %v", err)
	}

	check(pending.Commit())
	assertViews(ctx, main, main.Name)
	_, err = reader.QueryRepositoryGraph(ctx, actor, GraphQueryInput{RepositoryRef: ref, Scope: "branch", Branch: dev.Name, Symbol: "build"})
	if PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("revoked development ref remained accessible: %v", err)
	}

	t.Run("in-flight graph read survives object replacement and retention", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		digest := graphByteDigest(mainArtifact)
		old, err := graphObjectFor(ctx, writer.db, repo.ID, digest)
		check(err)
		outdated := time.Now().Add(-72 * time.Hour)
		oldFile := filepath.Join(db+".graphs", repo.ID, old.digest+".json")
		check(os.Chtimes(oldFile, outdated, outdated))

		paused := pausedBackupBlobStore{Store: reader.graphBlobs, opened: make(chan struct{}), resume: make(chan struct{})}
		reader.graphBlobs = paused
		queried := make(chan error, 1)
		go func() {
			result, err := reader.QueryRepositoryGraph(ctx, actor, GraphQueryInput{RepositoryRef: ref, Scope: "default", Symbol: "build"})
			if err == nil && (len(result.Nodes) != 1 || result.Nodes[0].Name != "build_main") {
				err = fault("TEST", "the selected graph symbol was missing")
			}
			queried <- err
		}()
		select {
		case <-paused.opened:
		case err := <-queried:
			t.Fatalf("query finished before reading the graph object: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		_, err = inTx(ctx, writer.db, func(tx *sql.Tx) (struct{}, error) {
			keys, err := writer.readContentProtection(ctx, tx)
			if err != nil {
				return struct{}{}, err
			}
			return struct{}{}, writer.writeGraphObject(ctx, tx, keys, ref, digest, mainArtifact, false)
		})
		check(err)

		type cleanupResult struct {
			report KnowledgeRetentionReport
			err    error
		}
		cleaned := make(chan cleanupResult, 1)
		go func() {
			report, err := writer.RetainKnowledge(ctx, owner, KnowledgeRetentionInput{
				Project: project, Apply: true, RequestID: "replace-graph-object", BlobMinAgeHours: 24,
			})
			cleaned <- cleanupResult{report, err}
		}()
		select {
		case result := <-cleaned:
			close(paused.resume)
			t.Fatalf("retention passed a graph read in progress: %+v, %v; query %v", result.report, result.err, <-queried)
		case <-time.After(250 * time.Millisecond):
			close(paused.resume)
		}
		check(<-queried)
		result := <-cleaned
		if result.err != nil || result.report.GraphObjects != 1 {
			t.Fatalf("retention did not collect exactly the replaced object: %+v, %v", result.report, result.err)
		}
		if _, err := os.Stat(oldFile); !os.IsNotExist(err) {
			t.Fatalf("replaced object remains after retention: %v", err)
		}
	})
}
