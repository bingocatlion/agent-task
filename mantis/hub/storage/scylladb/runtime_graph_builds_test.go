// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func TestScyllaGraphBuildPinsObservedCommitAndFencesRetiredTargets(t *testing.T) {
	db, store, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	ref := linkTestRepository(t, store, key)
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	dev := storage.RepositoryBranch{Name: "feature/new", Commit: strings.Repeat("b", 40)}
	in := graphTestInput(ref)
	_, err := store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	assertRuntimeFault(t, err, "NOT_FOUND")
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, main.Name, []storage.RepositoryBranch{dev, main}); err != nil {
		t.Fatal(err)
	}
	in.ExpectedCommit = main.Commit
	_, err = store.PrepareRuntimeGraph(ctx, ref, testAgentBearer, in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	first, err := store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	if err != nil || first.ID == "" || first.Branch != main.Name || first.Commit != main.Commit || first.Profile != in.Profile ||
		first.ExpectedCommit != "" || first.State != "building" || first.RepositoryRef != in.RepositoryRef {
		t.Fatalf("prepare did not pin the selected default commit: %+v, %v", first, err)
	}
	again, err := peer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	if err != nil || again != first {
		t.Fatalf("equivalent build duplicated the target: %+v, %v", again, err)
	}
	_, err = peer.ReadRuntimeGraphBuild(ctx, ref, testAgentBearer, first.ID)
	assertRuntimeFault(t, err, "FORBIDDEN")
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 1, dev.Name, []storage.RepositoryBranch{dev}); err != nil {
		t.Fatal(err)
	}
	_, err = peer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	in.ExpectedCommit = dev.Commit
	next, err := peer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	if err != nil || next.ID == first.ID || next.Branch != dev.Name || next.Commit != dev.Commit {
		t.Fatalf("new default did not get its own build: %+v, %v", next, err)
	}
	late, err := store.FailRuntimeGraph(ctx, ref, testOwnerBearer, first.ID, storage.GraphBuildFailure{Code: "indexer_failed"})
	if err != nil || late.State != "failed" || late.FailureCode != "indexer_failed" || late.Commit != first.Commit {
		t.Fatalf("late failure did not stay bound to its original build: %+v, %v", late, err)
	}
	again, err = store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	if err != nil || again != next {
		t.Fatalf("late failure changed the new default target: %+v, %v", again, err)
	}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 2, main.Name, []storage.RepositoryBranch{main}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 3, dev.Name, []storage.RepositoryBranch{main, dev}); err != nil {
		t.Fatal(err)
	}
	restored, err := peer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	if err != nil || restored.ID == next.ID || restored.Commit != next.Commit {
		t.Fatalf("recreated branch reused a retired target: %+v, %v", restored, err)
	}
	historical, err := peer.ReadRuntimeGraphBuild(ctx, ref, testOwnerBearer, next.ID)
	if err != nil || historical != next {
		t.Fatalf("deleting a branch removed its historical build: %+v, %v", historical, err)
	}
	failed, err := peer.FailRuntimeGraph(ctx, ref, testOwnerBearer, restored.ID, storage.GraphBuildFailure{Code: "invalid_artifact"})
	if err != nil || failed.State != "failed" {
		t.Fatalf("could not fail the current attempt: %+v, %v", failed, err)
	}
	retry, err := store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, in)
	if err != nil || retry.ID == failed.ID || retry.State != "building" || retry.Commit != failed.Commit {
		t.Fatalf("failed attempt prevented a new build for the same commit: %+v, %v", retry, err)
	}
}

func TestScyllaGraphArchiveRejectsTargetsWithMissingBuilds(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	ref := linkTestRepository(t, store, key)
	branch := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	build, err := store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	root, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Apply(ctx, []Mutation{{Key: graphBuildKey(ref, build.ID), Delete: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, store, key)); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("graph archive accepted a target without its build: %v", err)
	}
}

func graphTestInput(ref storage.RuntimeRepositoryRef) storage.GraphBuildInput {
	return storage.GraphBuildInput{
		RepositoryRef: storage.RepositoryRef{Project: ref.Project, RepositoryID: ref.RepositoryID},
		Profile:       codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("c", 64)},
	}
}
