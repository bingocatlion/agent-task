// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func TestSQLiteRepositoryCommands_ReconcileOriginalReceipts_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	draft := RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/graph.git", RequestID: "link"}
	binding := checkSQLiteRepositoryCommit(t, "link repository", peer, fail(func() {}), func(s *Store) (RepositoryBinding, error) {
		return s.LinkRepository(ctx, owner, draft)
	})
	ref := RepositoryRef{Project: project, RepositoryID: binding.ID}
	previous, next := strings.Repeat("a", 40), strings.Repeat("b", 40)
	version := int64(0)
	observe := BranchObservation{RepositoryRef: ref, ExpectedVersion: &version, RequestID: "observe", DefaultBranch: "main",
		Branches: []RepositoryBranch{{Name: "main", Commit: previous}}}
	initial := checkSQLiteRepositoryCommit(t, "observe branches", peer, fail(func() {}), func(s *Store) (BranchInventory, error) {
		return s.SyncRepositoryBranches(ctx, owner, observe)
	})

	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Graph reader", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	policy := RefAccessInput{RepositoryRef: ref, ExpectedVersion: &version, RequestID: "grant", Mode: "restricted",
		Grants: map[string][]string{agent.ID: {"main"}}}
	failed := fail(func() {
		rev := int64(1)
		if _, err := peer.ReplaceRepositoryRefAccess(ctx, owner, RefAccessInput{
			RepositoryRef: ref, ExpectedVersion: &rev, RequestID: "revoke", Mode: "restricted",
		}); err != nil {
			t.Fatalf("revoke original branch grant before readback: %v", err)
		}
	})
	checkSQLiteRepositoryCommit(t, "replace branch access", peer, failed, func(s *Store) (RefAccessPolicy, error) {
		return s.ReplaceRepositoryRefAccess(ctx, owner, policy)
	})
	currentPolicy, err := peer.RepositoryRefAccess(ctx, owner, ref)
	if err != nil || currentPolicy.Version != 2 || len(currentPolicy.Grants) != 0 {
		t.Fatalf("old receipt changed the current branch policy: %+v (%v)", currentPolicy, err)
	}

	profile := codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("a", 64)}
	input := GraphBuildInput{RepositoryRef: ref, Profile: profile, RequestID: "prepare"}
	build := checkSQLiteRepositoryCommit(t, "prepare graph", peer, fail(func() {}), func(s *Store) (GraphBuild, error) {
		return s.PrepareGraphBuild(ctx, owner, input)
	})
	checkSQLiteRepositoryCommit(t, "report failed graph", peer, fail(func() {}), func(s *Store) (GraphBuild, error) {
		return s.ReportGraphBuildFailure(ctx, owner, ref, build.ID, GraphBuildFailure{Code: "indexer_failed", RequestID: "fail"})
	})
	input.RequestID = ""
	replacement, err := peer.PrepareGraphBuild(ctx, owner, input)
	if err != nil || replacement.ID == build.ID {
		t.Fatalf("expected a replacement build for the same commit: %+v (%v)", replacement, err)
	}
	publication := sqliteRepositoryCommitArtifact(t, replacement, "publish-original")
	var latest GraphPublication
	failed = fail(func() {
		if _, err := peer.SyncRepositoryBranches(ctx, owner, BranchObservation{
			RepositoryRef: ref, ExpectedVersion: &initial.Version, DefaultBranch: "main", RequestID: "observe-next",
			Branches: []RepositoryBranch{{Name: "main", Commit: next}},
		}); err != nil {
			t.Fatalf("advance default branch after publish commit: %v", err)
		}
		current, err := peer.PrepareGraphBuild(ctx, owner, input)
		if err != nil {
			t.Fatal(err)
		}
		latest, err = peer.PublishRepositoryGraph(ctx, owner, ref, current.ID, sqliteRepositoryCommitArtifact(t, current, "publish-next"))
		if err != nil || !latest.Current {
			t.Fatalf("publish new default graph: %+v (%v)", latest, err)
		}
	})
	original := checkSQLiteRepositoryCommit(t, "publish graph", peer, failed, func(s *Store) (GraphPublication, error) {
		return s.PublishRepositoryGraph(ctx, owner, ref, replacement.ID, publication)
	})
	if !original.Current || original.Snapshot.Commit != previous {
		t.Fatalf("readback lost the original publication: %+v", original)
	}
	current, err := peer.RepositoryGraphStatus(ctx, owner, GraphStatusInput{RepositoryRef: ref})
	if err != nil || current.Snapshot == nil || current.Snapshot.ID != latest.Snapshot.ID {
		t.Fatalf("readback changed the current default graph: %+v (%v)", current, err)
	}
	historical, err := peer.QueryRepositoryGraph(ctx, owner, GraphQueryInput{
		RepositoryRef: ref, Scope: "commit", Commit: previous, Symbol: "FixtureEntry",
	})
	if err != nil || historical.Status.Snapshot == nil || historical.Status.Snapshot.ID != original.Snapshot.ID ||
		len(historical.Nodes) != 1 || historical.Nodes[0].Name != "FixtureEntry" {
		t.Fatalf("original graph is no longer queryable by commit: %v", err)
	}
	for kind, count := range map[string]int{
		"repository_linked": 1, "repository_branches_observed": 2, "repository.refs.permission": 2,
		storage.GraphBuildPreparedEvent: 1, storage.GraphBuildFailedEvent: 1, storage.GraphPublicationEvent: 2,
	} {
		countOwnerProvisioningEvents(t, writer, kind, count)
	}
}

func TestSQLiteGraphPublication_RemainsPending_WhenCommitRollsBack(t *testing.T) {
	ctx := t.Context()
	writer, owner, _, inject := credentialCommitFixture(t)
	const project = "demo"
	binding, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/graph.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := RepositoryRef{Project: project, RepositoryID: binding.ID}
	version := int64(0)
	if _, err := writer.SyncRepositoryBranches(ctx, owner, BranchObservation{
		RepositoryRef: ref, ExpectedVersion: &version, DefaultBranch: "main",
		Branches: []RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}},
	}); err != nil {
		t.Fatal(err)
	}
	build, err := writer.PrepareGraphBuild(ctx, owner, GraphBuildInput{RepositoryRef: ref,
		Profile: codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("a", 64)},
	})
	if err != nil {
		t.Fatal(err)
	}
	input := sqliteRepositoryCommitArtifact(t, build, "publish-rollback")

	out, err := inject(false, func() {}).PublishRepositoryGraph(ctx, owner, ref, build.ID, input)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || out.Snapshot.ID != "" {
		t.Fatalf("a rolled-back publication should remain unknown: %v", err)
	}
	status, err := writer.RepositoryGraphStatus(ctx, owner, GraphStatusInput{RepositoryRef: ref})
	if err != nil || status.State != "building" || status.Snapshot != nil {
		t.Fatalf("readback changed the pending graph: %+v (%v)", status, err)
	}
	countOwnerProvisioningEvents(t, writer, storage.GraphPublicationEvent, 0)

	retry, err := writer.PublishRepositoryGraph(ctx, owner, ref, build.ID, input)
	if err != nil || !retry.Current || retry.Snapshot.ContentSHA256 != input.ContentSHA256 {
		t.Fatalf("explicit retry failed to publish the pending build: %+v (%v)", retry, err)
	}
	countOwnerProvisioningEvents(t, writer, storage.GraphPublicationEvent, 1)
}

func checkSQLiteRepositoryCommit[T any](t *testing.T, operation string, peer, failed *Store, apply func(*Store) (T, error)) T {
	t.Helper()
	recovered, recoverErr := apply(failed)
	replay, err := apply(peer)
	if err != nil {
		t.Fatalf("%s explicit replay: %v", operation, err)
	}
	if recoverErr != nil || !reflect.DeepEqual(recovered, replay) {
		t.Errorf("%s did not recover the original committed receipt: %v", operation, recoverErr)
	}
	return replay
}

func sqliteRepositoryCommitArtifact(t *testing.T, build GraphBuild, requestID string) GraphArtifactInput {
	t.Helper()
	raw, err := json.Marshal(codeindex.Artifact{
		Commit: build.Commit, Profile: build.Profile,
		Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
		Nodes:    []codeindex.Node{{ID: "entry", Name: "FixtureEntry", Kind: "function", Path: "example.go", Line: 1}},
		Edges:    []codeindex.Edge{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return GraphArtifactInput{ContentSHA256: graphByteDigest(raw), Artifact: raw, RequestID: requestID}
}
