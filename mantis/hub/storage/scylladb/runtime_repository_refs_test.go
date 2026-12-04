// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRepositoryInventoryAppliesCurrentRefPolicy(t *testing.T) {
	db, store, key, other := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	ref := linkTestRepository(t, store, key)
	if _, _, err := store.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: other, OwnerCredential: testOwnerBearer,
		Credential: "fixture-other-project-ref-reader", ID: "outsider", Name: "Outsider", Scope: "read"}); err != nil {
		t.Fatal(err)
	}
	empty, err := peer.ReadRuntimeBranchInventory(ctx, ref, testAgentBearer)
	if err != nil || empty.Version != 0 || empty.Branches == nil || len(empty.Branches) != 0 || empty.ObservedAt != nil {
		t.Fatalf("read initial inventory: %+v, %v", empty, err)
	}
	policy, err := peer.ReadRuntimeRefPolicy(ctx, ref, testOwnerBearer)
	if err != nil || policy.Version != 0 || policy.Mode != "project" || len(policy.Grants) != 0 {
		t.Fatalf("read initial ref policy: %+v, %v", policy, err)
	}
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	work := storage.RepositoryBranch{Name: "feature/checkout", Commit: strings.Repeat("b", 40)}
	observation := []storage.RepositoryBranch{main, work}
	_, err = store.PublishRuntimeBranchInventory(ctx, ref, testAgentBearer, 0, main.Name, observation)
	assertRuntimeFault(t, err, "FORBIDDEN")
	original := storage.BranchInventoryCommand{RequestID: "branch-original", DefaultBranch: main.Name, Branches: observation}
	first, err := store.PublishRuntimeBranchObservation(ctx, ref, testOwnerBearer, original)
	if err != nil || first.Version != 1 || first.ObservedAt == nil || first.DefaultBranch != main.Name ||
		!slices.Equal(first.Branches, []storage.RepositoryBranch{work, main}) {
		t.Fatalf("publish complete inventory: %+v, %v", first, err)
	}
	_, err = peer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, "", []storage.RepositoryBranch{})
	assertRuntimeFault(t, err, "VERSION_CONFLICT")

	policy.Mode = "restricted"
	policy.Grants = map[string][]string{"outsider": {main.Name}}
	_, err = store.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy)
	assertRuntimeFault(t, err, "VALIDATION")
	policy.Grants = map[string][]string{"agent": {work.Name}}
	_, err = store.ReplaceRuntimeRefPolicy(ctx, ref, testAgentBearer, policy)
	assertRuntimeFault(t, err, "FORBIDDEN")
	granted, err := store.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy)
	if err != nil || granted.Version != 1 {
		t.Fatalf("publish ref policy: %+v, %v", granted, err)
	}
	_, err = peer.ReadRuntimeRefPolicy(ctx, ref, testAgentBearer)
	assertRuntimeFault(t, err, "FORBIDDEN")
	limited, err := peer.ReadRuntimeBranchInventory(ctx, ref, testAgentBearer)
	if err != nil || limited.DefaultBranch != "" || !slices.Equal(limited.Branches, []storage.RepositoryBranch{work}) {
		t.Fatalf("restricted read leaked a branch or default: %+v, %v", limited, err)
	}

	main.Commit = strings.Repeat("c", 40)
	second, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, first.Version, main.Name, []storage.RepositoryBranch{main})
	if err != nil || second.Version != 2 || !slices.Equal(second.Branches, []storage.RepositoryBranch{main}) {
		t.Fatalf("replace deleted branch and force-pushed head: %+v, %v", second, err)
	}
	replay, err := peer.PublishRuntimeBranchObservation(ctx, ref, testOwnerBearer, original)
	if err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("could not replay the historical observation after the branch was removed: %+v, %v", replay, err)
	}
	original.DefaultBranch = work.Name
	_, err = peer.PublishRuntimeBranchObservation(ctx, ref, testOwnerBearer, original)
	assertRuntimeFault(t, err, "CONFLICT")
	limited, err = peer.ReadRuntimeBranchInventory(ctx, ref, testAgentBearer)
	if err != nil || limited.DefaultBranch != "" || len(limited.Branches) != 0 {
		t.Fatalf("removed branch or hidden default remained visible: %+v, %v", limited, err)
	}
	_, err = peer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	full, err := peer.ReadRuntimeBranchInventory(ctx, ref, testOwnerBearer)
	if err != nil || !reflect.DeepEqual(full, second) {
		t.Fatalf("Owner lost part of the current observation: %+v, %v", full, err)
	}
	events, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(events.Items) != 2 || events.Items[0].Kind != "repository_branches_observed" ||
		events.Items[0].Actor != runtimeOwner || events.Items[1].Kind != "repository.refs.permission" ||
		events.Items[1].Actor != runtimeOwner || events.Items[1].Status != "restricted" {
		t.Fatalf("expected one keyed branch publication followed by one authorized policy audit: %+v, %v", events, err)
	}
}

func TestScyllaRepositoryRefVisibilityFailsClosedWhenGrantIsMissing(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	ref := linkTestRepository(t, store, key)
	branch := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("d", 40)}
	if _, err := store.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer,
		storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"agent": {branch.Name}}}); err != nil {
		t.Fatal(err)
	}
	root, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Apply(ctx, []Mutation{{Key: refGrantKey(ref, "agent"), Delete: true}}); err != nil {
		t.Fatal(err)
	}
	inventory, err := store.ReadRuntimeBranchInventory(ctx, ref, testAgentBearer)
	if !errors.Is(err, ErrNodeIntegrity) || len(inventory.Branches) != 0 || inventory.DefaultBranch != "" {
		t.Fatalf("incomplete ref grants exposed the branch observation: %v", err)
	}
	if _, err := ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, store, key)); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("archive accepted a policy with missing grants: %v", err)
	}
}

func linkTestRepository(t *testing.T, store *TenantStore, key storage.ProjectKey) storage.RuntimeRepositoryRef {
	t.Helper()
	binding := storage.RuntimeRepository{ID: "repo", Project: key.Project, Remote: "example.test/team/repo", OpenSpecRoot: "openspec"}
	if _, err := store.LinkRuntimeRepository(t.Context(), key, testOwnerBearer, binding); err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: binding.ID}
}
