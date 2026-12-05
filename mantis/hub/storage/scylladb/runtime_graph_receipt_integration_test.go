//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesGraphCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	ref := linkTestRepository(t, writer, project)
	blobs, keys := testGraphStorage(t)
	writer.graphBlobs, writer.graphKeys = blobs, keys
	peer.graphBlobs, peer.graphKeys = blobs, keys
	ctx := t.Context()
	cursor := liveProjectCursor(t, peer, project)
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	feature := storage.RepositoryBranch{Name: "feature/review", Commit: strings.Repeat("b", 40)}
	observation := storage.BranchInventoryCommand{RequestID: "observe-first", DefaultBranch: main.Name,
		Branches: []storage.RepositoryBranch{main, feature}}
	observe := func(store *TenantStore) (storage.RuntimeBranchInventory, error) {
		return store.PublishRuntimeBranchObservation(ctx, ref, testOwnerBearer, observation)
	}

	faults.failBefore = context.DeadlineExceeded
	_, err := observe(writer)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	inventory, err := peer.ReadRuntimeBranchInventory(ctx, ref, testOwnerBearer)
	if err != nil || inventory.Version != 0 || liveProjectCursor(t, peer, project) != cursor {
		t.Fatalf("an unconfirmed observation was resubmitted or emitted an event: %+v (%v)", inventory, err)
	}

	advance := func(label string) func() error {
		return func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, label)); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
	}
	faults.interruptResult = advance("after-observe")
	first := requireRuntimeCommandReceipt(t, writer, peer, "branch observation", observe)
	if first.Version != 1 || first.DefaultBranch != main.Name || first.ObservedAt == nil {
		t.Fatalf("receipt lost initial observation coordinates: %+v", first)
	}
	changed := observation
	changed.Branches = []storage.RepositoryBranch{main}
	_, err = peer.PublishRuntimeBranchObservation(ctx, ref, testOwnerBearer, changed)
	assertRuntimeFault(t, err, "CONFLICT")

	policy := storage.RefPolicyCommand{RequestID: "grant-feature", Policy: storage.RuntimeRefPolicy{
		Mode: "restricted", Grants: map[string][]string{"agent": {feature.Name}},
	}}
	replacePolicy := func(store *TenantStore) (storage.RuntimeRefPolicy, error) {
		return store.ApplyRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy)
	}
	faults.interruptResult = func() error {
		if _, err := peer.ApplyRuntimeRefPolicy(ctx, ref, testOwnerBearer, storage.RefPolicyCommand{
			RequestID: "revoke-feature", Policy: storage.RuntimeRefPolicy{Version: 1, Mode: "restricted"},
		}); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	granted := requireRuntimeCommandReceipt(t, writer, peer, "branch grant", replacePolicy)
	visible, err := peer.ReadRuntimeBranchInventory(ctx, ref, testAgentBearer)
	if err != nil || len(visible.Branches) != 0 || granted.Version != 1 || len(granted.Grants["agent"]) != 1 {
		t.Fatalf("original grant receipt did not preserve the current revocation: %+v (%v)", visible, err)
	}

	input := graphTestInput(ref)
	input.Branch, input.RequestID = feature.Name, "prepare-feature"
	prepare := func(store *TenantStore) (storage.GraphBuild, error) {
		return store.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, input)
	}
	faults.interruptResult = advance("after-prepare")
	build := requireRuntimeCommandReceipt(t, writer, peer, "graph preparation", prepare)
	if build.State != "building" || build.Commit != feature.Commit {
		t.Fatalf("receipt lost the prepared branch commit: %+v", build)
	}
	failure := storage.GraphBuildFailure{RequestID: "fail-feature", Code: "indexer_failed"}
	fail := func(store *TenantStore) (storage.GraphBuild, error) {
		return store.FailRuntimeGraph(ctx, ref, testOwnerBearer, build.ID, failure)
	}
	faults.interruptResult = advance("after-fail")
	failed := requireRuntimeCommandReceipt(t, writer, peer, "graph failure", fail)
	if failed.State != "failed" || failed.FailureCode != failure.Code {
		t.Fatalf("receipt lost the recorded build failure: %+v", failed)
	}
	failure.Code = "invalid_artifact"
	_, err = fail(peer)
	assertRuntimeFault(t, err, "CONFLICT")

	mainBuild, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
	if err != nil {
		t.Fatal(err)
	}
	artifact := testGraphArtifact(t, mainBuild)
	artifact.RequestID = "publish-main"
	publish := func(store *TenantStore) (storage.GraphPublication, error) {
		return store.PublishRuntimeGraph(ctx, ref, testOwnerBearer, mainBuild, artifact)
	}
	newMain := storage.RepositoryBranch{Name: main.Name, Commit: strings.Repeat("c", 40)}
	var latest storage.GraphPublication
	var latestArtifact storage.RuntimeGraphArtifact
	faults.interruptResult = func() error {
		if _, err := peer.PublishRuntimeBranchObservation(ctx, ref, testOwnerBearer, storage.BranchInventoryCommand{
			RequestID: "observe-new", ExpectedVersion: 1, DefaultBranch: newMain.Name, Branches: []storage.RepositoryBranch{newMain, feature},
		}); err != nil {
			t.Fatal(err)
		}
		newBuild, err := peer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, graphTestInput(ref))
		if err != nil {
			t.Fatal(err)
		}
		latestArtifact = testGraphArtifact(t, newBuild)
		latestArtifact.RequestID = "publish-new"
		latest, err = peer.PublishRuntimeGraph(ctx, ref, testOwnerBearer, newBuild, latestArtifact)
		if err != nil || !latest.Current {
			t.Fatalf("peer could not advance the default graph: %+v (%v)", latest, err)
		}
		return context.DeadlineExceeded
	}
	published := requireRuntimeCommandReceipt(t, writer, peer, "graph publication", publish)
	if !published.Current || published.Snapshot.Commit != main.Commit || published.Snapshot.ID == latest.Snapshot.ID {
		t.Fatalf("original response lost its publication decision: %+v", published)
	}
	status, err := peer.RuntimeGraphStatus(ctx, ref, testOwnerBearer, "", "")
	if err != nil || status.Snapshot == nil || status.Snapshot.ID != latest.Snapshot.ID || status.Stale {
		t.Fatalf("receipt lookup changed the default graph: %+v (%v)", status, err)
	}
	body, err := peer.RuntimeGraphArtifact(ctx, ref, testOwnerBearer, status)
	if err != nil || !bytes.Equal(body, latestArtifact.Body) {
		t.Fatalf("default graph did not retain the peer's content: %v", err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, event := range page.Items {
		kinds = append(kinds, event.Kind)
	}
	want := []string{"repository_branches_observed", "repository.refs.permission", "repository.refs.permission",
		storage.GraphBuildPreparedEvent, storage.GraphBuildFailedEvent, storage.GraphPublicationEvent,
		"repository_branches_observed", storage.GraphPublicationEvent}
	if !reflect.DeepEqual(kinds, want) {
		t.Fatalf("project stream changed after receipt recovery: %v, want %v", kinds, want)
	}
	t.Log("Five original responses recovered after native CQL reply loss, eight expected project events, newer grants and default graph preserved")
}

func requireRuntimeCommandReceipt[T any](t *testing.T, writer, peer *TenantStore, operation string,
	request func(*TenantStore) (T, error),
) T {
	t.Helper()
	first, err := request(writer)
	if err != nil {
		t.Fatalf("%s did not recover the committed receipt: %v", operation, err)
	}
	replay, err := request(peer)
	if err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatalf("%s receipt changed during peer replay: %v", operation, err)
	}
	return first
}
