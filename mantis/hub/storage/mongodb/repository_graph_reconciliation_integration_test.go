//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func verifyMongoGraphReadback(t *testing.T, writer, peer *Store) {
	t.Helper()
	t.Run("prepare preserves its original target after the branch advances", func(t *testing.T) {
		ctx := t.Context()
		ref, input := mongoGraphReadbackFixture(t, writer, "graph-prepare-readback")
		before := mongoPlanControlCursor(t, peer, ref.ProjectKey)
		prepare := func(s *Store) (storage.GraphBuild, error) {
			return s.PrepareRuntimeGraph(ctx, ref, reconciliationOwner, input)
		}
		stop := rejectPlanControlCommit(t, writer)
		_, err := prepare(writer)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		assertMongoWorkerEventDelta(t, peer, ref.ProjectKey, before, 0)
		status, err := peer.RuntimeGraphStatus(ctx, ref, reconciliationOwner, "", "")
		if err != nil || status.State != "pending" || status.Snapshot != nil {
			t.Fatalf("unconfirmed preparation changed the target: %+v (%v)", status, err)
		}
		var next storage.GraphBuild
		original := recoverMongoWorkerResult(t, writer, peer, "graph preparation", prepare, func(storage.GraphBuild) {
			observeMongoGraphHead(t, peer, ref, 1, strings.Repeat("b", 40))
			later := input
			later.RequestID = "prepare-next"
			next = prepareMongoGraphBuild(t, peer, ref, later)
		})
		verifyMongoReceiptWhileLocked(t, writer, peer, ref.ProjectKey, original, func(ctx context.Context, changed bool) (storage.GraphBuild, error) {
			replay := input
			if changed {
				replay.IndexConfigSHA256 = strings.Repeat("d", 64)
			}
			return peer.PrepareRuntimeGraph(ctx, ref, reconciliationOwner, replay)
		})
		status, err = peer.RuntimeGraphStatus(ctx, ref, reconciliationOwner, "", "")
		if err != nil || status.RemoteHead != next.Commit || status.State != "building" ||
			original.Commit != strings.Repeat("a", 40) || original.ID == next.ID || original.State != "building" {
			t.Fatalf("recovery lost the original build or changed the new target: %+v, %+v (%v)", original, status, err)
		}
		assertMongoWorkerEventDelta(t, peer, ref.ProjectKey, before, 3)
	})

	t.Run("fail preserves its original reason after a new attempt starts", func(t *testing.T) {
		ctx := t.Context()
		ref, input := mongoGraphReadbackFixture(t, writer, "graph-fail-readback")
		build := prepareMongoGraphBuild(t, writer, ref, input)
		before := mongoPlanControlCursor(t, peer, ref.ProjectKey)
		failure := storage.GraphBuildFailure{RequestID: "fail-first", Code: "indexer_failed"}
		fail := func(s *Store) (storage.GraphBuild, error) {
			return s.FailRuntimeGraph(ctx, ref, reconciliationOwner, build.ID, failure)
		}
		var retry storage.GraphBuild
		failed := recoverMongoWorkerResult(t, writer, peer, "graph failure", fail, func(storage.GraphBuild) {
			input.RequestID = "prepare-retry"
			retry = prepareMongoGraphBuild(t, peer, ref, input)
		})
		status, err := peer.RuntimeGraphStatus(ctx, ref, reconciliationOwner, "", "")
		if err != nil || failed.ID != build.ID || failed.State != "failed" || failed.FailureCode != failure.Code ||
			retry.ID == build.ID || status.State != "building" || status.FailureCode != "" {
			t.Fatalf("recovering the first failure changed the replacement build: %+v, %+v (%v)", failed, status, err)
		}
		verifyMongoReceiptWhileLocked(t, writer, peer, ref.ProjectKey, failed, func(ctx context.Context, changed bool) (storage.GraphBuild, error) {
			replay := failure
			if changed {
				replay.Code = "invalid_artifact"
			}
			return peer.FailRuntimeGraph(ctx, ref, reconciliationOwner, build.ID, replay)
		})
		failure.Code = "invalid_artifact"
		_, err = fail(peer)
		assertClaimFault(t, err, "CONFLICT")
		assertMongoWorkerEventDelta(t, peer, ref.ProjectKey, before, 2)
	})

	t.Run("publish preserves its original decision and the newer default graph", func(t *testing.T) {
		ctx := t.Context()
		ref, input := mongoGraphReadbackFixture(t, writer, "graph-publish-readback")
		configuredWriter, configuredPeer := *writer, *peer
		writer, peer := &configuredWriter, &configuredPeer
		keys := graphFixtureKeyring(t)
		blobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "shared-graphs")}
		writer.contentKeys, peer.contentKeys = keys, keys
		writer.graphBlobs, peer.graphBlobs = blobs, blobs
		build := prepareMongoGraphBuild(t, writer, ref, input)
		artifact := mongoGraphReadbackArtifact(t, build, "publish-first", "First")
		before := mongoPlanControlCursor(t, peer, ref.ProjectKey)
		var original, latest storage.GraphPublication
		var latestArtifact storage.RuntimeGraphArtifact
		monitored, stop := loseCommitReplyAfter(t, writer, 1, func() {
			var err error
			original, err = peer.PublishRuntimeGraph(ctx, ref, reconciliationOwner, build, artifact)
			if err != nil {
				t.Fatalf("peer could not read the publication receipt: %v", err)
			}
			observeMongoGraphHead(t, peer, ref, 1, strings.Repeat("b", 40))
			input.RequestID = "prepare-next"
			next := prepareMongoGraphBuild(t, peer, ref, input)
			latestArtifact = mongoGraphReadbackArtifact(t, next, "publish-next", "Next")
			latest, err = peer.PublishRuntimeGraph(ctx, ref, reconciliationOwner, next, latestArtifact)
			if err != nil || !latest.Current {
				t.Fatalf("peer could not publish the newer graph: %+v (%v)", latest, err)
			}
		})
		out, err := monitored.PublishRuntimeGraph(ctx, ref, reconciliationOwner, build, artifact)
		stop()
		if err != nil || !reflect.DeepEqual(out, original) || !out.Current || out.Snapshot.Commit != build.Commit {
			t.Fatalf("lost publication reply did not restore the original decision: %+v (%v)", out, err)
		}
		verifyMongoReceiptWhileLocked(t, writer, peer, ref.ProjectKey, original, func(ctx context.Context, changed bool) (storage.GraphPublication, error) {
			replay := artifact
			if changed {
				replay = mongoGraphReadbackArtifact(t, build, artifact.RequestID, "Different")
			}
			return peer.PublishRuntimeGraph(ctx, ref, reconciliationOwner, build, replay)
		})
		verifyMongoGraphObject(t, peer, ref, "", latest.Snapshot.ID, latestArtifact.Body)
		verifyMongoGraphObject(t, peer, ref, build.Commit, original.Snapshot.ID, artifact.Body)
		changed := mongoGraphReadbackArtifact(t, build, artifact.RequestID, "Different")
		_, err = peer.PublishRuntimeGraph(ctx, ref, reconciliationOwner, build, changed)
		assertClaimFault(t, err, "CONFLICT")
		assertMongoWorkerEventDelta(t, peer, ref.ProjectKey, before, 4)
	})
	t.Run("publication returns the receipt committed during staging under a write lock", func(t *testing.T) {
		ctx := t.Context()
		ref, input := mongoGraphReadbackFixture(t, writer, "graph-staged-race")
		configuredWriter, configuredPeer := *writer, *peer
		keys := graphFixtureKeyring(t)
		configuredWriter.contentKeys, configuredPeer.contentKeys = keys, keys
		blobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "shared-graphs")}
		configuredPeer.graphBlobs = blobs
		build := prepareMongoGraphBuild(t, &configuredWriter, ref, input)
		artifact := mongoGraphReadbackArtifact(t, build, "publish-race", "Shared")
		before := mongoPlanControlCursor(t, &configuredPeer, ref.ProjectKey)
		var original storage.GraphPublication
		var unlock func()
		defer func() {
			if unlock != nil {
				unlock()
			}
		}()
		configuredWriter.graphBlobs = hookedMongoGraphPut{Local: blobs, after: func() {
			var err error
			original, err = configuredPeer.PublishRuntimeGraph(ctx, ref, reconciliationOwner, build, artifact)
			if err != nil || !original.Current {
				t.Fatalf("could not establish the concurrent publication: %v", err)
			}
			unlock = lockMongoProjectMutation(t, &configuredPeer, ref.ProjectKey)
		}}
		limited, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		got, err := configuredWriter.PublishRuntimeGraph(limited, ref, reconciliationOwner, build, artifact)
		if err != nil || !reflect.DeepEqual(got, original) {
			t.Fatalf("project lock prevented recovery of the publication committed during staging: %v", err)
		}
		verifyMongoGraphObject(t, &configuredPeer, ref, "", original.Snapshot.ID, artifact.Body)
		assertMongoWorkerEventDelta(t, &configuredPeer, ref.ProjectKey, before, 1)
	})
}

type hookedMongoGraphPut struct {
	graphblob.Local
	after func()
}

func (s hookedMongoGraphPut) Put(ctx context.Context, namespace, digest string, raw []byte) error {
	if err := s.Local.Put(ctx, namespace, digest, raw); err != nil {
		return err
	}
	s.after()
	return nil
}

func mongoGraphReadbackFixture(t *testing.T, store *Store, label string) (storage.RuntimeRepositoryRef, storage.GraphBuildInput) {
	t.Helper()
	key := reconciliationProject(t, store, label)
	ref := mongoReconciliationLink(t, store, key, mongoReconciliationBinding(key, "graph-repo"))
	observeMongoGraphHead(t, store, ref, 0, strings.Repeat("a", 40))
	return ref, storage.GraphBuildInput{RepositoryRef: publicRepositoryRef(runtimeRepositoryID(ref)), RequestID: "prepare-first",
		Profile: codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("c", 64)}}
}

func observeMongoGraphHead(t *testing.T, store *Store, ref storage.RuntimeRepositoryRef, version int64, commit string) {
	t.Helper()
	observation := storage.BranchInventoryCommand{RequestID: "observe-" + commit, ExpectedVersion: version, DefaultBranch: "main",
		Branches: []storage.RepositoryBranch{{Name: "main", Commit: commit}}}
	if _, err := store.PublishRuntimeBranchObservation(t.Context(), ref, reconciliationOwner, observation); err != nil {
		t.Fatal(err)
	}
}

func prepareMongoGraphBuild(t *testing.T, store *Store, ref storage.RuntimeRepositoryRef, input storage.GraphBuildInput) storage.GraphBuild {
	t.Helper()
	build, err := store.PrepareRuntimeGraph(t.Context(), ref, reconciliationOwner, input)
	if err != nil || build.State != "building" {
		t.Fatalf("could not prepare graph: %+v (%v)", build, err)
	}
	return build
}

func mongoGraphReadbackArtifact(t *testing.T, build storage.GraphBuild, request, name string) storage.RuntimeGraphArtifact {
	t.Helper()
	coverage := codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}}
	body, err := json.Marshal(codeindex.Artifact{Commit: build.Commit, Profile: build.Profile, Coverage: coverage,
		Nodes: []codeindex.Node{{ID: "build", Name: name, Kind: "function", Path: "build.go", Line: 1}}, Edges: []codeindex.Edge{}})
	if err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeGraphArtifact{RequestID: request, Digest: bytesDigest(body), Body: body, Coverage: coverage}
}

func verifyMongoGraphObject(t *testing.T, store *Store, ref storage.RuntimeRepositoryRef, commit, snapshot string, content []byte) {
	t.Helper()
	status, err := store.RuntimeGraphStatus(t.Context(), ref, reconciliationOwner, "", commit)
	if err != nil || status.Snapshot == nil || status.Snapshot.ID != snapshot || status.Stale {
		t.Fatalf("unexpected graph for commit %q: %+v (%v)", commit, status, err)
	}
	body, err := store.RuntimeGraphArtifact(t.Context(), ref, reconciliationOwner, status)
	if err != nil || !bytes.Equal(body, content) {
		t.Fatalf("the selected snapshot did not retain its graph content: %v", err)
	}
}
