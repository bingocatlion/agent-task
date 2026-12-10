// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func verifyPostgresGraphCommandReadback(t *testing.T, writer, peer *Schema, tenant, owner string, blobs *observedGraphBlobStore) {
	t.Helper()
	t.Run("project creation retains the original policy", func(t *testing.T) {
		ctx := t.Context()
		key := storage.ProjectKey{Tenant: tenant, Project: "graph-project-reply"}
		cmd := storage.ProjectCreationCommand{Project: storage.RuntimeProject{ID: key.Project, UnblockOn: "review"}, RequestID: "create-project"}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeProject, error) {
			return s.createRuntimeProjectOn(ctx, pool, key, owner, cmd)
		}, func(storage.RuntimeProject) {
			linkPostgresGraphFixture(t, peer, key, owner, "linked-later")
		})
		current, err := peer.ListRuntimeRepositories(ctx, key, owner, "")
		if err != nil || original.ID != key.Project || original.UnblockOn != "review" || len(current) != 1 || current[0].ID != "linked-later" {
			t.Fatalf("project recovery changed the later binding: %+v (%v)", current, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "project_created", 1)
	})

	t.Run("repository link retains both independently linked repositories", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "graph-link-reply")
		cmd := postgresGraphRepositoryLink(key, "first-repo")
		apply := func(s *Schema, pool transactionStarter) (storage.RuntimeRepository, error) {
			return s.applyRuntimeRepositoryLinkOn(ctx, pool, key, owner, cmd)
		}
		original := recoverPostgresCommand(t, writer, peer, apply, func(storage.RuntimeRepository) {
			linkPostgresGraphFixture(t, peer, key, owner, "second-repo")
		})
		current, err := peer.ListRuntimeRepositories(ctx, key, owner, "")
		if err != nil || len(current) != 2 || current[0] != original || current[1].ID != "second-repo" {
			t.Fatalf("repository recovery lost the later binding: %+v (%v)", current, err)
		}
		cmd.Binding.Remote = "fixture.invalid/team/different"
		_, err = apply(peer, peer.pool)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "repository_linked", 2)
	})

	t.Run("branch observation recovers the original default after it changes", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "graph-inventory-reply")
		ref := linkPostgresGraphFixture(t, writer, key, owner, "repo")
		cmd := postgresGraphObservation(0, "main", "a", "observe-first")
		apply := func(s *Schema, pool transactionStarter) (storage.RuntimeBranchInventory, error) {
			return s.publishRuntimeBranchObservationOn(ctx, pool, ref, owner, cmd)
		}
		_, err := apply(writer, runnerCommitLoss{transactionStarter: writer.pool})
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		assertPostgresReadbackEvents(t, peer, key, "repository_branches_observed", 0)
		original := recoverPostgresCommand(t, writer, peer, apply, func(storage.RuntimeBranchInventory) {
			observePostgresGraphFixture(t, peer, ref, owner, postgresGraphObservation(1, "trunk", "b", "observe-next"))
		})
		current, err := peer.ReadRuntimeBranchInventory(ctx, ref, owner)
		if err != nil || original.Version != 1 || original.DefaultBranch != "main" || current.Version != 2 || current.DefaultBranch != "trunk" {
			t.Fatalf("inventory recovery overwrote the new default: %+v (%v)", current, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "repository_branches_observed", 2)
	})

	t.Run("policy recovery keeps the later branch revocation", func(t *testing.T) {
		ctx := t.Context()
		key := newPostgresReadbackProject(t, writer, tenant, owner, "graph-policy-reply")
		ref := linkPostgresGraphFixture(t, writer, key, owner, "repo")
		observePostgresGraphFixture(t, writer, ref, owner, postgresGraphObservation(0, "main", "a", "observe-first"))
		const worker = "graph-policy-readback-worker"
		if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, ID: "graph-worker", Name: "Graph worker", Scope: "read",
			OwnerCredential: owner, Credential: worker}); err != nil {
			t.Fatal(err)
		}
		cmd := storage.RefPolicyCommand{RequestID: "grant-main", Policy: storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"graph-worker": {"main"}}}}
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.RuntimeRefPolicy, error) {
			return s.applyRuntimeRefPolicyOn(ctx, pool, ref, owner, cmd)
		}, func(storage.RuntimeRefPolicy) {
			if _, err := peer.ApplyRuntimeRefPolicy(ctx, ref, owner, storage.RefPolicyCommand{RequestID: "revoke-main",
				Policy: storage.RuntimeRefPolicy{Mode: "restricted", Version: 1}}); err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeBranchInventory(ctx, ref, worker)
		if err != nil || len(current.Branches) != 0 || original.Version != 1 || len(original.Grants["graph-worker"]) != 1 {
			t.Fatalf("old grant recovery restored revoked visibility: %+v (%v)", current, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "repository.refs.permission", 2)
	})

	t.Run("preparation recovers the original build after the branch advances", func(t *testing.T) {
		ctx := t.Context()
		ref, in := postgresGraphFixture(t, writer, tenant, owner, "graph-prepare-reply")
		var next storage.GraphBuild
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.GraphBuild, error) {
			return s.prepareRuntimeGraphOn(ctx, pool, ref, owner, in)
		}, func(storage.GraphBuild) {
			observePostgresGraphFixture(t, peer, ref, owner, postgresGraphObservation(1, "main", "b", "observe-next"))
			next = preparePostgresGraphFixture(t, peer, ref, owner, in, "build-next")
		})
		current, err := peer.RuntimeGraphStatus(ctx, ref, owner, "", "")
		if err != nil || original.Commit != strings.Repeat("a", 40) || next.ID == original.ID || current.RemoteHead != next.Commit || current.State != "building" {
			t.Fatalf("original build recovery changed the new target: %+v (%v)", current, err)
		}
		assertPostgresReadbackEvents(t, peer, ref.ProjectKey, storage.GraphBuildPreparedEvent, 2)
	})

	t.Run("failure recovery preserves the replacement attempt", func(t *testing.T) {
		ctx := t.Context()
		ref, buildIn := postgresGraphFixture(t, writer, tenant, owner, "graph-fail-reply")
		first := preparePostgresGraphFixture(t, writer, ref, owner, buildIn, "build-first")
		in := storage.GraphBuildFailure{RequestID: "fail-first", Code: "indexer_failed"}
		var replacement storage.GraphBuild
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.GraphBuild, error) {
			return s.failRuntimeGraphOn(ctx, pool, ref, owner, first.ID, in)
		}, func(storage.GraphBuild) {
			replacement = preparePostgresGraphFixture(t, peer, ref, owner, buildIn, "build-retry")
		})
		current, err := peer.RuntimeGraphStatus(ctx, ref, owner, "", "")
		if err != nil || original.State != "failed" || original.FailureCode != in.Code || replacement.ID == original.ID || current.State != "building" {
			t.Fatalf("failed build recovery changed replacement state: %+v (%v)", current, err)
		}
		assertPostgresReadbackEvents(t, peer, ref.ProjectKey, storage.GraphBuildFailedEvent, 1)
	})

	t.Run("publication recovery retains both default and historical graph objects", func(t *testing.T) {
		ctx := t.Context()
		ref, in := postgresGraphFixture(t, writer, tenant, owner, "graph-publish-reply")
		build := preparePostgresGraphFixture(t, writer, ref, owner, in, "build-first")
		first := postgresGraphReceiptArtifact(t, build, "publish-first", "Original")
		initialWrites := blobs.writes.Load()
		var latest storage.GraphPublication
		var payload storage.RuntimeGraphArtifact
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.GraphPublication, error) {
			return s.publishRuntimeGraphOn(ctx, pool, ref, owner, build, first)
		}, func(storage.GraphPublication) {
			observePostgresGraphFixture(t, peer, ref, owner, postgresGraphObservation(1, "main", "b", "observe-next"))
			next := preparePostgresGraphFixture(t, peer, ref, owner, in, "build-next")
			payload = postgresGraphReceiptArtifact(t, next, "publish-next", "Latest")
			var err error
			latest, err = peer.PublishRuntimeGraph(ctx, ref, owner, next, payload)
			if err != nil || !latest.Current {
				t.Fatalf("peer could not publish its graph: %v", err)
			}
		})
		if !original.Current || original.Snapshot.Commit != build.Commit || blobs.writes.Load()-initialWrites != 2 {
			t.Fatalf("original recovery did not retain its decision or repeated a blob write: %+v", original)
		}
		assertPostgresGraphArtifact(t, peer, ref, owner, "", latest.Snapshot.ID, payload.Body)
		assertPostgresGraphArtifact(t, peer, ref, owner, build.Commit, original.Snapshot.ID, first.Body)
		_, err := peer.PublishRuntimeGraph(ctx, ref, owner, build, postgresGraphReceiptArtifact(t, build, first.RequestID, "Different"))
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, ref.ProjectKey, storage.GraphPublicationEvent, 2)
	})

	t.Run("graph commands replay while project and maintenance locks are held", func(t *testing.T) {
		ctx := t.Context()
		ref, in := postgresGraphFixture(t, writer, tenant, owner, "graph-replay-held-locks")
		first, err := writer.PrepareRuntimeGraph(ctx, ref, owner, in)
		if err != nil || first.State != "building" {
			t.Fatalf("first preparation failed: %v", err)
		}
		failedIn := storage.GraphBuildFailure{RequestID: "first-failure", Code: "indexer_failed"}
		failed, err := writer.FailRuntimeGraph(ctx, ref, owner, first.ID, failedIn)
		if err != nil || failed.State != "failed" {
			t.Fatalf("first failure was not recorded: %v", err)
		}
		replacement := preparePostgresGraphFixture(t, writer, ref, owner, in, "build-replacement")
		artifact := postgresGraphReceiptArtifact(t, replacement, "publish-replacement", "Published")
		publication, err := writer.PublishRuntimeGraph(ctx, ref, owner, replacement, artifact)
		if err != nil || !publication.Current {
			t.Fatalf("first publication failed: %v", err)
		}
		observePostgresGraphFixture(t, peer, ref, owner, postgresGraphObservation(1, "main", "b", "observe-next"))
		latest := preparePostgresGraphFixture(t, peer, ref, owner, in, "build-latest")
		currentArtifact := postgresGraphReceiptArtifact(t, latest, "publish-latest", "Latest")
		current, err := peer.PublishRuntimeGraph(ctx, ref, owner, latest, currentArtifact)
		if err != nil || !current.Current {
			t.Fatalf("later publication failed: %v", err)
		}
		reads, writes := blobs.reads.Load(), blobs.writes.Load()
		lock, err := peer.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lock.Rollback(ctx) }()
		if err := lockGraphCleanup(ctx, lock); err != nil {
			t.Fatal(err)
		}
		if _, _, err := lockTaskProject(ctx, lock, ref.ProjectKey); err != nil {
			t.Fatal(err)
		}
		retry, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := writer.PrepareRuntimeGraph(retry, ref, owner, in)
		if err != nil || !reflect.DeepEqual(got, first) {
			t.Fatalf("original preparation blocked or changed: %v", err)
		}
		got, err = writer.FailRuntimeGraph(retry, ref, owner, first.ID, failedIn)
		if err != nil || !reflect.DeepEqual(got, failed) {
			t.Fatalf("original failure blocked or changed: %v", err)
		}
		gotPublication, err := writer.PublishRuntimeGraph(retry, ref, owner, replacement, artifact)
		if err != nil || !reflect.DeepEqual(gotPublication, publication) {
			t.Fatalf("original publication blocked or changed: %v", err)
		}
		changed := in
		changed.ExpectedCommit = latest.Commit
		_, err = writer.PrepareRuntimeGraph(retry, ref, owner, changed)
		assertPostgresReviewFault(t, err, "CONFLICT")
		_, err = writer.FailRuntimeGraph(retry, ref, owner, first.ID, storage.GraphBuildFailure{RequestID: failedIn.RequestID, Code: "invalid_artifact"})
		assertPostgresReviewFault(t, err, "CONFLICT")
		_, err = writer.PublishRuntimeGraph(retry, ref, owner, replacement, postgresGraphReceiptArtifact(t, replacement, artifact.RequestID, "Different"))
		assertPostgresReviewFault(t, err, "CONFLICT")
		_, err = writer.PublishRuntimeGraph(retry, ref, "wrong-graph-owner-credential", replacement, artifact)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if reads != blobs.reads.Load() || writes != blobs.writes.Load() {
			t.Fatal("receipt verification accessed the graph object store")
		}
		// A new publish request must wait for the lock even if the bytes exist.
		newWrite, stopWrite := context.WithTimeout(ctx, 250*time.Millisecond)
		newArtifact := artifact
		newArtifact.RequestID = "new-publication"
		if _, err := writer.PublishRuntimeGraph(newWrite, ref, owner, replacement, newArtifact); err == nil || newWrite.Err() != context.DeadlineExceeded {
			stopWrite()
			t.Fatalf("new publication did not wait for the graph lock: %v", err)
		}
		stopWrite()
		if err := lock.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		assertPostgresGraphArtifact(t, peer, ref, owner, "", current.Snapshot.ID, currentArtifact.Body)
		assertPostgresGraphArtifact(t, peer, ref, owner, replacement.Commit, publication.Snapshot.ID, artifact.Body)
		assertPostgresReadbackEvents(t, peer, ref.ProjectKey, storage.GraphBuildPreparedEvent, 3)
		assertPostgresReadbackEvents(t, peer, ref.ProjectKey, storage.GraphBuildFailedEvent, 1)
		assertPostgresReadbackEvents(t, peer, ref.ProjectKey, storage.GraphPublicationEvent, 2)
		retried, err := writer.PublishRuntimeGraph(ctx, ref, owner, replacement, newArtifact)
		if err != nil || retried.Current || retried.Snapshot.ID != publication.Snapshot.ID {
			t.Fatalf("new request did not settle against its historical snapshot: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, ref.ProjectKey, storage.GraphPublicationEvent, 3)
	})
}

func newPostgresReadbackProject(t *testing.T, s *Schema, tenant, owner, project string) storage.ProjectKey {
	t.Helper()
	key := storage.ProjectKey{Tenant: tenant, Project: project}
	if _, err := s.CreateRuntimeProject(t.Context(), key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	return key
}

func postgresGraphRepositoryLink(key storage.ProjectKey, id string) storage.RepositoryLinkCommand {
	return storage.RepositoryLinkCommand{RequestID: "link-" + id, Binding: storage.RuntimeRepository{ID: id, Project: key.Project,
		Remote: "fixture.invalid/team/" + id, OpenSpecRoot: "openspec"}}
}

func linkPostgresGraphFixture(t *testing.T, s *Schema, key storage.ProjectKey, owner, id string) storage.RuntimeRepositoryRef {
	t.Helper()
	repo, err := s.ApplyRuntimeRepositoryLink(t.Context(), key, owner, postgresGraphRepositoryLink(key, id))
	if err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repo.ID}
}

func postgresGraphObservation(version int64, branch, hash, request string) storage.BranchInventoryCommand {
	return storage.BranchInventoryCommand{ExpectedVersion: version, DefaultBranch: branch, RequestID: request,
		Branches: []storage.RepositoryBranch{{Name: branch, Commit: strings.Repeat(hash, 40)}}}
}

func observePostgresGraphFixture(t *testing.T, s *Schema, ref storage.RuntimeRepositoryRef, owner string, in storage.BranchInventoryCommand) {
	t.Helper()
	if _, err := s.PublishRuntimeBranchObservation(t.Context(), ref, owner, in); err != nil {
		t.Fatal(err)
	}
}

func postgresGraphFixture(t *testing.T, s *Schema, tenant, owner, project string) (storage.RuntimeRepositoryRef, storage.GraphBuildInput) {
	t.Helper()
	key := newPostgresReadbackProject(t, s, tenant, owner, project)
	ref := linkPostgresGraphFixture(t, s, key, owner, "repo")
	observePostgresGraphFixture(t, s, ref, owner, postgresGraphObservation(0, "main", "a", "observe-first"))
	return ref, storage.GraphBuildInput{RequestID: "build-original", RepositoryRef: graphRepositoryRef(ref),
		Profile: codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("c", 64)}}
}

func preparePostgresGraphFixture(t *testing.T, s *Schema, ref storage.RuntimeRepositoryRef, owner string, in storage.GraphBuildInput, request string) storage.GraphBuild {
	t.Helper()
	in.RequestID = request
	out, err := s.PrepareRuntimeGraph(t.Context(), ref, owner, in)
	if err != nil || out.State != "building" {
		t.Fatalf("could not prepare a graph: %+v (%v)", out, err)
	}
	return out
}

func postgresGraphReceiptArtifact(t *testing.T, build storage.GraphBuild, request, symbol string) storage.RuntimeGraphArtifact {
	t.Helper()
	coverage := codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}}
	body, err := json.Marshal(codeindex.Artifact{Commit: build.Commit, Profile: build.Profile, Coverage: coverage,
		Nodes: []codeindex.Node{{ID: "symbol", Name: symbol, Kind: "function", Path: "main.go", Line: 1}}, Edges: []codeindex.Edge{}})
	if err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeGraphArtifact{Body: body, Digest: graphDigest(body), Coverage: coverage, RequestID: request}
}

func assertPostgresGraphArtifact(t *testing.T, s *Schema, ref storage.RuntimeRepositoryRef, owner, commit, snapshot string, expected []byte) {
	t.Helper()
	status, err := s.RuntimeGraphStatus(t.Context(), ref, owner, "", commit)
	if err != nil || status.Snapshot == nil || status.Snapshot.ID != snapshot || status.Stale {
		t.Fatalf("unexpected selected snapshot: %+v (%v)", status, err)
	}
	body, err := s.RuntimeGraphArtifact(t.Context(), ref, owner, status)
	if err != nil || !bytes.Equal(body, expected) {
		t.Fatalf("the selected graph did not retain its original content: %v", err)
	}
}

func assertPostgresReadbackEvents(t *testing.T, s *Schema, key storage.ProjectKey, kind string, want int) {
	t.Helper()
	var count int
	if err := s.pool.QueryRow(t.Context(), `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind=$3`,
		key.Tenant, key.Project, kind).Scan(&count); err != nil || count != want {
		t.Fatalf("expected %d %s events, got %d (%v)", want, kind, count, err)
	}
}
