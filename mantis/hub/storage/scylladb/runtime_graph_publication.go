// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeGraphCatalog = (*TenantStore)(nil)

// PublishRuntimeGraph stages the encrypted artifact before committing its snapshot and branch pointer.
func (s *TenantStore) PublishRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, build storage.GraphBuild,
	artifact storage.RuntimeGraphArtifact) (_ storage.GraphPublication, resultErr error) {
	var empty storage.GraphPublication
	if err := s.requireGraphObjects(); err != nil {
		return empty, err
	}
	if !validRuntimeRepositoryRef(ref) || !storage.ValidRuntimeIdentifier(build.ID) || build.RepositoryRef != graphRepositoryRef(ref) ||
		len(artifact.Body) < 1 || len(artifact.Body) > codeindex.MaxArtifactBytes {
		return empty, runtimeFault("VALIDATION", "Supply a complete graph artifact for the prepared repository, commit and indexer configuration.")
	}
	request, err := storage.NewGraphPublicationRequest(build.RepositoryRef, build.ID, artifact.Digest, artifact.RequestID)
	if err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	current, err := s.ReadRuntimeGraphBuild(ctx, ref, credential, build.ID)
	if err != nil {
		return empty, err
	}
	if !sameGraphBuild(current, build) {
		return empty, graphBuildConflict()
	}
	if !validGraphArtifact(current, artifact) {
		return empty, runtimeFault("VALIDATION", "Supply a complete graph artifact for the prepared repository, commit and indexer configuration.")
	}
	if artifact.RequestID != "" {
		if saved, found, err := s.readGraphPublicationReceipt(ctx, ref, credential, request); err != nil || found {
			return saved, err
		}
	}
	guard, err := s.lockGraphUse(ctx, ref)
	if err != nil {
		return empty, err
	}
	defer func() { resultErr = errors.Join(resultErr, guard.Close()) }()
	id := graphSnapshotID(ref, build.Commit, build.Profile)
	prior, staged, err := s.prepareGraphObject(ctx, ref, id, artifact)
	if err != nil {
		return empty, err
	}
	out, err := runRuntimeReceiptCommand(ctx, s, ref.Tenant, artifact.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.GraphPublication, error) {
		project, err := ownerProject(ctx, tx.snapshot, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if err := requireRuntimeRepository(ctx, tx.snapshot, ref); err != nil {
			return empty, err
		}
		row, err := readRuntimeGraphBuild(ctx, tx.snapshot, ref, build.ID)
		if err != nil {
			return empty, err
		}
		if !sameGraphBuild(row.GraphBuild, build) {
			return empty, graphBuildConflict()
		}
		if saved, found, err := request.Find(ctx, receipts.Find); err != nil || found {
			return saved, err
		}
		snapshot, err := s.publishGraphSnapshot(ctx, tx, ref, row.GraphBuild, artifact, prior, staged)
		if err != nil {
			return empty, err
		}
		if row.State != "ready" {
			row.State, row.SnapshotID, row.FailureCode = "ready", snapshot.ID, ""
			if err := tx.put(graphBuildKey(ref, row.ID), row); err != nil {
				return empty, err
			}
		}
		applied, err := tx.promoteGraphSnapshot(ctx, ref, row.GraphBuild)
		result := storage.GraphPublication{Snapshot: snapshot, Current: applied}
		if err != nil || artifact.RequestID == "" {
			return result, err
		}
		if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: storage.GraphPublicationEvent,
			At: tx.snapshot.observedTime()}); err != nil {
			return empty, err
		}
		if err := tx.put("project/"+project.ID, project); err != nil {
			return empty, err
		}
		return result, request.Save(ctx, receipts, result)
	})
	if errors.Is(err, ErrCommitUnknown) {
		return empty, runtimeFault("COMMIT_UNKNOWN", "Retry the same graph build and artifact to reconcile publication.")
	}
	return out, err
}

func (s *TenantStore) readGraphPublicationReceipt(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string,
	request storage.GraphPublicationRequest) (_ storage.GraphPublication, _ bool, resultErr error) {
	snap, err := s.OpenSnapshot(ctx, ref.Tenant)
	if err != nil {
		return storage.GraphPublication{}, false, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if err := requireOwnerGraphRepository(ctx, snap, ref, credential); err != nil {
		return storage.GraphPublication{}, false, err
	}
	return request.Find(ctx, func(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
		return record[storage.Receipt](ctx, snap, claimReceiptKey(key))
	})
}

func validGraphArtifact(build storage.GraphBuild, artifact storage.RuntimeGraphArtifact) bool {
	if contentRef(artifact.Body) != artifact.Digest {
		return false
	}
	var decoded codeindex.Artifact
	return json.Unmarshal(artifact.Body, &decoded) == nil && decoded.Commit == build.Commit && decoded.Profile == build.Profile &&
		reflect.DeepEqual(decoded.Coverage, artifact.Coverage) && decoded.Validate() == nil
}

func sameGraphBuild(actual, expected storage.GraphBuild) bool {
	return actual.RepositoryRef == expected.RepositoryRef && actual.Branch == expected.Branch &&
		actual.Commit == expected.Commit && actual.Profile == expected.Profile
}

func graphBuildConflict() error {
	return runtimeFault("CONFLICT", "Graph repository, branch, commit and indexing profile must match the prepared build.")
}

func (s *TenantStore) prepareGraphObject(ctx context.Context, ref storage.RuntimeRepositoryRef, id string, artifact storage.RuntimeGraphArtifact) (
	_ runtimeGraphObject, _ runtimeGraphObject, resultErr error,
) {
	var empty runtimeGraphObject
	snap, err := s.OpenSnapshot(ctx, ref.Tenant)
	if err != nil {
		return empty, empty, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	prior, found, err := readRuntimeGraphSnapshot(ctx, snap, ref, id)
	if err != nil {
		return empty, empty, err
	}
	if found {
		if prior.ContentSHA256 != artifact.Digest {
			return empty, empty, graphArtifactConflict()
		}
		if err := s.verifyGraphKey(ctx, snap, ref, prior.Object.KeyID); err != nil {
			return empty, empty, err
		}
		body, err := s.openGraphObject(ctx, ref, prior)
		if err == nil {
			clear(body)
			return prior.Object, empty, nil
		}
	}
	staged, err := s.stageGraphObject(ctx, ref, id, artifact)
	return prior.Object, staged, err
}

func graphArtifactConflict() error {
	return runtimeFault("CONFLICT", "A different artifact is already published for this commit and indexing profile.")
}

func (s *TenantStore) publishGraphSnapshot(ctx context.Context, tx *runtimeMutation, ref storage.RuntimeRepositoryRef, build storage.GraphBuild,
	artifact storage.RuntimeGraphArtifact, previous, staged runtimeGraphObject) (storage.GraphSnapshot, error) {
	var empty storage.GraphSnapshot
	id := graphSnapshotID(ref, build.Commit, build.Profile)
	row, found, err := readRuntimeGraphSnapshot(ctx, tx.snapshot, ref, id)
	if err != nil {
		return empty, err
	}
	if found && row.ContentSHA256 != artifact.Digest {
		return empty, graphArtifactConflict()
	}
	changed := false
	if !found {
		if staged.Digest == "" {
			return empty, runtimeFault("CONFLICT", "The graph snapshot changed during publication. Retry with the same artifact.")
		}
		row.GraphSnapshot = storage.GraphSnapshot{ID: id, Commit: build.Commit, Profile: build.Profile, Coverage: artifact.Coverage,
			ContentSHA256: artifact.Digest, ContentBytes: int64(len(artifact.Body)), CreatedAt: tx.snapshot.observedTime()}
		if err := tx.indexGraphCommit(ctx, ref, row.GraphSnapshot); err != nil {
			return empty, err
		}
	}
	if staged.Digest != "" && row.Object == previous {
		if err := s.registerGraphKey(ctx, tx, ref, staged.KeyID); err != nil {
			return empty, err
		}
		row.Object = staged
		changed = true
	} else if err := s.verifyGraphKey(ctx, tx.snapshot, ref, row.Object.KeyID); err != nil {
		return empty, err
	}
	if i, associated := slices.BinarySearch(row.Sources, build.Branch); !associated {
		row.Sources = slices.Insert(row.Sources, i, build.Branch)
		changed = true
	}
	if changed {
		return row.GraphSnapshot, tx.put(graphSnapshotKey(ref, id), row)
	}
	return row.GraphSnapshot, nil
}

func (tx *runtimeMutation) indexGraphCommit(ctx context.Context, ref storage.RuntimeRepositoryRef, snapshot storage.GraphSnapshot) error {
	key := graphCommitKey(ref, snapshot.Commit)
	ids, _, err := record[[]string](ctx, tx.snapshot, key)
	if err != nil {
		return err
	}
	if i, duplicate := slices.BinarySearch(ids, snapshot.ID); duplicate {
		return ErrNodeIntegrity
	} else {
		return tx.put(key, slices.Insert(ids, i, snapshot.ID))
	}
}

func (tx *runtimeMutation) promoteGraphSnapshot(ctx context.Context, ref storage.RuntimeRepositoryRef, build storage.GraphBuild) (bool, error) {
	inventory, err := readRuntimeBranchInventory(ctx, tx.snapshot, ref)
	if err != nil || graphBranchHead(inventory, build.Branch) != build.Commit {
		return false, err
	}
	target, err := readGraphTargetRecord(ctx, tx.snapshot, ref, build.Branch)
	if err != nil || target.Desired != build.ID {
		return false, err
	}
	if target.Current == build.SnapshotID {
		return true, nil
	}
	target.Current = build.SnapshotID
	return true, tx.put(graphTargetKey(ref, build.Branch), target)
}
