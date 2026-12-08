// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

// PublishRuntimeGraph writes a protected object before committing its snapshot.
func (s *Store) PublishRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, expected storage.GraphBuild, artifact storage.RuntimeGraphArtifact) (storage.GraphPublication, error) {
	var empty storage.GraphPublication
	if err := s.requireGraphObjects(); err != nil {
		return empty, err
	}
	buildID, err := checkedGraphBuildID(ref, expected.ID)
	if err != nil {
		return empty, err
	}
	if len(artifact.Body) == 0 || len(artifact.Body) > codeindex.MaxArtifactBytes || artifact.Coverage.Scope != "." ||
		bytesDigest(artifact.Body) != artifact.Digest {
		return empty, fault("VALIDATION", "Supply a complete graph and its content SHA-256.")
	}
	request, err := storage.NewGraphPublicationRequest(publicRepositoryRef(buildID.Repository), expected.ID, artifact.Digest, artifact.RequestID)
	if err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	prepared, err := s.prepareGraphPublication(ctx, ref.ProjectKey, credential, buildID, expected, artifact.Digest, request)
	if err != nil {
		return empty, err
	}
	if prepared.Receipt != nil {
		return *prepared.Receipt, nil
	}
	prior := prepared.Snapshot
	guard, err := s.lockGraphProject(ctx, buildID.Repository.Scope, false)
	if err != nil {
		return empty, err
	}
	defer func() { _ = guard.Close() }()
	// Storage writes happen outside the retrying MongoDB transaction. A failed
	// commit can leave an unreferenced encrypted object for retention to collect.
	var staged graphObject
	if prior.Object.Digest == "" || s.graphEnvelopeNeedsRepair(ctx, prior) {
		staged, err = s.putGraphBlob(ctx, prior.ID, artifact)
		if err != nil {
			return empty, err
		}
	}
	return runCredentialMutationWithContendedReceipt(ctx, s, buildID.Repository.Scope, artifact.RequestID, expected.ID, func(ctx context.Context) (storage.GraphPublication, error) {
		actor, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		build, err := s.readGraphBuild(ctx, buildID)
		if err != nil {
			return empty, err
		}
		if !matchesGraphBuild(build, expected) {
			return empty, graphBuildConflict()
		}
		if saved, err := s.readGraphPublicationReceipt(ctx, project.ID, request); err != nil || saved != nil {
			if err != nil {
				return empty, err
			}
			return *saved, nil
		}
		if readingMongoReceipt(ctx) {
			return empty, errMutationReceiptUnconfirmed
		}
		snapshot, err := s.commitGraphSnapshot(ctx, build, artifact, prior, staged, project.LeaseClock)
		if err != nil {
			return empty, err
		}
		if build.State != "ready" {
			build.State, build.SnapshotID, build.FailureCode = "ready", snapshot.ID, ""
			if err := s.saveGraphBuildState(ctx, build); err != nil {
				return empty, err
			}
		}
		current, err := s.promoteGraphSnapshot(ctx, build)
		out := storage.GraphPublication{Snapshot: snapshot, Current: current}
		if err != nil || artifact.RequestID == "" {
			return out, err
		}
		if err := s.appendLeaseEvent(ctx, &project, "", actor.ID, storage.GraphPublicationEvent, ""); err != nil {
			return empty, err
		}
		key := projectCommandReceiptID(project.ID, request.Key)
		return out, saveTaskResultReceipt(ctx, s, key, request.Fingerprint, request.Receipt(out))
	})
}

func matchesGraphBuild(row graphBuildDocument, expected storage.GraphBuild) bool {
	return publicRepositoryRef(row.ID.Repository) == expected.RepositoryRef && row.Branch == expected.Branch &&
		row.Commit == expected.Commit && row.Profile == expected.Profile
}

func graphBuildConflict() error {
	return fault("CONFLICT", "Graph repository, branch, commit and indexing profile must match the prepared build.")
}

type graphPublicationPreparation struct {
	Snapshot graphSnapshotDocument
	Receipt  *storage.GraphPublication
}

func (s *Store) prepareGraphPublication(ctx context.Context, key storage.ProjectKey, credential string, id graphBuildID,
	expected storage.GraphBuild, digest string, request storage.GraphPublicationRequest) (graphPublicationPreparation, error) {
	var empty graphPublicationPreparation
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (graphPublicationPreparation, error) {
		build, err := s.readOwnedGraphBuild(ctx, key, credential, id)
		if err != nil {
			return empty, err
		}
		if !matchesGraphBuild(build, expected) {
			return empty, graphBuildConflict()
		}
		if saved, err := s.readGraphPublicationReceipt(ctx, id.Repository.Scope, request); err != nil || saved != nil {
			return graphPublicationPreparation{Receipt: saved}, err
		}
		snapshotID := graphSnapshotKey(id.Repository, build.Commit, build.Profile)
		prior, err := s.readGraphSnapshot(ctx, snapshotID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return graphPublicationPreparation{Snapshot: graphSnapshotDocument{ID: snapshotID}}, nil
		}
		if err == nil && prior.Value.ContentSHA256 != digest {
			err = graphArtifactConflict()
		}
		return graphPublicationPreparation{Snapshot: prior}, err
	})
}

func (s *Store) readGraphPublicationReceipt(ctx context.Context, project projectID, request storage.GraphPublicationRequest) (*storage.GraphPublication, error) {
	if request.Key.RequestID == "" {
		return nil, nil
	}
	key := projectCommandReceiptID(project, request.Key)
	saved, found, err := readTaskResultReceipt[storage.GraphPublicationReceipt](ctx, s, key, request.Fingerprint)
	if err != nil || !found {
		return nil, err
	}
	result, err := request.Result(saved)
	return &result, err
}

func graphArtifactConflict() error {
	return fault("CONFLICT", "A different artifact is already published for this commit and indexing profile.")
}

func (s *Store) graphEnvelopeNeedsRepair(ctx context.Context, prior graphSnapshotDocument) bool {
	_, err := s.readGraphEnvelope(ctx, prior)
	return err != nil
}

func (s *Store) commitGraphSnapshot(ctx context.Context, build graphBuildDocument, artifact storage.RuntimeGraphArtifact,
	prior graphSnapshotDocument, staged graphObject, now time.Time) (storage.GraphSnapshot, error) {
	var empty storage.GraphSnapshot
	id := graphSnapshotKey(build.ID.Repository, build.Commit, build.Profile)
	snapshot, err := s.readGraphSnapshot(ctx, id)
	project := id.Repository.Scope
	collection := s.db.Collection(graphSnapshotCollection)
	if errors.Is(err, mongo.ErrNoDocuments) {
		if staged.Digest == "" {
			return empty, fault("CONFLICT", "The graph snapshot changed during publication. Retry with the same artifact.")
		}
		if err := s.verifyGraphKey(ctx, project, staged.KeyID, true); err != nil {
			return empty, err
		}
		value := storage.GraphSnapshot{ID: id.Snapshot, Commit: build.Commit, Profile: build.Profile,
			ContentSHA256: artifact.Digest, ContentBytes: int64(len(artifact.Body)), Coverage: artifact.Coverage,
			CreatedAt: now.UTC().Truncate(time.Millisecond)}
		_, err := collection.InsertOne(ctx, graphSnapshotDocument{ID: id, Value: value, Object: staged})
		return value, err
	}
	if err != nil {
		return empty, err
	}
	if snapshot.Value.ContentSHA256 != artifact.Digest {
		return empty, graphArtifactConflict()
	}
	if staged.Digest != "" && prior.Object == snapshot.Object {
		if err := s.verifyGraphKey(ctx, project, staged.KeyID, true); err != nil {
			return empty, err
		}
		update := bson.D{{Key: "$set", Value: bson.D{{Key: "object", Value: staged}}}}
		_, err := collection.UpdateByID(ctx, id, update)
		return snapshot.Value, err
	}
	return snapshot.Value, s.verifyGraphKey(ctx, project, snapshot.Object.KeyID, false)
}

func (s *Store) promoteGraphSnapshot(ctx context.Context, build graphBuildDocument) (bool, error) {
	repo := build.ID.Repository
	inventory, err := s.readRepositoryBranchInventory(ctx, repo)
	if err != nil || graphBranchHead(inventory, build.Branch) != build.Commit {
		return false, err
	}
	filter := bson.D{{Key: "_id", Value: graphTargetID{Repository: repo, Branch: build.Branch}}, {Key: "desired", Value: build.ID.Build}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "current", Value: build.SnapshotID}}}}
	result, err := s.db.Collection(graphTargetCollection).UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}
