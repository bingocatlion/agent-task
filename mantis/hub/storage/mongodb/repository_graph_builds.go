// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) PrepareRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, in storage.GraphBuildInput) (storage.GraphBuild, error) {
	var empty storage.GraphBuild
	repo := runtimeRepositoryID(ref)
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return empty, err
	}
	if in.RepositoryRef != publicRepositoryRef(repo) || !validGraphProfile(in.Profile) ||
		(in.Branch != "" && !storage.ValidRepositoryBranch(in.Branch)) ||
		(in.ExpectedCommit != "" && !storage.ValidRepositoryCommit(in.ExpectedCommit)) {
		return empty, fault("VALIDATION", "Supply a valid branch, expected commit and indexing profile.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	buildID := graphBuildID{Repository: repo, Build: "graphjob_" + rand.Text()}
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(ref.ProjectKey), in.RequestID, func(ctx context.Context, _ bool) (storage.GraphBuild, error) {
		owner, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if err := s.requireRuntimeRepository(ctx, repo); err != nil {
			return empty, err
		}
		keyed := in.RequestID != ""
		return in.Record(ctx, credentialReceipts{store: s, tenant: ref.Tenant}, func(in storage.GraphBuildInput) (storage.GraphBuild, error) {
			inventory, err := s.readRepositoryBranchInventory(ctx, repo)
			if err != nil {
				return empty, err
			}
			branch := in.Branch
			if branch == "" {
				branch = inventory.DefaultBranch
			}
			commit := graphBranchHead(inventory, branch)
			if commit == "" {
				return empty, fault("NOT_FOUND", "The branch has no observed Git commit.")
			}
			if in.ExpectedCommit != "" && in.ExpectedCommit != commit {
				return empty, fault("VERSION_CONFLICT", "The branch head changed. Inspect the new commit before indexing.")
			}
			build := graphBuildDocument{ID: buildID, Branch: branch, Commit: commit, Profile: in.Profile,
				State: "building", Created: project.LeaseClock.UTC().Truncate(time.Millisecond)}
			prepared, err := s.prepareGraphTarget(ctx, build)
			if err == nil && keyed && prepared.ID == buildID.Build {
				err = s.appendLeaseEvent(ctx, &project, "", owner.ID, storage.GraphBuildPreparedEvent, prepared.State)
			}
			return prepared, err
		})
	})
}

func (s *Store) prepareGraphTarget(ctx context.Context, build graphBuildDocument) (storage.GraphBuild, error) {
	var empty storage.GraphBuild
	repo := build.ID.Repository
	target, err := s.readGraphTarget(ctx, graphTargetID{Repository: repo, Branch: build.Branch})
	if err != nil {
		return empty, err
	}
	if target.Desired != "" {
		current, err := s.readGraphBuild(ctx, graphBuildID{Repository: repo, Build: target.Desired})
		if err != nil {
			return empty, err
		}
		if current.Branch != build.Branch {
			return empty, errors.New("MongoDB graph target points to a different branch")
		}
		if current.Commit == build.Commit && current.Profile == build.Profile && current.State != "failed" {
			return current.runtimeBuild(), nil
		}
	}
	snapshot, err := s.readGraphSnapshot(ctx, graphSnapshotKey(repo, build.Commit, build.Profile))
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return empty, err
	}
	if err == nil {
		build.State, build.SnapshotID = "ready", snapshot.ID.Snapshot
		target.Current = snapshot.ID.Snapshot
	}
	if _, err := s.db.Collection(graphBuildCollection).InsertOne(ctx, build); err != nil {
		return empty, err
	}
	target.Desired = build.ID.Build
	_, err = s.db.Collection(graphTargetCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: target.ID}}, target, options.Replace().SetUpsert(true))
	return build.runtimeBuild(), err
}

// ReadRuntimeGraphBuild returns a prepared build to the current Owner.
func (s *Store) ReadRuntimeGraphBuild(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, id string) (storage.GraphBuild, error) {
	var empty storage.GraphBuild
	buildID, err := checkedGraphBuildID(ref, id)
	if err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.GraphBuild, error) {
		row, err := s.readOwnedGraphBuild(ctx, ref.ProjectKey, credential, buildID)
		return row.runtimeBuild(), err
	})
}

func (s *Store) readOwnedGraphBuild(ctx context.Context, key storage.ProjectKey, credential string, id graphBuildID) (graphBuildDocument, error) {
	actor, _, err := s.readAuthorizedProject(ctx, key, credential)
	if err != nil {
		return graphBuildDocument{}, err
	}
	if !actor.Owner {
		return graphBuildDocument{}, fault("FORBIDDEN", "Owner access is required.")
	}
	return s.readGraphBuild(ctx, id)
}

// FailRuntimeGraph records a failure only while the prepared build is active.
func (s *Store) FailRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, id string, in storage.GraphBuildFailure) (storage.GraphBuild, error) {
	var empty storage.GraphBuild
	buildID, err := checkedGraphBuildID(ref, id)
	if err != nil {
		return empty, err
	}
	if !validGraphFailure(in.Code) {
		return empty, fault("VALIDATION", "Unknown graph build failure code.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(ref.ProjectKey), in.RequestID, func(ctx context.Context, _ bool) (storage.GraphBuild, error) {
		owner, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: ref.Tenant}, publicRepositoryRef(buildID.Repository), id, func() (storage.GraphBuild, error) {
			row, err := s.readGraphBuild(ctx, buildID)
			if err != nil || row.State != "building" {
				return row.runtimeBuild(), err
			}
			row.State, row.FailureCode = "failed", in.Code
			if err := s.saveGraphBuildState(ctx, row); err != nil {
				return empty, err
			}
			if in.RequestID != "" {
				err = s.appendLeaseEvent(ctx, &project, "", owner.ID, storage.GraphBuildFailedEvent, "failed")
			}
			return row.runtimeBuild(), err
		})
	})
}

func (s *Store) saveGraphBuildState(ctx context.Context, row graphBuildDocument) error {
	result, err := s.db.Collection(graphBuildCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: row.ID}}, row)
	if err == nil && result.MatchedCount != 1 {
		return errors.New("MongoDB graph build disappeared during a fenced update")
	}
	return err
}

func checkedGraphBuildID(ref storage.RuntimeRepositoryRef, id string) (graphBuildID, error) {
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return graphBuildID{}, err
	}
	if !identifier.MatchString(id) {
		return graphBuildID{}, fault("VALIDATION", "Supply a valid graph build identifier.")
	}
	return graphBuildID{Repository: runtimeRepositoryID(ref), Build: id}, nil
}

func validGraphFailure(code string) bool {
	return code == "indexer_failed" || code == "invalid_artifact"
}
