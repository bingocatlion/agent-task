// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const repositoryBranchCollection = "repository_branch_inventories"

type repositoryBranchInventory struct {
	ID            repositoryID               `bson:"_id"`
	Version       int64                      `bson:"version"`
	DefaultBranch string                     `bson:"default_branch"`
	Branches      []storage.RepositoryBranch `bson:"branches"`
	ObservedAt    time.Time                  `bson:"observed_at"`
}

// ReadRuntimeBranchInventory returns the current observation filtered by branch access.
func (s *Store) ReadRuntimeBranchInventory(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (storage.RuntimeBranchInventory, error) {
	var empty storage.RuntimeBranchInventory
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeBranchInventory, error) {
		actor, _, err := s.readAuthorizedProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		id := runtimeRepositoryID(ref)
		if err := s.requireRuntimeRepository(ctx, id); err != nil {
			return empty, err
		}
		inventory, err := s.readRepositoryBranchInventory(ctx, id)
		if err != nil || actor.Owner {
			return inventory, err
		}
		policy, err := s.readRepositoryRefPolicy(ctx, id, actor.ID)
		if err != nil {
			return empty, err
		}
		if policy.Mode == "restricted" {
			allowed := make(map[string]bool, len(policy.Grants[actor.ID]))
			for _, branch := range policy.Grants[actor.ID] {
				allowed[branch] = true
			}
			inventory.Branches = slices.DeleteFunc(inventory.Branches, func(branch storage.RepositoryBranch) bool { return !allowed[branch.Name] })
			if !allowed[inventory.DefaultBranch] {
				inventory.DefaultBranch = ""
			}
		}
		return inventory, nil
	})
}

// PublishRuntimeBranchInventory atomically replaces a complete observation.
func (s *Store) PublishRuntimeBranchInventory(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, expected int64, defaultBranch string, branches []storage.RepositoryBranch) (storage.RuntimeBranchInventory, error) {
	return s.PublishRuntimeBranchObservation(ctx, ref, credential, storage.BranchInventoryCommand{
		ExpectedVersion: expected, DefaultBranch: defaultBranch, Branches: branches})
}

// PublishRuntimeBranchObservation uses the project fence for both replay and updates.
func (s *Store) PublishRuntimeBranchObservation(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, in storage.BranchInventoryCommand) (storage.RuntimeBranchInventory, error) {
	var empty storage.RuntimeBranchInventory
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return empty, err
	}
	cmd, err := in.Prepare(ref.RepositoryID)
	if err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(ref.ProjectKey), in.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.RuntimeBranchInventory, error) {
		actor, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		id := runtimeRepositoryID(ref)
		if err := s.requireRuntimeRepository(ctx, id); err != nil {
			return empty, err
		}
		key := projectCommandReceiptID(project.ID, cmd.ReceiptKey(ref.Project))
		if key.Request != "" {
			saved, found, err := readTaskResultReceipt[storage.BranchInventoryReceipt](ctx, s, key, cmd.Fingerprint)
			if err != nil {
				return empty, err
			}
			if found {
				out, err := storage.MatchBranchInventoryReceipt(saved, ref.RepositoryID)
				return out.Inventory, err
			}
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		current, err := s.readRepositoryBranchInventory(ctx, id)
		if err != nil {
			return empty, err
		}
		if current.Version != cmd.ExpectedVersion {
			return empty, fault("VERSION_CONFLICT", "The inventory changed after collection began. Refresh and collect refs again.")
		}
		if current.Version == math.MaxInt64 {
			return empty, errors.New("MongoDB repository branch inventory version is exhausted")
		}
		row := repositoryBranchInventory{ID: id, Version: current.Version + 1, DefaultBranch: cmd.DefaultBranch, Branches: cmd.Branches,
			ObservedAt: project.LeaseClock.UTC().Truncate(time.Millisecond)}
		out, err := s.writeRepositoryBranchInventory(ctx, row)
		if err != nil {
			return empty, err
		}
		if err := s.removeDeletedBranchTargets(ctx, id, current.Branches, cmd.Branches); err != nil || key.Request == "" {
			return out, err
		}
		if err := saveTaskResultReceipt(ctx, s, key, cmd.Fingerprint, storage.BranchInventoryReceipt{Repository: ref.RepositoryID, Inventory: out}); err != nil {
			return empty, err
		}
		return out, s.appendLeaseEvent(ctx, &project, "", actor.ID, "repository_branches_observed", "")
	})
}

// writeRepositoryBranchInventory records the primary's time together with the complete inventory.
func (s *Store) writeRepositoryBranchInventory(ctx context.Context, row repositoryBranchInventory) (storage.RuntimeBranchInventory, error) {
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "version", Value: row.Version}, {Key: "default_branch", Value: row.DefaultBranch},
		{Key: "branches", Value: row.Branches}, {Key: "observed_at", Value: row.ObservedAt}}},
		{Key: "$unset", Value: bson.D{{Key: branchObservedSubmillisField, Value: ""}}}}
	_, err := s.db.Collection(repositoryBranchCollection).UpdateByID(ctx, row.ID, update, options.UpdateOne().SetUpsert(true))
	if err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	return runtimeBranchInventory(row.ID, row)
}

// readRepositoryBranchInventory only requires that the caller has resolved the binding and authority.
func (s *Store) readRepositoryBranchInventory(ctx context.Context, id repositoryID) (storage.RuntimeBranchInventory, error) {
	var row repositoryBranchInventory
	err := s.db.Collection(repositoryBranchCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return storage.RuntimeBranchInventory{Branches: []storage.RepositoryBranch{}}, nil
	}
	if err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	return runtimeBranchInventory(id, row)
}

func runtimeBranchInventory(id repositoryID, row repositoryBranchInventory) (storage.RuntimeBranchInventory, error) {
	if row.ID != id || row.Version <= 0 || row.Branches == nil || row.ObservedAt.IsZero() {
		return storage.RuntimeBranchInventory{}, errors.New("MongoDB repository inventory has invalid coordinates or version")
	}
	at := row.ObservedAt.UTC()
	return storage.RuntimeBranchInventory{Version: row.Version, DefaultBranch: row.DefaultBranch, Branches: row.Branches, ObservedAt: &at}, nil
}

func runtimeRepositoryID(ref storage.RuntimeRepositoryRef) repositoryID {
	return repositoryID{Scope: keyForProject(ref.ProjectKey), Repo: ref.RepositoryID}
}

func validateRuntimeRepositoryRef(ref storage.RuntimeRepositoryRef) error {
	if !validProjectKey(ref.ProjectKey) || !identifier.MatchString(ref.RepositoryID) {
		return fault("VALIDATION", "Supply a valid project and repository binding ID.")
	}
	return nil
}

func (s *Store) requireRuntimeRepository(ctx context.Context, id repositoryID) error {
	_, err := s.readRepositoryBinding(ctx, id)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return fault("NOT_FOUND", "Repository binding not found in the project.")
	}
	return err
}
