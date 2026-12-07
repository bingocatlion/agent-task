// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type ruleSetBindingID struct {
	Scope      projectID `bson:",inline"`
	Repository string    `bson:"repository"`
	Slug       string    `bson:"slug"`
}

type ruleSetBindingDocument struct {
	ID            ruleSetBindingID `bson:"_id"`
	PinnedRelease *int             `bson:"pinned_release,omitempty"`
	Priority      int              `bson:"priority"`
}

// SetRuntimeRuleBinding serializes pinning or following with releases of the same rule set.
func (s *Store) SetRuntimeRuleBinding(ctx context.Context, tenant, token string, in storage.RuleSetBinding, remove bool) (storage.RuleSetBinding, error) {
	var empty storage.RuleSetBinding
	key := storage.ProjectKey{Tenant: tenant, Project: in.Project}
	setID := ruleSetID{Tenant: tenant, Slug: in.RuleSet}
	if !setID.valid() || !validProjectKey(key) || (in.RepositoryID != "" && !identifier.MatchString(in.RepositoryID)) ||
		(in.PinnedRelease != nil && *in.PinnedRelease < 1) {
		return empty, fault("VALIDATION", "Supply a rule set and valid project, repository and optional pinned release.")
	}
	binding := in.BindingValue()
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runCredentialMutationWithReceiptLookup(ctx, s, tenantWriteScope(tenant), in.RequestID, func(ctx context.Context) (storage.RuleSetBinding, error) {
		actor, err := s.fenceRuleOwner(ctx, tenant, token)
		if err != nil {
			return empty, err
		}
		set, err := s.fenceRuleSet(ctx, setID)
		if err != nil {
			return empty, err
		}
		p, err := s.fenceLeaseProject(ctx, key)
		if err != nil {
			return empty, err
		}
		if p.ID != keyForProject(key) {
			return empty, errors.New("MongoDB returned an invalid rule binding project")
		}
		if in.RepositoryID != "" {
			_, err := s.readRepositoryBinding(ctx, repositoryID{Scope: p.ID, Repo: in.RepositoryID})
			if errors.Is(err, mongo.ErrNoDocuments) {
				return empty, fault("NOT_FOUND", "Repository not found in this project.")
			}
			if err != nil {
				return empty, err
			}
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: tenant}, remove, func() (storage.RuleSetBinding, error) {
			row := ruleSetBindingDocument{ID: ruleSetBindingID{Scope: p.ID, Repository: in.RepositoryID, Slug: in.RuleSet},
				PinnedRelease: in.PinnedRelease, Priority: in.Priority}
			changed, err := s.saveRuleSetBinding(ctx, set, row, in.Expected, remove)
			if err != nil || !changed {
				return binding, err
			}
			return binding, s.appendLeaseEvent(ctx, &p, "", actor.ID, "project.rules_changed", in.RuleSet)
		})
	})
}

func (s *Store) saveRuleSetBinding(ctx context.Context, set ruleSetDocument, row ruleSetBindingDocument,
	expected *storage.RuleSetBindingExpectation, remove bool) (bool, error) {
	collection := s.db.Collection(ruleSetBindingCollection)
	filter := bson.D{{Key: "_id", Value: row.ID}}
	var prior ruleSetBindingDocument
	err := collection.FindOne(ctx, filter).Decode(&prior)
	found := err == nil
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return false, err
	}
	if found && (prior.ID != row.ID || (prior.PinnedRelease != nil && *prior.PinnedRelease < 1)) {
		return false, errors.New("MongoDB returned an invalid rule set binding")
	}
	if expected != nil && (expected.Exists != found || (found &&
		(expected.Priority != prior.Priority || !samePinnedRuleRelease(expected.PinnedRelease, prior.PinnedRelease)))) {
		return false, fault("VERSION_CONFLICT", "The rule set binding changed. Read it before editing.")
	}
	if remove {
		if !found {
			return false, nil
		}
		result, err := collection.DeleteOne(ctx, filter)
		return err == nil && result.DeletedCount == 1, err
	}
	version := set.LatestRelease
	if row.PinnedRelease != nil {
		version = *row.PinnedRelease
	}
	if version < 1 || version > set.LatestRelease {
		return false, fault("NOT_FOUND", "Requested rule set release not found.")
	}
	if found && prior.Priority == row.Priority && samePinnedRuleRelease(row.PinnedRelease, prior.PinnedRelease) {
		return false, nil
	}
	_, err = s.findRuleRelease(ctx, set.ID, "_id.release", version, set.LatestRelease)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, fault("NOT_FOUND", "Requested rule set release not found.")
	}
	if err != nil {
		return false, err
	}
	_, err = collection.ReplaceOne(ctx, filter, row, options.Replace().SetUpsert(true))
	return err == nil, err
}

func samePinnedRuleRelease(a, b *int) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
