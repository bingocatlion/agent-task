// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const repositoryRefPolicyCollection = "repository_ref_policies"

type repositoryRefPolicy struct {
	ID      repositoryID         `bson:"_id"`
	Version int64                `bson:"version"`
	Mode    string               `bson:"mode"`
	Grants  []repositoryRefGrant `bson:"grants"`
}

type repositoryRefGrant struct {
	Agent    string   `bson:"agent"`
	Branches []string `bson:"branches"`
}

func (s *Store) ReplaceRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, policy storage.RuntimeRefPolicy) (storage.RuntimeRefPolicy, error) {
	return s.ApplyRuntimeRefPolicy(ctx, ref, credential, storage.RefPolicyCommand{Policy: policy})
}

// ApplyRuntimeRefPolicy publishes the Owner's grant set, event and any receipt under the same project fence.
func (s *Store) ApplyRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, command storage.RefPolicyCommand) (storage.RuntimeRefPolicy, error) {
	var empty storage.RuntimeRefPolicy
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return empty, err
	}
	fingerprint, err := command.Fingerprint(ref.RepositoryID)
	if err != nil {
		return empty, err
	}
	policy := command.Policy
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	id := runtimeRepositoryID(ref)
	agents := slices.Sorted(maps.Keys(policy.Grants))
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(ref.ProjectKey), command.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.RuntimeRefPolicy, error) {
		actor, project, err := s.fenceOwnerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if err := s.requireRuntimeRepository(ctx, id); err != nil {
			return empty, err
		}
		key := projectCommandReceiptID(project.ID, command.ReceiptKey(ref.Project))
		if key.Request != "" {
			saved, found, err := readTaskResultReceipt[storage.RefPolicyReceipt](ctx, s, key, fingerprint)
			if err != nil {
				return empty, err
			}
			if found {
				return storage.MatchRefPolicyReceipt(saved, ref.RepositoryID)
			}
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		prior, err := s.readRepositoryRefPolicy(ctx, id, "")
		if err != nil {
			return empty, err
		}
		if prior.Version != policy.Version {
			return empty, fault("VERSION_CONFLICT", "Repository ref policy changed. Inspect it before replacing grants.")
		}
		if prior.Version == math.MaxInt64 {
			return empty, errors.New("MongoDB repository ref policy version is exhausted")
		}
		if err := s.validateRefPolicyAgents(ctx, project.ID, agents); err != nil {
			return empty, err
		}
		out, err := s.writeRepositoryRefPolicy(ctx, id, policy, agents)
		if err != nil {
			return empty, err
		}
		if err := s.appendLeaseEvent(ctx, &project, "", actor.ID, "repository.refs.permission", out.Mode); err != nil {
			return empty, err
		}
		if key.Request != "" {
			err = saveTaskResultReceipt(ctx, s, key, fingerprint, storage.RefPolicyReceipt{Repository: ref.RepositoryID, Policy: out})
		}
		return out, err
	})
}

func (s *Store) validateRefPolicyAgents(ctx context.Context, project projectID, agents []string) error {
	if len(agents) == 0 {
		return nil
	}
	filter := append(projectTaskFilter(project), bson.E{Key: "active", Value: true},
		bson.E{Key: "_id.actor", Value: bson.D{{Key: "$in", Value: agents}}})
	query := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}})
	rows, err := findRuntimeRows[managedGrant](ctx, s.db.Collection(grantCollection), filter, query)
	if err != nil {
		return err
	}
	current := make(map[string]bool, len(rows))
	for _, row := range rows {
		if row.ID.Tenant != project.Tenant || row.ID.Project != project.Project {
			return errors.New("MongoDB repository ref grant references an Agent outside the project")
		}
		current[row.ID.Actor] = true
	}
	for _, agent := range agents {
		if !current[agent] {
			return fault("VALIDATION", "Ref grants must refer to Agents in this project.")
		}
	}
	return nil
}

// removeProjectRefGrants removes one Agent's entries while the transaction holds the project fence.
func (s *Store) removeProjectRefGrants(ctx context.Context, project projectID, agent string) error {
	filter := append(projectTaskFilter(project), bson.E{Key: "grants.agent", Value: agent})
	update := bson.D{
		{Key: "$pull", Value: bson.D{{Key: "grants", Value: bson.D{{Key: "agent", Value: agent}}}}},
		{Key: "$inc", Value: bson.D{{Key: "version", Value: int64(1)}}},
	}
	_, err := s.db.Collection(repositoryRefPolicyCollection).UpdateMany(ctx, filter, update)
	return err
}

func (s *Store) writeRepositoryRefPolicy(ctx context.Context, id repositoryID, policy storage.RuntimeRefPolicy, agents []string) (storage.RuntimeRefPolicy, error) {
	out := storage.RuntimeRefPolicy{Version: policy.Version + 1, Mode: policy.Mode, Grants: make(map[string][]string, len(agents))}
	rows := make([]repositoryRefGrant, 0, len(agents))
	for _, agent := range agents {
		ordered := slices.Clone(policy.Grants[agent])
		slices.Sort(ordered)
		out.Grants[agent] = ordered
		rows = append(rows, repositoryRefGrant{Agent: agent, Branches: ordered})
	}
	row := repositoryRefPolicy{ID: id, Version: out.Version, Mode: out.Mode, Grants: rows}
	body, err := bson.Marshal(row)
	if err != nil {
		return storage.RuntimeRefPolicy{}, err
	}
	if len(body) > 15<<20 {
		return storage.RuntimeRefPolicy{}, fault("VALIDATION", "The branch grant set is too large.")
	}
	_, err = s.db.Collection(repositoryRefPolicyCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: id}},
		bson.Raw(body), options.Replace().SetUpsert(true))
	return out, err
}

// ReadRuntimeRefPolicy exposes the full branch ACL only to the project Owner.
func (s *Store) ReadRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (storage.RuntimeRefPolicy, error) {
	var empty storage.RuntimeRefPolicy
	if err := validateRuntimeRepositoryRef(ref); err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeRefPolicy, error) {
		actor, _, err := s.readAuthorizedProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		if !actor.Owner {
			return empty, fault("FORBIDDEN", "Owner access is required.")
		}
		id := runtimeRepositoryID(ref)
		if err := s.requireRuntimeRepository(ctx, id); err != nil {
			return empty, err
		}
		return s.readRepositoryRefPolicy(ctx, id, "")
	})
}

// readRepositoryRefPolicy reads all grants for an Owner or a single Agent's grant.
func (s *Store) readRepositoryRefPolicy(ctx context.Context, id repositoryID, agent string) (storage.RuntimeRefPolicy, error) {
	var row repositoryRefPolicy
	query := options.FindOne()
	if agent != "" {
		projection := bson.D{{Key: "version", Value: 1}, {Key: "mode", Value: 1}, {Key: "grants",
			Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "agent", Value: agent}}}}}}
		query.SetProjection(projection)
	}
	err := s.db.Collection(repositoryRefPolicyCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}, query).Decode(&row)
	out := storage.RuntimeRefPolicy{Mode: "project", Grants: map[string][]string{}}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return out, nil
	}
	if err != nil {
		return storage.RuntimeRefPolicy{}, err
	}
	if row.ID != id || row.Version < 1 || (row.Mode != "project" && row.Mode != "restricted") {
		return storage.RuntimeRefPolicy{}, errors.New("MongoDB repository ref policy has invalid coordinates, mode or version")
	}
	out.Version, out.Mode = row.Version, row.Mode
	for _, grant := range row.Grants {
		if (agent != "" && grant.Agent != agent) || !identifier.MatchString(grant.Agent) || len(grant.Branches) == 0 {
			return storage.RuntimeRefPolicy{}, errors.New("MongoDB repository ref grant has invalid coordinates")
		}
		out.Grants[grant.Agent] = grant.Branches
	}
	return out, nil
}
