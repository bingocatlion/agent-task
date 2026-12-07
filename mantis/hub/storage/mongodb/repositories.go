// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

const repositoryCollection = "repository_bindings"

type repositoryID struct {
	Scope projectID `bson:",inline"`
	Repo  string    `bson:"repository"`
}

type repositoryBinding struct {
	ID           repositoryID `bson:"_id"`
	Remote       string       `bson:"remote"`
	OpenSpecRoot string       `bson:"openspec_root"`
}

func (repo repositoryBinding) runtimeRepository() storage.RuntimeRepository {
	return storage.RuntimeRepository{ID: repo.ID.Repo, Project: repo.ID.Scope.Project, Remote: repo.Remote, OpenSpecRoot: repo.OpenSpecRoot}
}

func canonicalRemote(remote string) bool {
	https, _ := repoidentity.Remote("https://" + remote + ".git")
	ssh, _ := repoidentity.Remote("ssh://" + remote + ".git")
	return remote != "" && (https == remote || ssh == remote)
}

func (s *Store) readRepositoryBinding(ctx context.Context, id repositoryID) (repositoryBinding, error) {
	var repo repositoryBinding
	err := s.db.Collection(repositoryCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&repo)
	if err == nil && (repo.ID != id || !canonicalRemote(repo.Remote) || !repoidentity.OpenSpecRoot(repo.OpenSpecRoot)) {
		err = errors.New("MongoDB repository binding has invalid coordinates")
	}
	return repo, err
}

// LinkRuntimeRepository preserves a unique immutable binding for a project and checkout.
func (s *Store) LinkRuntimeRepository(ctx context.Context, key storage.ProjectKey, credential string, binding storage.RuntimeRepository) (storage.RuntimeRepository, error) {
	return s.ApplyRuntimeRepositoryLink(ctx, key, credential, storage.RepositoryLinkCommand{Binding: binding})
}

func (s *Store) ApplyRuntimeRepositoryLink(ctx context.Context, key storage.ProjectKey, credential string, cmd storage.RepositoryLinkCommand) (storage.RuntimeRepository, error) {
	var empty storage.RuntimeRepository
	binding := cmd.Binding
	if !identifier.MatchString(key.Tenant) || !identifier.MatchString(key.Project) || binding.Project != key.Project ||
		!identifier.MatchString(binding.ID) || !repoidentity.OpenSpecRoot(binding.OpenSpecRoot) || !canonicalRemote(binding.Remote) {
		return empty, fault("VALIDATION", "Supply valid repository binding coordinates and a canonical Git remote.")
	}
	apply := func(ctx context.Context) (storage.RuntimeRepository, error) {
		actor, project, err := s.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			return empty, err
		}
		return cmd.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, func() (storage.RuntimeRepository, error) {
			linked, created, err := s.linkRuntimeRepository(ctx, project.ID, binding)
			if err == nil && created && cmd.RequestID != "" {
				err = s.appendLeaseEvent(ctx, &project, "", actor.ID, "repository_linked", "")
			}
			return linked, err
		})
	}
	scope := keyForProject(key)
	if cmd.RequestID == "" {
		return runTenantMutation(ctx, s, scope, binding.ID, apply)
	}
	return runTenantMutationWithContendedReceipt(ctx, s, scope, cmd.RequestID, func(ctx context.Context, _ bool) (storage.RuntimeRepository, error) {
		return apply(ctx)
	})
}

func (s *Store) linkRuntimeRepository(ctx context.Context, project projectID, binding storage.RuntimeRepository) (storage.RuntimeRepository, bool, error) {
	var empty storage.RuntimeRepository
	id := repositoryID{Scope: project, Repo: binding.ID}
	filter := append(projectTaskFilter(project), bson.E{Key: "remote", Value: binding.Remote},
		bson.E{Key: "openspec_root", Value: binding.OpenSpecRoot})
	var prior repositoryBinding
	err := s.db.Collection(repositoryCollection).FindOne(ctx, filter).Decode(&prior)
	if err == nil {
		if prior.ID.Scope != project || !identifier.MatchString(prior.ID.Repo) ||
			prior.Remote != binding.Remote || prior.OpenSpecRoot != binding.OpenSpecRoot {
			return empty, false, errors.New("MongoDB repository coordinate points to a different binding")
		}
		return prior.runtimeRepository(), false, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return empty, false, err
	}
	row := repositoryBinding{ID: id, Remote: binding.Remote, OpenSpecRoot: binding.OpenSpecRoot}
	if _, err := s.db.Collection(repositoryCollection).InsertOne(ctx, row); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return empty, false, fault("CONFLICT", "Repository binding ID is already in use.")
		}
		return empty, false, err
	}
	return binding, true, nil
}

// ListRuntimeRepositories exposes only the authorized project's immutable coordinates.
func (s *Store) ListRuntimeRepositories(ctx context.Context, key storage.ProjectKey, credential, id string) ([]storage.RuntimeRepository, error) {
	if !identifier.MatchString(key.Tenant) || !identifier.MatchString(key.Project) || (id != "" && !identifier.MatchString(id)) {
		return nil, fault("VALIDATION", "Supply a valid project and repository binding ID.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimeRepository, error) {
		if _, err := s.fenceActor(ctx, key.Tenant, key.Project, credential); err != nil {
			return nil, err
		}
		project := keyForProject(key)
		if _, err := s.readProject(ctx, project); err != nil {
			return nil, err
		}
		filter := projectTaskFilter(project)
		if id != "" {
			filter = append(filter, bson.E{Key: "_id.repository", Value: id})
		}
		query := options.Find().SetSort(bson.D{{Key: "_id.repository", Value: 1}})
		cursor, err := s.db.Collection(repositoryCollection).Find(ctx, filter, query)
		if err != nil {
			return nil, err
		}
		var rows []repositoryBinding
		if err := cursor.All(ctx, &rows); err != nil {
			return nil, err
		}
		result := make([]storage.RuntimeRepository, 0, len(rows))
		for _, row := range rows {
			if row.ID.Scope != project || !identifier.MatchString(row.ID.Repo) {
				return nil, errors.New("MongoDB repository belongs to a different project")
			}
			result = append(result, row.runtimeRepository())
		}
		return result, nil
	})
}
