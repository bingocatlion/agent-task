// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const repositoryEntries = "execution_repositories"

var _ repositorystore.Store = (*RepositoriesRepo)(nil)

type RepositoriesRepo struct {
	db *mongo.Database
}

func OpenRepositoriesRepo(ctx context.Context, db *mongo.Database) (*RepositoriesRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &RepositoriesRepo{db: db}, nil
}

type repositoryDoc struct {
	ID        string `bson:"_id"`
	ProjectID string `bson:"project_id"`
	Name      string `bson:"name"`
	Payload   []byte `bson:"payload"`
}

func (doc repositoryDoc) definition() (domain.Repository, error) {
	var repo domain.Repository
	if err := json.Unmarshal(doc.Payload, &repo); err != nil || repo.ID != doc.ID || repo.ProjectID != doc.ProjectID {
		return domain.Repository{}, errors.New("invalid stored execution repository")
	}
	return domain.PublicRepository(repo), nil
}

func readRepository(ctx context.Context, db *mongo.Database, id string) (domain.Repository, error) {
	var doc repositoryDoc
	if err := db.Collection(repositoryEntries).FindOne(ctx, idFilter(id)).Decode(&doc); err != nil {
		return domain.Repository{}, err
	}
	return doc.definition()
}

func (r *RepositoriesRepo) Repository(id string) (domain.Repository, bool) {
	repo, found, _ := r.FindRepository(context.Background(), id)
	return repo, found
}

func (r *RepositoriesRepo) FindRepository(ctx context.Context, id string) (domain.Repository, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	repo, err := readRepository(ctx, r.db, id)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Repository{}, false, nil
	}
	return repo, err == nil, err
}

func (r *RepositoriesRepo) Repositories() []domain.Repository {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	order := bson.D{{Key: "project_id", Value: 1}, {Key: "name", Value: 1}, {Key: "_id", Value: 1}}
	cursor, err := r.db.Collection(repositoryEntries).Find(ctx, bson.D{}, options.Find().SetSort(order))
	if err != nil {
		return []domain.Repository{}
	}
	var docs []repositoryDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return []domain.Repository{}
	}
	repos := make([]domain.Repository, 0, len(docs))
	for _, doc := range docs {
		if repo, err := doc.definition(); err == nil {
			repos = append(repos, repo)
		}
	}
	return repos
}

func (r *RepositoriesRepo) DefaultRepository(ctx context.Context, projectID string) (domain.Repository, bool, error) {
	repo, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Repository, error) {
		var doc projectDoc
		if err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(projectID)).Decode(&doc); err != nil {
			return domain.Repository{}, err
		}
		project, err := doc.fullProject()
		if err != nil {
			return domain.Repository{}, err
		}
		if project.ArchivedAt != nil || strings.TrimSpace(project.DefaultRepositoryID) == "" {
			return domain.Repository{}, mongo.ErrNoDocuments
		}
		repo, err := readRepository(ctx, r.db, project.DefaultRepositoryID)
		if err == nil && repo.ProjectID != projectID {
			return domain.Repository{}, mongo.ErrNoDocuments
		}
		return repo, err
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Repository{}, false, nil
	}
	return repo, err == nil, err
}

// Project documents are the write fences for defaults, ownership, archive and
// any repository in that scope. A move takes both project locks in ID order.
func (r *RepositoriesRepo) lockRepositoryProjects(ctx context.Context, actor repositorystore.Actor, ids ...string) (map[string]projectDoc, error) {
	slices.Sort(ids)
	projects := &ProjectsRepo{db: r.db}
	out := make(map[string]projectDoc, len(ids))
	for _, id := range ids {
		if id == "" || out[id].ID != "" {
			continue
		}
		doc, err := projects.lockProject(ctx, id, nil)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, apperr.New(apperr.Invalid, "project not found")
		}
		if err != nil {
			return nil, err
		}
		project, err := doc.fullProject()
		if err != nil {
			return nil, err
		}
		if !actor.Manages(project) {
			return nil, apperr.New(apperr.Forbidden, "项目已归档或当前账户无权管理仓库")
		}
		out[id] = doc
	}
	return out, nil
}

func repositoryChanged() error {
	return apperr.New(apperr.Conflict, "仓库已被创建、删除或更改，请刷新后重试")
}

func sameRepository(current, expected domain.Repository) bool {
	return current.ID == expected.ID && current.ProjectID == expected.ProjectID &&
		current.CreatedAt.Equal(expected.CreatedAt) && current.UpdatedAt.Equal(expected.UpdatedAt)
}

func (r *RepositoriesRepo) SaveRepository(ctx context.Context, repo, previous domain.Repository, actor repositorystore.Actor) (domain.Repository, error) {
	if err := repositorystore.Validate(repo, actor.AuthDisabled || actor.PlatformAdmin || previous.LocalPath != "" && previous.LocalPath == repo.LocalPath && previous.CloneURL == repo.CloneURL); err != nil {
		return domain.Repository{}, apperr.New(apperr.Invalid, err.Error())
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Repository, error) {
		next := repo
		projects, err := r.lockRepositoryProjects(ctx, actor, next.ProjectID, previous.ProjectID)
		if err != nil {
			return domain.Repository{}, err
		}
		current, err := readRepository(ctx, r.db, next.ID)
		found := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Repository{}, err
		}
		if found != (previous.ID != "") || (found && !sameRepository(current, previous)) {
			return domain.Repository{}, repositoryChanged()
		}
		if !actor.AuthDisabled && !actor.PlatformAdmin && next.LocalPath != current.LocalPath {
			return domain.Repository{}, apperr.New(apperr.Forbidden, "只有平台管理员可以配置本地仓库目录")
		}
		next.CreatedAt = current.CreatedAt
		next.UpdatedAt = laterAssetTime(current.UpdatedAt)
		if !found {
			next.CreatedAt = next.UpdatedAt
		}
		next = domain.PublicRepository(next)
		payload, err := json.Marshal(next)
		if err != nil {
			return domain.Repository{}, errors.New("cannot encode repository settings")
		}
		record := repositoryDoc{ID: next.ID, ProjectID: next.ProjectID, Name: next.Name, Payload: payload}
		collection := r.db.Collection(repositoryEntries)
		if found {
			_, err = collection.ReplaceOne(ctx, idFilter(next.ID), record)
		} else {
			_, err = collection.InsertOne(ctx, record)
		}
		if mongo.IsDuplicateKeyError(err) {
			return domain.Repository{}, repositoryChanged()
		}
		if err == nil && found && current.ProjectID != next.ProjectID {
			err = r.clearProjectDefault(ctx, projects[current.ProjectID], current.ID)
		}
		return next, err
	})
}

func (r *RepositoriesRepo) DeleteScopedRepository(ctx context.Context, previous domain.Repository, actor repositorystore.Actor) error {
	if previous.ID == "" {
		return nil
	}
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		projects, err := r.lockRepositoryProjects(ctx, actor, previous.ProjectID)
		if err != nil {
			return struct{}{}, err
		}
		current, err := readRepository(ctx, r.db, previous.ID)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, err
		}
		if !sameRepository(current, previous) {
			return struct{}{}, repositoryChanged()
		}
		filter := append(idFilter(current.ID), bson.E{Key: "project_id", Value: current.ProjectID})
		if _, err := r.db.Collection(repositoryEntries).DeleteOne(ctx, filter); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, r.clearProjectDefault(ctx, projects[current.ProjectID], current.ID)
	})
	return err
}

func (r *RepositoriesRepo) clearProjectDefault(ctx context.Context, doc projectDoc, id string) error {
	var settings map[string]json.RawMessage
	if err := json.Unmarshal(doc.Payload, &settings); err != nil {
		return errors.New("invalid stored project settings")
	}
	var current string
	if data := settings["defaultRepositoryId"]; len(data) > 0 {
		if err := json.Unmarshal(data, &current); err != nil {
			return errors.New("invalid stored default repository")
		}
	}
	if current != id {
		return nil
	}
	delete(settings, "defaultRepositoryId")
	payload, err := json.Marshal(settings)
	if err != nil {
		return errors.New("cannot encode project settings")
	}
	_, err = r.db.Collection(projectEntries).UpdateOne(ctx, idFilter(doc.ID), setFields(bson.D{
		{Key: "payload", Value: payload}, {Key: "updated_at_ns", Value: time.Now().UnixNano()},
	}))
	return err
}
