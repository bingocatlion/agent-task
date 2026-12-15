// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const projectCredentialEntries = "execution_project_credentials"

var _ projectcredentialstore.Store = (*ProjectCredentialsRepo)(nil)
var _ projectcredentialstore.ActorStore = (*ProjectCredentialsRepo)(nil)

type ProjectCredentialsRepo struct {
	db *mongo.Database
}

func OpenProjectCredentialsRepo(ctx context.Context, db *mongo.Database) (*ProjectCredentialsRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &ProjectCredentialsRepo{db: db}, nil
}

type projectCredentialDoc struct {
	ID          string   `bson:"_id"`
	ProjectID   string   `bson:"project_id"`
	Name        string   `bson:"name"`
	Kind        string   `bson:"kind"`
	Variables   []string `bson:"variables"`
	Disabled    bool     `bson:"disabled"`
	UpdatedAtNS int64    `bson:"updated_at_ns"`
	Ciphertext  []byte   `bson:"ciphertext"`
}

func (doc projectCredentialDoc) metadata() domain.ProjectCredential {
	return domain.ProjectCredential{ID: doc.ID, ProjectID: doc.ProjectID, Name: doc.Name, Kind: doc.Kind,
		Variables: doc.Variables, Disabled: doc.Disabled, UpdatedAt: time.Unix(0, doc.UpdatedAtNS).UTC()}
}

func (r *ProjectCredentialsRepo) authorize(ctx context.Context, projectID string, actor *projectcredentialstore.Actor, lock, manage bool) error {
	projection := append(projectMembershipProjection(), bson.E{Key: "archived_at_ns", Value: 1})
	var doc projectDoc
	var err error
	if lock {
		doc, err = (&ProjectsRepo{db: r.db}).lockProject(ctx, projectID, projection)
	} else {
		err = r.db.Collection(projectEntries).FindOne(ctx, idFilter(projectID), options.FindOne().SetProjection(projection)).Decode(&doc)
	}
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return err
	}
	if doc.ID == "" || doc.ArchivedAtNS != nil {
		return projectcredentialstore.ErrUnavailable
	}
	if actor != nil {
		admin, err := r.currentPlatformAdmin(ctx, *actor)
		if err != nil {
			return err
		}
		use, canManage := domain.ProjectCredentialAccess(doc.membership(), actor.UserID, admin)
		if !use || (manage && !canManage) {
			return projectcredentialstore.ErrForbidden
		}
	}
	return nil
}

func (r *ProjectCredentialsRepo) currentPlatformAdmin(ctx context.Context, actor projectcredentialstore.Actor) (bool, error) {
	if actor.AllowlistedAdmin || !actor.PlatformAdmin {
		return actor.AllowlistedAdmin, nil
	}
	var account accountDoc
	opts := options.FindOne().SetProjection(bson.D{{Key: "platform_role", Value: 1}})
	err := r.db.Collection(accountEntries).FindOne(ctx, idFilter(actor.UserID), opts).Decode(&account)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil && domain.IsPlatformAdmin(account.user()), err
}

func (r *ProjectCredentialsRepo) ProjectCredentials(ctx context.Context, projectID string) ([]domain.ProjectCredential, error) {
	return r.list(ctx, projectID, nil)
}

func (r *ProjectCredentialsRepo) ProjectCredentialsForActor(ctx context.Context, projectID string, actor projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	return r.list(ctx, projectID, &actor)
}

func (r *ProjectCredentialsRepo) list(ctx context.Context, projectID string, actor *projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.ProjectCredential, error) {
		if err := r.authorize(ctx, projectID, actor, false, false); err != nil {
			return nil, err
		}
		docs, err := r.find(ctx, bson.D{{Key: "project_id", Value: projectID}}, false)
		if err != nil {
			return nil, err
		}
		return credentialMetadata(docs), nil
	})
}

func (r *ProjectCredentialsRepo) SaveProjectCredential(ctx context.Context, projectID, id string, create bool, input domain.ProjectCredentialInput) (domain.ProjectCredential, error) {
	return r.save(ctx, projectID, id, create, input, nil)
}

func (r *ProjectCredentialsRepo) SaveProjectCredentialForActor(ctx context.Context, projectID, id string, create bool, input domain.ProjectCredentialInput, actor projectcredentialstore.Actor) (domain.ProjectCredential, error) {
	return r.save(ctx, projectID, id, create, input, &actor)
}

func projectCredentialFilter(projectID, id string) bson.D {
	return append(idFilter(id), bson.E{Key: "project_id", Value: projectID})
}

func (r *ProjectCredentialsRepo) save(ctx context.Context, projectID, id string, create bool, input domain.ProjectCredentialInput, actor *projectcredentialstore.Actor) (domain.ProjectCredential, error) {
	if id == "" {
		return domain.ProjectCredential{}, projectcredentialstore.ErrUnavailable
	}
	if err := input.Validate(); err != nil {
		return domain.ProjectCredential{}, err
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.ProjectCredential, error) {
		if err := r.authorize(ctx, projectID, actor, true, true); err != nil {
			return domain.ProjectCredential{}, err
		}
		box, err := projectcredentialstore.Cipher()
		if err != nil {
			return domain.ProjectCredential{}, err
		}
		credentials := r.db.Collection(projectCredentialEntries)
		filter := projectCredentialFilter(projectID, id)
		var previous projectCredentialDoc
		if !create {
			if err := credentials.FindOne(ctx, filter).Decode(&previous); err != nil {
				if errors.Is(err, mongo.ErrNoDocuments) {
					err = projectcredentialstore.ErrUnavailable
				}
				return domain.ProjectCredential{}, err
			}
		}
		variables, ciphertext, err := projectcredentialstore.Seal(box, projectID, id, input, previous.Ciphertext)
		if err != nil {
			return domain.ProjectCredential{}, err
		}
		doc := projectCredentialDoc{ID: id, ProjectID: projectID, Name: strings.TrimSpace(input.Name), Kind: input.Kind,
			Variables: variables, Disabled: input.Disabled, UpdatedAtNS: time.Now().UnixNano(), Ciphertext: ciphertext}
		if create {
			_, err = credentials.InsertOne(ctx, doc)
		} else {
			_, err = credentials.ReplaceOne(ctx, filter, doc)
		}
		if mongo.IsDuplicateKeyError(err) {
			err = projectcredentialstore.ErrName
		}
		if err != nil {
			return domain.ProjectCredential{}, err
		}
		return doc.metadata(), nil
	})
}

func (r *ProjectCredentialsRepo) DeleteProjectCredential(ctx context.Context, projectID, id string) error {
	return r.delete(ctx, projectID, id, nil)
}

func (r *ProjectCredentialsRepo) DeleteProjectCredentialForActor(ctx context.Context, projectID, id string, actor projectcredentialstore.Actor) error {
	return r.delete(ctx, projectID, id, &actor)
}

func (r *ProjectCredentialsRepo) delete(ctx context.Context, projectID, id string, actor *projectcredentialstore.Actor) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		if err := r.authorize(ctx, projectID, actor, true, true); err != nil {
			return struct{}{}, err
		}
		result, err := r.db.Collection(projectCredentialEntries).DeleteOne(ctx, projectCredentialFilter(projectID, id))
		if err == nil && result.DeletedCount != 1 {
			err = projectcredentialstore.ErrUnavailable
		}
		return struct{}{}, err
	})
	return err
}

func (r *ProjectCredentialsRepo) find(ctx context.Context, filter bson.D, includeValues bool) ([]projectCredentialDoc, error) {
	opts := options.Find().SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}})
	if !includeValues {
		opts.SetProjection(bson.D{{Key: "ciphertext", Value: 0}})
	}
	cursor, err := r.db.Collection(projectCredentialEntries).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var docs []projectCredentialDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	return docs, nil
}

func credentialMetadata(docs []projectCredentialDoc) []domain.ProjectCredential {
	items := make([]domain.ProjectCredential, 0, len(docs))
	for _, doc := range docs {
		items = append(items, doc.metadata())
	}
	return items
}

func (r *ProjectCredentialsRepo) selectCredentials(ctx context.Context, projectID string, ids []string, actor *projectcredentialstore.Actor, strict, includeValues bool) ([]projectCredentialDoc, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if err := projectcredentialstore.BindingIDs(ids); err != nil {
		return nil, err
	}
	read := func(ctx context.Context) ([]projectCredentialDoc, error) {
		if err := r.authorize(ctx, projectID, actor, false, false); err != nil {
			return nil, err
		}
		filter := bson.D{{Key: "project_id", Value: projectID}, {Key: "disabled", Value: false},
			{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
		docs, err := r.find(ctx, filter, includeValues)
		if err == nil && strict && len(docs) != len(ids) {
			err = projectcredentialstore.ErrUnavailable
		}
		return docs, err
	}
	if mongo.SessionFromContext(ctx) != nil {
		return read(ctx)
	}
	return transaction(ctx, r.db.Client(), read)
}

// ValidateWorkflowCredentialBindings checks names without decrypting ciphertext.
// The caller's catalog transaction supplies the shared project/credential view.
func (r *ProjectCredentialsRepo) ValidateWorkflowCredentialBindings(ctx context.Context, workflow domain.WorkflowDefinition) error {
	_, err := r.ProjectCredentialVariableNames(ctx, workflow.ProjectID, workflow.ProjectCredentialIDs)
	return err
}

func (r *ProjectCredentialsRepo) ProjectCredentialVariableNames(ctx context.Context, projectID string, ids []string) ([]string, error) {
	return r.names(ctx, projectID, ids, nil)
}

func (r *ProjectCredentialsRepo) ProjectCredentialVariableNamesForActor(ctx context.Context, projectID string, ids []string, actor projectcredentialstore.Actor) ([]string, error) {
	return r.names(ctx, projectID, ids, &actor)
}

func (r *ProjectCredentialsRepo) names(ctx context.Context, projectID string, ids []string, actor *projectcredentialstore.Actor) ([]string, error) {
	docs, err := r.selectCredentials(ctx, projectID, ids, actor, true, false)
	if err != nil {
		return nil, err
	}
	return projectcredentialstore.VariableNames(credentialMetadata(docs))
}

func (r *ProjectCredentialsRepo) AvailableProjectCredentialMetadata(ctx context.Context, projectID string, ids []string) ([]domain.ProjectCredential, error) {
	return r.available(ctx, projectID, ids, nil)
}

func (r *ProjectCredentialsRepo) AvailableProjectCredentialMetadataForActor(ctx context.Context, projectID string, ids []string, actor projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	return r.available(ctx, projectID, ids, &actor)
}

func (r *ProjectCredentialsRepo) available(ctx context.Context, projectID string, ids []string, actor *projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	docs, err := r.selectCredentials(ctx, projectID, ids, actor, false, false)
	if err != nil {
		return nil, err
	}
	items := credentialMetadata(docs)
	_, err = projectcredentialstore.VariableNames(items)
	return items, err
}

func (r *ProjectCredentialsRepo) ResolveProjectCredentialEnv(ctx context.Context, projectID string, ids []string) (map[string]string, error) {
	return r.resolve(ctx, projectID, ids, nil, true)
}

func (r *ProjectCredentialsRepo) ResolveAvailableProjectCredentialEnv(ctx context.Context, projectID string, ids []string) (map[string]string, error) {
	return r.resolve(ctx, projectID, ids, nil, false)
}

func (r *ProjectCredentialsRepo) ResolveProjectCredentialEnvForActor(ctx context.Context, projectID string, ids []string, actor projectcredentialstore.Actor, strict bool) (map[string]string, error) {
	return r.resolve(ctx, projectID, ids, &actor, strict)
}

func (r *ProjectCredentialsRepo) resolve(ctx context.Context, projectID string, ids []string, actor *projectcredentialstore.Actor, strict bool) (map[string]string, error) {
	docs, err := r.selectCredentials(ctx, projectID, ids, actor, strict, true)
	if err != nil {
		return nil, err
	}
	rows := make([]projectcredentialstore.SealedCredential, 0, len(docs))
	for _, doc := range docs {
		rows = append(rows, projectcredentialstore.SealedCredential{Metadata: doc.metadata(), Ciphertext: doc.Ciphertext})
	}
	return projectcredentialstore.Environment(rows)
}
