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

func validProjectKey(key storage.ProjectKey) bool {
	return identifier.MatchString(key.Tenant) && identifier.MatchString(key.Project)
}

// AuthenticateRuntime resolves a bearer and its current grant in one snapshot.
func (s *Store) AuthenticateRuntime(ctx context.Context, tenant, credential string) (storage.RuntimeActor, error) {
	if !identifier.MatchString(tenant) {
		return storage.RuntimeActor{}, fault("VALIDATION", "Supply a valid tenant.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeActor, error) {
		return lookupRuntimeActor(ctx, tenant, "", credential, s.readAuthority, true)
	})
}

// RuntimeProjects lists the current credential's visible projects in its tenant.
func (s *Store) RuntimeProjects(ctx context.Context, tenant, credential string) ([]storage.RuntimeProject, error) {
	if !identifier.MatchString(tenant) {
		return nil, fault("VALIDATION", "Supply a valid tenant.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimeProject, error) {
		actor, err := lookupRuntimeActor(ctx, tenant, "", credential, s.fence, true)
		if err != nil {
			return nil, err
		}
		if actor.CredentialPolicy != "" {
			return nil, fault("FORBIDDEN", "Project listing requires a project-wide credential.")
		}
		filter := bson.D{{Key: "_id.tenant", Value: tenant}}
		if !actor.Owner {
			filter = append(filter, bson.E{Key: "_id.project", Value: actor.Project})
		}
		query := options.Find().SetSort(bson.D{{Key: "_id.project", Value: 1}})
		projects, err := findRuntimeRows[projectState](ctx, s.db.Collection(projectCollection), filter, query)
		if err != nil {
			return nil, err
		}
		rows := make([]storage.RuntimeProject, 0, len(projects))
		for _, p := range projects {
			if p.ID.Tenant != tenant || (!actor.Owner && p.ID.Project != actor.Project) {
				return nil, errors.New("MongoDB project list has invalid coordinates")
			}
			rows = append(rows, storage.RuntimeProject{ID: p.ID.Project, UnblockOn: p.UnblockOn})
		}
		return rows, nil
	})
}

// CheckRuntimeProjectRead validates the project access used before opening a stream.
func (s *Store) CheckRuntimeProjectRead(ctx context.Context, key storage.ProjectKey, credential string) error {
	if !validProjectKey(key) {
		return fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	_, err := runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (bool, error) {
		_, _, err := s.readAuthorizedProject(ctx, key, credential)
		return err == nil, err
	})
	return err
}

func (s *Store) readAuthorizedProject(ctx context.Context, key storage.ProjectKey, credential string) (storage.RuntimeActor, projectState, error) {
	// Resolve the credential, Agent, grant and project in the same snapshot.
	// An admitted mutation also locks the authority records it relies on.
	actor, err := s.fenceActor(ctx, key.Tenant, key.Project, credential)
	if err != nil {
		return storage.RuntimeActor{}, projectState{}, err
	}
	project, err := s.readProject(ctx, keyForProject(key))
	return actor, project, err
}

// ReadRuntimeTask resolves a scoped task and the current state of its prerequisites.
func (s *Store) ReadRuntimeTask(ctx context.Context, in storage.TaskAccess) (storage.RuntimeTask, error) {
	if err := validateTaskAccess(in); err != nil {
		return storage.RuntimeTask{}, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeTask, error) {
		_, project, err := s.readAuthorizedProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return storage.RuntimeTask{}, err
		}
		return s.readRuntimeTaskView(ctx, project, in.TaskID, 100)
	})
}

type runtimeResumeView struct {
	row  storage.RuntimeTask
	held bool
}

// ReadRuntimeTaskResume returns bounded context and whether the worker is still the active holder.
func (s *Store) ReadRuntimeTaskResume(ctx context.Context, in storage.TaskAccess) (storage.RuntimeTask, bool, error) {
	if err := validateTaskAccess(in); err != nil {
		return storage.RuntimeTask{}, false, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	result, err := runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (runtimeResumeView, error) {
		actor, project, err := s.readAuthorizedProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return runtimeResumeView{}, err
		}
		row, err := s.readRuntimeTaskView(ctx, project, in.TaskID, storage.ResumeContextNoteLimit+1)
		if err != nil {
			return runtimeResumeView{}, err
		}
		out := runtimeResumeView{row: row}
		if actor.Owner || actor.Reviewer || actor.Scope == "read" || row.Holder != actor.ID || row.Status != "doing" {
			return out, nil
		}
		filter := append(activeRuntimeLeaseFilter(project.ID, actor.ID), bson.E{Key: "_id.task", Value: row.ID}, unoccupiedRunnerTask())
		err = s.db.Collection(taskCollection).FindOne(ctx, filter, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
		out.held = err == nil
		if errors.Is(err, mongo.ErrNoDocuments) {
			err = nil
		}
		return out, err
	})
	return result.row, result.held, err
}

func (s *Store) readRuntimeTaskView(ctx context.Context, project projectState, task string, maxNotes int) (storage.RuntimeTask, error) {
	doc, err := s.readClaimTask(ctx, project.ID, task)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	rows := []storage.RuntimeTask{doc.Value}
	if err := s.hydrateRuntimeDependencies(ctx, project, rows); err != nil {
		return storage.RuntimeTask{}, err
	}
	row := rows[0]
	row.Notes = row.Notes[max(0, len(row.Notes)-maxNotes):]
	return row, nil
}

func activeRuntimeLeaseFilter(project projectID, holder any) bson.D {
	return append(projectTaskFilter(project),
		bson.E{Key: "value.holder", Value: holder}, bson.E{Key: "value.status", Value: "doing"},
		bson.E{Key: "value.generation", Value: bson.D{{Key: "$gt", Value: 0}}},
		bson.E{Key: "value.leaseuntil", Value: bson.D{{Key: "$type", Value: "date"}}},
		bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$value.leaseuntil", "$$NOW"}}}})
}

// ListRuntimeTasks returns stable, lightweight task summaries.
func (s *Store) ListRuntimeTasks(ctx context.Context, key storage.ProjectKey, credential, change string) ([]storage.RuntimeTask, error) {
	if !validProjectKey(key) || (change != "" && !identifier.MatchString(change)) {
		return nil, fault("VALIDATION", "Supply a valid project and change.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimeTask, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return nil, err
		}
		return s.listRuntimeTaskSummaries(ctx, project.ID, change)
	})
}

// SnapshotRuntimeProject returns summaries, live dependencies and the cursor from the same snapshot.
func (s *Store) SnapshotRuntimeProject(ctx context.Context, key storage.ProjectKey, credential string) (storage.RuntimeProjectSnapshot, error) {
	if !validProjectKey(key) {
		return storage.RuntimeProjectSnapshot{}, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeProjectSnapshot, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return storage.RuntimeProjectSnapshot{}, err
		}
		rows, err := s.listRuntimeTaskSummaries(ctx, project.ID, "")
		if err != nil {
			return storage.RuntimeProjectSnapshot{}, err
		}
		return storage.RuntimeProjectSnapshot{Tasks: rows, Cursor: project.EventCursor}, s.hydrateRuntimeDependencies(ctx, project, rows)
	})
}

func (s *Store) listRuntimeTaskSummaries(ctx context.Context, project projectID, change string) ([]storage.RuntimeTask, error) {
	filter := projectTaskFilter(project)
	if change != "" {
		filter = append(filter, bson.E{Key: "value.change", Value: change})
	}
	query := options.Find().SetSort(bson.D{{Key: "value.change", Value: 1}, {Key: "position", Value: 1},
		{Key: "ordinal", Value: 1}, {Key: "_id.task", Value: 1}}).
		SetProjection(bson.D{{Key: "value.notes", Value: 0}, {Key: "value.checkpoint", Value: 0}, {Key: "value.dependencies", Value: 0},
			{Key: taskHistoryTimeField, Value: 0}, {Key: "claim_digest", Value: 0}, {Key: "recovery", Value: 0}, {Key: "submission", Value: 0}})
	docs, err := findRuntimeRows[taskDocument](ctx, s.db.Collection(taskCollection), filter, query)
	if err != nil {
		return nil, err
	}
	rows := make([]storage.RuntimeTask, 0, len(docs))
	for _, doc := range docs {
		if doc.ID.Scope != project || doc.Value.Project != project.Project || doc.ID.Task != doc.Value.ID ||
			(change != "" && doc.Value.Change != change) {
			return nil, errors.New("MongoDB task list has invalid coordinates")
		}
		rows = append(rows, doc.Value)
	}
	return rows, nil
}

func findRuntimeRows[T any](ctx context.Context, collection *mongo.Collection, filter bson.D, query *options.FindOptionsBuilder) ([]T, error) {
	cursor, err := collection.Find(ctx, filter, query)
	if err != nil {
		return nil, err
	}
	var rows []T
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}
