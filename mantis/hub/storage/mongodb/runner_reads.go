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

// ResumeRunnerDispatch allows the original worker credential to reconcile its manual request.
func (s *Store) ResumeRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, credential string) (storage.Dispatch, error) {
	var empty storage.Dispatch
	if !validRunnerRef(ref) {
		return empty, fault("VALIDATION", "Supply a valid Runner dispatch.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.Dispatch, error) {
		actor, project, _, err := s.fenceWorkerProject(ctx, ref.ProjectKey, credential)
		if err != nil {
			return empty, err
		}
		row, err := s.readRunnerDispatch(ctx, runnerRefID(ref))
		if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && !matchesManualDispatch(row, actor, credential)) {
			return empty, fault("NOT_FOUND", "Manual dispatch not found for this Agent.")
		}
		if err != nil || row.Value.Terminal() || row.Value.CancelRequested {
			return row.Value, err
		}
		task, err := s.readClaimTask(ctx, project.ID, row.Value.TaskID)
		if err != nil {
			return empty, err
		}
		if !row.ownsTask(task) || !heldBy(task.Value, row.Agent, project.LeaseClock) {
			return empty, fault("LEASE_LOST", "The Runner dispatch no longer owns an active task lease.")
		}
		return row.Value, nil
	})
}

func matchesManualDispatch(row runnerDispatch, actor storage.RuntimeActor, credential string) bool {
	return !row.Value.Automatic && row.Agent == actor.ID && row.CredentialDigest == digestCredential(credential)
}

func canDispatchRunner(actor storage.RuntimeActor) bool {
	return !actor.Owner && !actor.Reviewer && (actor.Scope == "write" || actor.Scope == "admin")
}

func (s *Store) ReadRunnerDispatchLink(ctx context.Context, ref storage.RunnerDispatchRef, credential string) (storage.Dispatch, error) {
	if !validRunnerRef(ref) {
		return storage.Dispatch{}, fault("VALIDATION", "Supply a valid Runner dispatch.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.Dispatch, error) {
		if _, _, err := s.readAuthorizedProject(ctx, ref.ProjectKey, credential); err != nil {
			return storage.Dispatch{}, err
		}
		row, err := s.readRunnerDispatch(ctx, runnerRefID(ref))
		if errors.Is(err, mongo.ErrNoDocuments) {
			return storage.Dispatch{}, fault("NOT_FOUND", "Dispatch not found.")
		}
		return row.Value, err
	})
}

// ReadRunnerTaskDispatch returns the latest execution for the authorized task.
func (s *Store) ReadRunnerTaskDispatch(ctx context.Context, in storage.TaskAccess) (storage.RunnerTaskDispatch, error) {
	var empty storage.RunnerTaskDispatch
	if err := validateTaskAccess(in); err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RunnerTaskDispatch, error) {
		actor, project, err := s.readAuthorizedProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return empty, err
		}
		task, err := s.readClaimTask(ctx, project.ID, in.TaskID)
		if err != nil {
			return empty, err
		}
		out := storage.RunnerTaskDispatch{Targets: []storage.DispatchBinding{}}
		if canDispatchRunner(actor) {
			out.Targets, err = s.listRunnerTargets(ctx, project.ID)
			if err != nil {
				return empty, err
			}
		}
		return s.readLatestTaskExecution(ctx, actor, in, task, out)
	})
}

func (s *Store) listRunnerTargets(ctx context.Context, project projectID) ([]storage.DispatchBinding, error) {
	filter := append(projectTaskFilter(project), bson.E{Key: "value.enabled", Value: true})
	query := options.Find().SetSort(bson.D{{Key: "value.workflowid", Value: 1}, {Key: "value.runnerid", Value: 1}, {Key: "_id.binding", Value: 1}})
	rows, err := findRuntimeRows[runnerBinding](ctx, s.db.Collection(runnerBindingCollection), filter, query)
	if err != nil {
		return nil, err
	}
	out := make([]storage.DispatchBinding, 0, len(rows))
	for _, binding := range rows {
		if !validStoredBinding(binding, project) || !binding.Value.Enabled {
			return nil, errors.New("MongoDB Runner target has invalid coordinates")
		}
		out = append(out, binding.Value)
	}
	return out, nil
}

func (s *Store) readLatestTaskExecution(ctx context.Context, actor storage.RuntimeActor, in storage.TaskAccess, task taskDocument,
	out storage.RunnerTaskDispatch) (storage.RunnerTaskDispatch, error) {
	filter := append(projectTaskFilter(task.ID.Scope), bson.E{Key: "value.taskid", Value: task.ID.Task})
	query := options.FindOne().SetSort(bson.D{{Key: "value.attempt", Value: -1}})
	var row runnerDispatch
	err := s.db.Collection(runnerDispatchCollection).FindOne(ctx, filter, query).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if row.ID.Scope != task.ID.Scope || row.Value.TaskID != task.ID.Task || !identifier.MatchString(row.ID.Request) || row.Value.Target == nil {
		return out, errors.New("MongoDB latest Runner dispatch has invalid coordinates")
	}
	out.Dispatch, out.RequestID, out.Evidence = &row.Value, row.ID.Request, row.Evidence
	if row.Value.Terminal() || row.Value.CancelRequested || !canDispatchRunner(actor) || !matchesManualDispatch(row, actor, in.Credential) || !row.ownsTask(task) {
		return out, nil
	}
	active := append(activeRuntimeLeaseFilter(task.ID.Scope, actor.ID), bson.E{Key: "_id.task", Value: task.ID.Task})
	err = s.db.Collection(taskCollection).FindOne(ctx, active, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	out.CanResume = err == nil
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = nil
	}
	return out, err
}

func (s *Store) ListRuntimeRunnerTargets(ctx context.Context, key storage.ProjectKey, credential string) ([]storage.DispatchBinding, error) {
	if !validProjectKey(key) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.DispatchBinding, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return nil, err
		}
		return s.listRunnerTargets(ctx, project.ID)
	})
}

// ListRuntimeDispatches returns the latest execution summary per authorized task.
func (s *Store) ListRuntimeDispatches(ctx context.Context, key storage.ProjectKey, credential string) ([]storage.RuntimeProjectDispatch, error) {
	if !validProjectKey(key) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimeProjectDispatch, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return nil, err
		}
		return s.listProjectRunnerSummaries(ctx, project.ID)
	})
}

func (s *Store) listProjectRunnerSummaries(ctx context.Context, project projectID) ([]storage.RuntimeProjectDispatch, error) {
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: projectTaskFilter(project)}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "value.taskid", Value: -1}, {Key: "value.attempt", Value: -1}}}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$value.taskid"}, {Key: "row", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}}}}},
	}
	type latest struct {
		Row runnerDispatch
	}
	grouped, err := aggregateRuntimeRows[latest](ctx, s.db.Collection(runnerDispatchCollection), pipeline)
	if err != nil || len(grouped) == 0 {
		return nil, err
	}
	byTask := make(map[string]runnerDispatch, len(grouped))
	for _, row := range grouped {
		if row.Row.ID.Scope != project || row.Row.Value.Target == nil {
			return nil, errors.New("MongoDB Runner dispatch is outside this project")
		}
		byTask[row.Row.Value.TaskID] = row.Row
	}
	tasks, err := s.listRuntimeTaskSummaries(ctx, project, "")
	if err != nil {
		return nil, err
	}
	out := make([]storage.RuntimeProjectDispatch, 0, len(grouped))
	for _, task := range tasks {
		if row, ok := byTask[task.ID]; ok {
			d := row.Value
			out = append(out, storage.RuntimeProjectDispatch{RequestID: row.ID.Request, SpecKey: task.Key,
				Dispatch: storage.Dispatch{TaskID: task.ID, Title: task.Title, Attempt: d.Attempt, Status: d.Status, RunID: d.RunID,
					Target: d.Target, ReleasePending: d.ReleasePending, CancelRequested: d.CancelRequested, Automatic: d.Automatic}})
		}
	}
	return out, nil
}
