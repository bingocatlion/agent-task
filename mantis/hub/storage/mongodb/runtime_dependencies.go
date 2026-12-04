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

type dependencyEdge struct {
	ID       dependencyID `bson:"_id"`
	Source   string       `bson:"source,omitempty"`
	Disabled bool         `bson:"disabled,omitempty"`
}

func activeDependencyFilter(project projectID) bson.D {
	return append(projectTaskFilter(project), bson.E{Key: "disabled", Value: bson.D{{Key: "$ne", Value: true}}})
}

func (s *Store) readDependencyEdges(ctx context.Context, filter bson.D, query *options.FindOptionsBuilder) ([]dependencyEdge, error) {
	return findRuntimeRows[dependencyEdge](ctx, s.db.Collection(dependencyCollection), filter, query)
}

func (s *Store) hydrateRuntimeDependencies(ctx context.Context, project projectState, rows []storage.RuntimeTask) error {
	if len(rows) == 0 {
		return nil
	}
	tasks := make(map[string]*storage.RuntimeTask, len(rows))
	ids := make([]string, 0, len(rows))
	for i := range rows {
		row := &rows[i]
		if row.ID == "" || tasks[row.ID] != nil {
			return errors.New("MongoDB task view has invalid or duplicate task IDs")
		}
		row.Dependencies = nil
		tasks[row.ID] = row
		ids = append(ids, row.ID)
	}
	filter := append(activeDependencyFilter(project.ID), bson.E{Key: "_id.task", Value: bson.D{{Key: "$in", Value: ids}}})
	edges, err := s.readDependencyEdges(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.task", Value: 1}, {Key: "_id.prerequisite", Value: 1}}))
	if err != nil {
		return err
	}
	prerequisites, err := s.loadRuntimePrerequisites(ctx, project.ID, tasks, edges)
	if err != nil {
		return err
	}
	for _, edge := range edges {
		target := tasks[edge.ID.TaskRef.Task]
		prerequisite := prerequisites[edge.ID.Prerequisite]
		if edge.ID.TaskRef.Scope != project.ID || target == nil || prerequisite.ID == "" {
			return errors.New("MongoDB task dependency has invalid coordinates")
		}
		target.Dependencies = append(target.Dependencies, runtimeDependency(prerequisite, project.UnblockOn))
	}
	return nil
}

func (s *Store) loadRuntimePrerequisites(ctx context.Context, project projectID, tasks map[string]*storage.RuntimeTask, edges []dependencyEdge) (map[string]storage.RuntimeTask, error) {
	out := make(map[string]storage.RuntimeTask)
	needed := make(map[string]bool)
	var ids []taskID
	for _, edge := range edges {
		id := edge.ID.Prerequisite
		if prior := tasks[id]; prior != nil {
			out[id] = *prior
		} else if !needed[id] {
			needed[id] = true
			ids = append(ids, taskID{Scope: project, Task: id})
		}
	}
	if len(ids) == 0 {
		return out, nil
	}
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	query := options.Find().SetProjection(bson.D{{Key: "value.id", Value: 1}, {Key: "value.project", Value: 1},
		{Key: "value.change", Value: 1}, {Key: "value.key", Value: 1}, {Key: "value.title", Value: 1}, {Key: "value.status", Value: 1}})
	rows, err := findRuntimeRows[taskDocument](ctx, s.db.Collection(taskCollection), filter, query)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.ID.Scope != project || row.Value.Project != project.Project || row.ID.Task != row.Value.ID || !needed[row.Value.ID] {
			return nil, errors.New("MongoDB task prerequisite belongs outside the requested task set")
		}
		out[row.Value.ID] = row.Value
	}
	return out, nil
}

func runtimeDependency(row storage.RuntimeTask, unblockOn string) storage.RuntimeDependency {
	return storage.RuntimeDependency{ID: row.ID, Change: row.Change, Key: row.Key, Title: row.Title, Status: row.Status,
		Satisfied: row.Status == "done" || (unblockOn == "review" && row.Status == "review")}
}

// EditRuntimeTaskDependency changes the effective graph while retaining imported provenance.
func (s *Store) EditRuntimeTaskDependency(ctx context.Context, in storage.RuntimeTaskDependencyEdit) (storage.RuntimeTask, error) {
	if !identifier.MatchString(in.PrerequisiteID) {
		return storage.RuntimeTask{}, fault("VALIDATION", "A valid prerequisite ID is required.")
	}
	if in.TaskID == in.PrerequisiteID {
		return storage.RuntimeTask{}, dependencyCycle()
	}
	kind := "dependency_removed"
	if in.Enabled {
		kind = "dependency_added"
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, kind, false,
		func(ctx context.Context, actor storage.RuntimeActor, project *projectState, task *taskDocument) error {
			changed, err := s.setRuntimeDependency(ctx, task.ID, in.PrerequisiteID, in.Enabled)
			if err != nil || !changed {
				return err
			}
			increment := bson.D{{Key: "$inc", Value: bson.D{{Key: "dependency_version", Value: 1}}}}
			if _, err := s.db.Collection(projectCollection).UpdateByID(ctx, project.ID, increment); err != nil {
				return err
			}
			return s.publishTaskEdit(ctx, project, task, actor.ID, kind)
		})
}

func (s *Store) setRuntimeDependency(ctx context.Context, task taskID, prerequisite string, enabled bool) (bool, error) {
	if _, err := s.readClaimTask(ctx, task.Scope, prerequisite); err != nil {
		return false, err
	}
	id := dependencyID{TaskRef: task, Prerequisite: prerequisite}
	var prior dependencyEdge
	err := s.db.Collection(dependencyCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&prior)
	found := err == nil
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return false, err
	}
	if found && prior.ID != id {
		return false, errors.New("MongoDB dependency has invalid coordinates")
	}
	if (found && enabled == !prior.Disabled) || (!found && !enabled) {
		return false, nil
	}
	if enabled {
		if err := s.checkDependencyCycle(ctx, task, prerequisite); err != nil {
			return false, err
		}
	}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "disabled", Value: !enabled}}},
		{Key: "$setOnInsert", Value: bson.D{{Key: "source", Value: "manual"}}}}
	result, err := s.db.Collection(dependencyCollection).UpdateByID(ctx, id, update, options.UpdateOne().SetUpsert(!found && enabled))
	if err == nil && ((found && result.MatchedCount != 1) || (!found && result.UpsertedCount != 1)) {
		err = errors.New("MongoDB dependency changed during the project transaction")
	}
	return err == nil, err
}

func (s *Store) checkDependencyCycle(ctx context.Context, task taskID, prerequisite string) error {
	start := taskID{Scope: task.Scope, Task: prerequisite}
	graph := bson.D{{Key: "from", Value: dependencyCollection}, {Key: "startWith", Value: "$_id.task"},
		{Key: "connectFromField", Value: "_id.prerequisite"}, {Key: "connectToField", Value: "_id.task"},
		{Key: "as", Value: "prerequisites"}, {Key: "restrictSearchWithMatch", Value: activeDependencyFilter(task.Scope)}}
	projectCycle := bson.D{{Key: "_id", Value: 0},
		{Key: "cycle", Value: bson.D{{Key: "$in", Value: bson.A{task.Task, "$prerequisites._id.prerequisite"}}}}}
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.D{{Key: "_id", Value: start}}}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
		bson.D{{Key: "$graphLookup", Value: graph}},
		bson.D{{Key: "$project", Value: projectCycle}},
	}
	cursor, err := s.db.Collection(taskCollection).Aggregate(ctx, pipeline)
	if err != nil {
		return err
	}
	var result []struct{ Cycle bool }
	if err := cursor.All(ctx, &result); err != nil {
		return err
	}
	if len(result) != 1 {
		return errors.New("MongoDB dependency traversal returned an invalid result")
	}
	if result[0].Cycle {
		return dependencyCycle()
	}
	return nil
}

func dependencyCycle() error {
	return fault("DEPENDENCY_CYCLE", "This prerequisite would create a dependency cycle.")
}
