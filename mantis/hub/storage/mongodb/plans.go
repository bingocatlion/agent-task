// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type planDocument struct {
	ID            planID      `bson:"_id"`
	Binding       planBinding `bson:",inline"`
	Goal          string      `bson:"goal"`
	Updated       time.Time   `bson:"updated_at"`
	ImportVersion int64       `bson:"import_version,omitempty"`
}

// ImportRuntimePlan reconciles a checklist under the same authority and event fence as the task lifecycle.
func (s *Store) ImportRuntimePlan(ctx context.Context, in storage.RuntimePlanImport) ([]storage.RuntimeTask, error) {
	if !identifier.MatchString(in.Tenant) || !identifier.MatchString(in.Project) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	if err := storage.ValidateRuntimePlanImport(in, true); err != nil {
		return nil, err
	}
	in.Digest = strings.ToLower(in.Digest)
	recoveryKey := in.RequestID
	if recoveryKey == "" {
		recoveryKey = in.Change
	}
	return runTenantMutation(ctx, s, keyForProject(in.ProjectKey), recoveryKey, func(ctx context.Context) ([]storage.RuntimeTask, error) {
		actor, project, err := s.fenceOwnerProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return nil, err
		}
		return in.RecordChecklistImport(ctx, credentialReceipts{store: s, tenant: in.Tenant}, func() ([]storage.RuntimeTask, error) {
			if project.EventCursor == math.MaxInt64 {
				return nil, errors.New("MongoDB project event cursor is exhausted")
			}
			plan, err := s.prepareChecklistPlan(ctx, project, in)
			if err != nil {
				return nil, err
			}
			changes, err := s.prepareChecklistTasks(ctx, project, in, in.RepositoryID != "")
			if err != nil {
				return nil, err
			}
			return s.publishChecklist(ctx, &project, actor.ID, plan, changes)
		})
	})
}

func (s *Store) readChecklistPlan(ctx context.Context, key planID) (planDocument, error) {
	plan := planDocument{ID: key}
	err := s.db.Collection(planCollection).FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&plan)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return plan, err
	}
	if plan.ID != key || plan.ImportVersion < 0 {
		return plan, errors.New("MongoDB checklist plan has invalid coordinates")
	}
	return plan, nil
}

func (s *Store) prepareChecklistPlan(ctx context.Context, project projectState, in storage.RuntimePlanImport) (planDocument, error) {
	plan, err := s.readChecklistPlan(ctx, planID{Scope: project.ID, Change: in.Change})
	if err != nil {
		return plan, err
	}
	return s.prepareChecklistBinding(ctx, project, in, plan)
}

func (s *Store) prepareChecklistBinding(ctx context.Context, project projectState, in storage.RuntimePlanImport, plan planDocument) (planDocument, error) {
	if plan.Binding.RepositoryID != "" && plan.Binding.RepositoryID != in.RepositoryID {
		return plan, fault("CONFLICT", "An existing plan must use its original repository binding.")
	}
	if in.RepositoryID != "" {
		if _, err := s.readRepositoryBinding(ctx, repositoryID{Scope: project.ID, Repo: in.RepositoryID}); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				err = fault("NOT_FOUND", "Repository binding not found in the project.")
			}
			return plan, err
		}
	}
	if in.Goal != "" {
		plan.Goal = in.Goal
	}
	plan.Updated = project.LeaseClock.UTC()
	plan.Binding = planBinding{RepositoryID: in.RepositoryID, SourceSHA256: in.Digest}
	return plan, nil
}

func (s *Store) publishChecklist(ctx context.Context, project *projectState, author string, plan planDocument, changes checklistChanges) ([]storage.RuntimeTask, error) {
	if plan.ImportVersion == math.MaxInt64 || project.EventCursor == math.MaxInt64 {
		return nil, errors.New("MongoDB plan version or event cursor is exhausted")
	}
	if err := s.insertChecklistRows(ctx, changes.created, changes.edges); err != nil {
		return nil, err
	}
	if len(changes.created) != len(changes.tasks) {
		// The source edges above validate import provenance. The response uses
		// the live graph, including manual additions and disabled source edges.
		if err := s.hydrateRuntimeDependencies(ctx, *project, changes.tasks); err != nil {
			return nil, err
		}
	}
	fields := bson.D{{Key: "goal", Value: plan.Goal}, {Key: "updated_at", Value: plan.Updated},
		{Key: "repository_id", Value: plan.Binding.RepositoryID}, {Key: "source_sha256", Value: plan.Binding.SourceSHA256},
		{Key: "import_version", Value: plan.ImportVersion + 1}}
	update := bson.D{{Key: "$set", Value: fields},
		{Key: "$unset", Value: bson.D{{Key: planUpdatedSubmillisField, Value: ""}}}}
	if _, err := s.db.Collection(planCollection).UpdateByID(ctx, plan.ID, update, options.UpdateOne().SetUpsert(true)); err != nil {
		return nil, err
	}
	return changes.tasks, s.appendLeaseEvent(ctx, project, "", author, "plan_imported", "")
}

type checklistChanges struct {
	tasks   []storage.RuntimeTask
	created []taskDocument
	edges   []dependencyEdge
}

// prepareChecklistTasks performs the same provenance checks for preview and apply without writing tasks.
func (s *Store) prepareChecklistTasks(ctx context.Context, project projectState, in storage.RuntimePlanImport, complete bool) (checklistChanges, error) {
	var empty checklistChanges
	filter := append(projectTaskFilter(project.ID), bson.E{Key: "value.source", Value: "openspec"},
		bson.E{Key: "value.change", Value: in.Change})
	existing, err := s.findChecklistTasks(ctx, filter)
	if err != nil {
		return empty, err
	}
	known := make(map[string]taskDocument, len(existing))
	for _, row := range existing {
		if !validChecklistTask(project.ID, row) || row.Value.Change != in.Change {
			return empty, errors.New("MongoDB checklist task has invalid coordinates")
		}
		if _, duplicate := known[row.Value.Key]; duplicate {
			return empty, errors.New("MongoDB checklist contains duplicate task keys")
		}
		known[row.Value.Key] = row
	}
	tasks := make([]taskDocument, len(in.Entries))
	fresh := make(map[string]bool)
	references := make(map[string]storage.RuntimeTask, len(in.Entries))
	for i, entry := range in.Entries {
		row, exists := known[entry.Key]
		if exists {
			if row.Fingerprint != entry.Fingerprint {
				return empty, fault("CONFLICT", "Checklist text changed for "+entry.Key+". Resolve the source conflict before reimporting.")
			}
		} else {
			id := "task_" + rand.Text()
			value := storage.RuntimeTask{ID: id, Project: in.Project, Change: in.Change, Key: entry.Key, Title: entry.Title,
				Source: "openspec", Status: "todo", SyncStatus: "pending", Version: 1, Priority: entry.Priority}
			if entry.Done {
				value.Status, value.SyncStatus = "done", "synced"
			}
			row = taskDocument{ID: taskID{Scope: project.ID, Task: id}, Value: value,
				Position: project.EventCursor + 1, Ordinal: i + 1, Fingerprint: entry.Fingerprint}
			fresh[id] = true
		}
		tasks[i] = row
		references[entry.Key] = row.Value
	}
	if complete && len(existing)+len(fresh) != len(in.Entries) {
		return empty, fault("CONFLICT", "The OpenSpec manifest omitted existing tasks.")
	}
	if err := s.loadChecklistReferences(ctx, project.ID, in, references); err != nil {
		return empty, err
	}
	priorEdges, err := s.loadChecklistEdges(ctx, project.ID, tasks, fresh)
	if err != nil {
		return empty, err
	}
	out := make([]storage.RuntimeTask, len(tasks))
	var inserted []taskDocument
	var edges []dependencyEdge
	for i, row := range tasks {
		deps := checklistDependencyView(in.Entries[i].Dependencies, references, project.UnblockOn)
		out[i] = row.Value
		out[i].Dependencies = deps
		if fresh[row.ID.Task] {
			inserted = append(inserted, row)
			for _, dep := range deps {
				edges = append(edges, dependencyEdge{ID: dependencyID{TaskRef: row.ID, Prerequisite: dep.ID}, Source: "openspec"})
			}
		} else if !sameChecklistEdges(priorEdges[row.ID.Task], deps) {
			return empty, fault("CONFLICT", "An existing task's dependencies changed.")
		}
	}
	return checklistChanges{tasks: out, created: inserted, edges: edges}, nil
}

func validChecklistTask(project projectID, row taskDocument) bool {
	return row.ID.Scope == project && row.Value.Project == project.Project && row.ID.Task == row.Value.ID && identifier.MatchString(row.ID.Task) &&
		row.Value.Source == "openspec" && identifier.MatchString(row.Value.Key) && storage.ValidSHA256(row.Fingerprint)
}

func (s *Store) findChecklistTasks(ctx context.Context, filter bson.D) ([]taskDocument, error) {
	cursor, err := s.db.Collection(taskCollection).Find(ctx, filter)
	if err != nil {
		return nil, err
	}
	var rows []taskDocument
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func (s *Store) loadChecklistReferences(ctx context.Context, project projectID, in storage.RuntimePlanImport, references map[string]storage.RuntimeTask) error {
	var anyOf bson.A
	requested := make(map[string]bool)
	for _, entry := range in.Entries {
		for _, ref := range entry.Dependencies {
			change, key, explicit := storage.CrossChangePlanDependency(ref, in.Change)
			if explicit && !requested[ref] {
				requested[ref] = true
				anyOf = append(anyOf, bson.D{{Key: "value.change", Value: change}, {Key: "value.key", Value: key}})
			}
		}
	}
	if len(requested) == 0 {
		return nil
	}
	filter := append(projectTaskFilter(project), bson.E{Key: "value.source", Value: "openspec"}, bson.E{Key: "$or", Value: anyOf})
	rows, err := s.findChecklistTasks(ctx, filter)
	if err != nil {
		return err
	}
	for _, row := range rows {
		ref := row.Value.Change + "/" + row.Value.Key
		if !requested[ref] || !validChecklistTask(project, row) {
			return errors.New("MongoDB checklist prerequisite is ambiguous")
		}
		references[ref] = row.Value
		delete(requested, ref)
	}
	if len(requested) != 0 {
		return fault("VALIDATION", "The cross-change prerequisite is absent from this project.")
	}
	return nil
}

func (s *Store) loadChecklistEdges(ctx context.Context, project projectID, tasks []taskDocument, fresh map[string]bool) (map[string]map[string]bool, error) {
	prior := make(map[string]map[string]bool)
	var ids []string
	for _, row := range tasks {
		if !fresh[row.ID.Task] {
			ids = append(ids, row.ID.Task)
		}
	}
	if len(ids) == 0 {
		return prior, nil
	}
	filter := append(projectTaskFilter(project), bson.E{Key: "_id.task", Value: bson.D{{Key: "$in", Value: ids}}},
		bson.E{Key: "source", Value: "openspec"})
	edges, err := s.readDependencyEdges(ctx, filter, options.Find())
	if err != nil {
		return nil, err
	}
	for _, edge := range edges {
		task := edge.ID.TaskRef.Task
		if prior[task] == nil {
			prior[task] = make(map[string]bool)
		}
		prior[task][edge.ID.Prerequisite] = true
	}
	return prior, nil
}

func checklistDependencyView(refs []string, references map[string]storage.RuntimeTask, unblock string) []storage.RuntimeDependency {
	var deps []storage.RuntimeDependency
	for _, ref := range refs {
		row := references[ref]
		deps = append(deps, runtimeDependency(row, unblock))
	}
	slices.SortFunc(deps, func(a, b storage.RuntimeDependency) int { return cmp.Compare(a.ID, b.ID) })
	return slices.CompactFunc(deps, func(a, b storage.RuntimeDependency) bool { return a.ID == b.ID })
}

func sameChecklistEdges(prior map[string]bool, deps []storage.RuntimeDependency) bool {
	return len(prior) == len(deps) && !slices.ContainsFunc(deps, func(dep storage.RuntimeDependency) bool { return !prior[dep.ID] })
}

func (s *Store) insertChecklistRows(ctx context.Context, tasks []taskDocument, edges []dependencyEdge) error {
	if len(tasks) != 0 {
		if _, err := s.db.Collection(taskCollection).InsertMany(ctx, tasks); err != nil {
			return err
		}
	}
	if len(edges) != 0 {
		if _, err := s.db.Collection(dependencyCollection).InsertMany(ctx, edges); err != nil {
			return err
		}
	}
	return nil
}

// ListRuntimePlans with current task counts uses one project snapshot.
func (s *Store) ListRuntimePlans(ctx context.Context, key storage.ProjectKey, credential, change string) ([]storage.RuntimePlan, error) {
	if !identifier.MatchString(key.Tenant) || !identifier.MatchString(key.Project) || (change != "" && !identifier.MatchString(change)) {
		return nil, fault("VALIDATION", "Supply a valid project and change.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimePlan, error) {
		if _, err := s.fenceActor(ctx, key.Tenant, key.Project, credential); err != nil {
			return nil, err
		}
		project := keyForProject(key)
		if _, err := s.readProject(ctx, project); err != nil {
			return nil, err
		}
		filter := projectTaskFilter(project)
		if change != "" {
			filter = append(filter, bson.E{Key: "_id.change", Value: change})
		}
		query := options.Find().SetSort(bson.D{{Key: "updated_at", Value: -1}, {Key: planUpdatedSubmillisField, Value: -1}, {Key: "_id.change", Value: 1}})
		cursor, err := s.db.Collection(planCollection).Find(ctx, filter, query)
		if err != nil {
			return nil, err
		}
		var plans []planDocument
		if err := cursor.All(ctx, &plans); err != nil || len(plans) == 0 {
			return nil, err
		}
		return s.runtimePlanSummary(ctx, project, plans)
	})
}

func (s *Store) runtimePlanSummary(ctx context.Context, project projectID, plans []planDocument) ([]storage.RuntimePlan, error) {
	changes := make([]string, 0, len(plans))
	for _, plan := range plans {
		if plan.ID.Scope != project || !identifier.MatchString(plan.ID.Change) {
			return nil, errors.New("MongoDB checklist plan belongs to a different project")
		}
		changes = append(changes, plan.ID.Change)
	}
	match := append(projectTaskFilter(project), bson.E{Key: "value.change", Value: bson.D{{Key: "$in", Value: changes}}})
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: match}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$value.change"}, {Key: "count", Value: bson.D{{Key: "$sum", Value: 1}}}}}},
	}
	cursor, err := s.db.Collection(taskCollection).Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	var counts []struct {
		Change string `bson:"_id"`
		Count  int    `bson:"count"`
	}
	if err := cursor.All(ctx, &counts); err != nil {
		return nil, err
	}
	byChange := make(map[string]int, len(counts))
	for _, count := range counts {
		byChange[count.Change] = count.Count
	}
	rows := make([]storage.RuntimePlan, 0, len(plans))
	for _, plan := range plans {
		rows = append(rows, storage.RuntimePlan{Change: plan.ID.Change, Goal: plan.Goal, Updated: plan.Updated, TaskCount: byChange[plan.ID.Change]})
	}
	return rows, nil
}
