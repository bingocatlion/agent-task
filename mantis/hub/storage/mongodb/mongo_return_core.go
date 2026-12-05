// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

var mongoReturnCoreCollections = []string{projectCollection, repositoryCollection, planCollection, taskCollection, dependencyCollection, eventCollection}

type mongoReturnDataReceipt struct {
	Copied                     map[string]int64 `bson:"copied"`
	Deferred                   map[string]int64 `bson:"deferred"`
	ObjectSHA256               string           `bson:"object_sha256,omitempty"`
	SourceAuthorizationVersion int64            `bson:"source_authorization_version,omitempty"`
}

func (s *Store) auditMongoReturnTarget(ctx context.Context, targetID string) error {
	if scope, ok := s.mongoReturnVerification(ctx); ok {
		if scope.targetID != targetID {
			return fault("TARGET_MISMATCH", "The MongoDB return stage does not match the original verified destination.")
		}
		return nil
	}
	status, err := s.Audit(ctx)
	if err != nil {
		return err
	}
	if status.Version < mongoReturnGateVersion || status.Version != status.TargetVersion {
		return fault("TARGET_MISMATCH", "Initialize the dedicated MongoDB return destination first.")
	}
	physicalID, err := s.freezeSourceID(ctx)
	if err != nil {
		return err
	}
	if physicalID != targetID {
		return fault("TARGET_MISMATCH", "The MongoDB target identity does not match the original reservation.")
	}
	return nil
}

// StagePostgresReturnCore stages the project and task records in one frozen target transaction.
// The caller keeps a verified PostgreSQL snapshot open throughout the operation.
func (s *Store) StagePostgresReturnCore(ctx context.Context, targetID string, core storage.MongoReturnCore) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	base, counts, err := mongoReturnCoreDocuments(ctx, core)
	if err != nil {
		return empty, err
	}
	frozen := core.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: core.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		gate, err := s.readMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
		if gate.Reservation == nil {
			return empty, fault("TARGET_MISMATCH", "Reserve the MongoDB destination before staging return data.")
		}
		reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
		if err != nil {
			return empty, err
		}
		result := storage.MongoReturnDataStage{Reservation: reservation, Copied: counts, Deferred: core.Deferred}
		if gate.Core != nil {
			if !maps.Equal(gate.Core.Copied, counts) || !maps.Equal(gate.Core.Deferred, core.Deferred) {
				return empty, fault("TARGET_MISMATCH", "The MongoDB return core receipt differs from the verified source.")
			}
			documents := maps.Clone(base)
			if gate.Reviews != nil {
				if _, err := projectMongoReturnReviews(documents, frozen.Tenant, core.Reviews); err != nil {
					return empty, err
				}
			}
			if gate.History != nil {
				if _, err := projectMongoReturnHistory(documents, frozen.Tenant, core.History); err != nil {
					return empty, err
				}
			}
			if gate.Runner != nil {
				if _, err := projectMongoReturnRunner(ctx, documents, frozen.Tenant, core.Runner); err != nil {
					return empty, err
				}
			}
			return result, s.checkMongoReturnRows(ctx, mongoReturnCoreCollections, documents)
		}
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
		return result, s.writeMongoReturnRows(ctx, gate, "core", mongoReturnCoreCollections, base,
			mongoReturnDataReceipt{Copied: counts, Deferred: core.Deferred})
	})
}

func (s *Store) replaceMongoReturnTasks(ctx context.Context, tasks []taskDocument) error {
	for _, doc := range tasks {
		row, err := s.db.Collection(taskCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: doc.ID}}, doc)
		if err != nil {
			return err
		}
		if row.MatchedCount != 1 {
			return mongoReturnCoreMismatch(taskCollection)
		}
	}
	return nil
}

func mongoReturnCoreDocuments(ctx context.Context, core storage.MongoReturnCore) (map[string][]any, map[string]int64, error) {
	documents := make(map[string][]any, len(mongoReturnCoreCollections))
	for _, project := range core.Projects {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := appendMongoReturnProject(ctx, documents, core.Source.PostgresReturn.Tenant, project); err != nil {
			return nil, nil, err
		}
	}
	counts := make(map[string]int64, len(mongoReturnCoreCollections))
	for _, name := range mongoReturnCoreCollections {
		count := int64(len(documents[name]))
		if count != core.Source.Rows[name] {
			return nil, nil, fault("SOURCE_MISMATCH", "The PostgreSQL return projection count differs for "+name+".")
		}
		counts[name] = count
	}
	return documents, counts, nil
}

func appendMongoReturnProject(ctx context.Context, documents map[string][]any, tenant string, project storage.MongoReturnProject) error {
	scope := projectID{Tenant: tenant, Project: project.Project.ID}
	if !identifier.MatchString(scope.Project) || project.DependencyVersion < 1 || project.Cursor < 0 ||
		(project.Project.UnblockOn != "review" && project.Project.UnblockOn != "done") {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has invalid project metadata.")
	}
	state := projectState{ID: scope, UnblockOn: project.Project.UnblockOn, EventCursor: project.Cursor, LeaseClock: mongoReturnClockFloor(project.LeaseClock)}
	if rules := project.RuleVariables; rules != nil {
		state.RuleVars = &ruleVariableState{Name: rules.Name, Raw: rules.Raw, Revision: rules.Revision}
		if _, err := projectRuleVariables(state); err != nil {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has invalid project rule variables.")
		}
	}
	documents[projectCollection] = append(documents[projectCollection], archivedMongoProject{State: state, DependencyVersion: project.DependencyVersion})
	repositories := make(map[string]bool, len(project.Repositories))
	for _, repo := range project.Repositories {
		if repo.Project != scope.Project || !identifier.MatchString(repo.ID) || !canonicalRemote(repo.Remote) || !repoidentity.OpenSpecRoot(repo.OpenSpecRoot) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid repository binding.")
		}
		repositories[repo.ID] = true
		documents[repositoryCollection] = append(documents[repositoryCollection], repositoryBinding{ID: repositoryID{Scope: scope, Repo: repo.ID},
			Remote: repo.Remote, OpenSpecRoot: repo.OpenSpecRoot})
	}
	plans := make(map[string]bool, len(project.Plans))
	for _, plan := range project.Plans {
		if !identifier.MatchString(plan.Change) || plan.ImportVersion < 1 || plan.Updated.IsZero() ||
			((plan.RepositoryID != "" || plan.InputSHA256 != "") && (!repositories[plan.RepositoryID] || !storage.ValidSHA256(plan.InputSHA256))) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid plan or repository reference.")
		}
		plans[plan.Change] = true
		documents[planCollection] = append(documents[planCollection], planDocument{ID: planID{Scope: scope, Change: plan.Change},
			Goal: plan.Goal, Updated: plan.Updated.UTC(), ImportVersion: plan.ImportVersion,
			Binding: planBinding{RepositoryID: plan.RepositoryID, SourceSHA256: plan.InputSHA256}})
	}
	return appendMongoReturnTaskHistory(ctx, documents, scope, project, plans)
}

func mongoReturnClockFloor(value time.Time) time.Time {
	if value.IsZero() || value.Equal(value.Truncate(time.Millisecond)) {
		return value
	}
	return value.Truncate(time.Millisecond).Add(time.Millisecond)
}

func appendMongoReturnTaskHistory(ctx context.Context, documents map[string][]any, scope projectID, project storage.MongoReturnProject, plans map[string]bool) error {
	tasks := make(map[taskID]taskDocument, len(project.Tasks))
	for _, task := range project.Tasks {
		key := taskID{Scope: scope, Task: task.ID}
		position := min(task.Rank, project.Cursor)
		doc := taskDocument{ID: key, Value: task.RuntimeTask, Position: position, Ordinal: int(task.Rank - position), Fingerprint: task.Fingerprint}
		if !validArchivedTask(doc) || doc.Value.Status == "doing" || doc.Value.Holder != "" || doc.Value.LeaseUntil != nil ||
			(doc.Value.Source == "openspec" && !plans[doc.Value.Change]) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid task or active lease.")
		}
		tasks[key] = doc
		documents[taskCollection] = append(documents[taskCollection], doc)
	}
	incoming := make(map[taskID]int)
	dependents := make(map[taskID][]taskID)
	for _, task := range project.Tasks {
		key := taskID{Scope: scope, Task: task.ID}
		for _, edge := range task.DependencyEdges {
			prerequisite := taskID{Scope: scope, Task: edge.PrerequisiteID}
			if _, ok := tasks[prerequisite]; !ok || key == prerequisite || (edge.Source != "manual" && edge.Source != "openspec") {
				return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid task dependency.")
			}
			documents[dependencyCollection] = append(documents[dependencyCollection], dependencyEdge{
				ID: dependencyID{TaskRef: key, Prerequisite: edge.PrerequisiteID}, Source: edge.Source, Disabled: !edge.Enabled})
			if edge.Enabled {
				incoming[key]++
				dependents[prerequisite] = append(dependents[prerequisite], key)
			}
		}
	}
	for i, event := range project.Events {
		if event.Cursor != int64(i)+1 || event.Cursor > project.Cursor || event.Actor == "" || event.Kind == "" || event.At.IsZero() {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid event history.")
		}
		documents[eventCollection] = append(documents[eventCollection], eventDocument{ID: eventID{Scope: scope, Cursor: event.Cursor}, Value: event})
	}
	if int64(len(project.Events)) != project.Cursor {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has a gap in the event history.")
	}
	return validateArchiveDependencyOrder(ctx, tasks, incoming, dependents)
}

func (s *Store) writeMongoReturnRows(ctx context.Context, gate mongoReturnGate, field string, collections []string, documents map[string][]any, receipt mongoReturnDataReceipt) error {
	for _, name := range collections {
		if len(documents[name]) == 0 {
			continue
		}
		if _, err := s.db.Collection(name).InsertMany(ctx, documents[name]); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return mongoReturnCoreMismatch(name)
			}
			return err
		}
	}
	if err := s.checkMongoReturnRows(ctx, collections, documents); err != nil {
		return err
	}
	filter := bson.D{{Key: "_id", Value: gate.ID}, {Key: "revision", Value: gate.Revision},
		{Key: field, Value: bson.D{{Key: "$exists", Value: false}}}}
	result, err := s.db.Collection(mongoReturnGateCollection).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: field, Value: receipt}}}})
	if err == nil && result.ModifiedCount != 1 {
		return fault("CONFLICT", "The MongoDB return data receipt changed during staging.")
	}
	return err
}

func mongoReturnCoreMismatch(name string) error {
	return fault("TARGET_MISMATCH", fmt.Sprintf("The MongoDB return %s rows differ from the verified projection.", name))
}

func (s *Store) checkMongoReturnRows(ctx context.Context, collections []string, documents map[string][]any) error {
	for _, name := range collections {
		want := make(map[string]bson.Raw, len(documents[name]))
		for _, doc := range documents[name] {
			payload, err := bson.Marshal(doc)
			if err != nil {
				return err
			}
			raw := bson.Raw(payload)
			id := string(raw.Lookup("_id").Value)
			if want[id] != nil {
				return mongoReturnCoreMismatch(name)
			}
			want[id] = raw
		}
		if err := compareMongoReturnCoreCollection(ctx, s.db.Collection(name), want); err != nil {
			return err
		}
	}
	return nil
}

func compareMongoReturnCoreCollection(ctx context.Context, collection *mongo.Collection, want map[string]bson.Raw) error {
	rows, err := collection.Find(ctx, bson.D{})
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close(ctx) }()
	for rows.Next(ctx) {
		id := string(rows.Current.Lookup("_id").Value)
		if !bytes.Equal(rows.Current, want[id]) {
			return mongoReturnCoreMismatch(collection.Name())
		}
		delete(want, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(want) != 0 {
		return mongoReturnCoreMismatch(collection.Name())
	}
	return nil
}
