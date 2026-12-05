// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"maps"
	"reflect"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// StagePostgresReturnHistory stages the original task timeline and checkpoint history behind the write fence.
func (s *Store) StagePostgresReturnHistory(ctx context.Context, targetID string, core storage.MongoReturnCore) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	base, _, err := mongoReturnCoreDocuments(ctx, core)
	if err != nil {
		return empty, err
	}
	frozen := core.Source.PostgresReturn
	if _, err := projectMongoReturnReviews(base, frozen.Tenant, core.Reviews); err != nil {
		return empty, err
	}
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: core.Source.SourceSHA256}
	documents := maps.Clone(base)
	tasks, err := projectMongoReturnHistory(documents, frozen.Tenant, core.History)
	if err != nil {
		return empty, err
	}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnHistory(ctx, wanted, base, documents, core, tasks)
	})
}

func (s *Store) stageMongoReturnHistory(ctx context.Context, wanted storage.MongoReturnReservation, base, documents map[string][]any,
	core storage.MongoReturnCore, tasks []taskDocument) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Reviews == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return reviews before staging task history.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	receipt, err := mongoReturnHistoryReceipt(gate.Reviews.Deferred, core.History)
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if err := s.checkMongoReturnHistoryAuthors(ctx, wanted.Tenant, core.History.Versions); err != nil {
		return empty, err
	}
	if gate.History != nil {
		if !maps.Equal(gate.History.Copied, receipt.Copied) || !maps.Equal(gate.History.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return history receipt differs from the verified source.")
		}
		if gate.Runner != nil {
			withRunner := maps.Clone(documents)
			if _, err := projectMongoReturnRunner(ctx, withRunner, wanted.Tenant, core.Runner); err != nil {
				return empty, err
			}
			return result, s.checkMongoReturnHistoryRows(ctx, withRunner)
		}
		return result, s.checkMongoReturnHistoryRows(ctx, documents)
	}
	gate, err = s.lockMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnRows(ctx, mongoReturnCoreCollections, base); err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnRows(ctx, []string{writebackCollection}, base); err != nil {
		return empty, err
	}
	if err := s.replaceMongoReturnTasks(ctx, tasks); err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnRows(ctx, []string{taskCollection}, documents); err != nil {
		return empty, err
	}
	return result, s.writeMongoReturnRows(ctx, gate, "history", []string{checkpointCollection}, documents, receipt)
}

func (s *Store) checkMongoReturnHistoryRows(ctx context.Context, documents map[string][]any) error {
	if err := s.checkMongoReturnRows(ctx, mongoReturnCoreCollections, documents); err != nil {
		return err
	}
	return s.checkMongoReturnRows(ctx, []string{checkpointCollection, writebackCollection}, documents)
}

func projectMongoReturnHistory(documents map[string][]any, tenant string, history storage.MongoReturnHistory) ([]taskDocument, error) {
	tasks := make(map[taskID]taskDocument, len(documents[taskCollection]))
	for _, value := range documents[taskCollection] {
		doc := value.(taskDocument)
		tasks[doc.ID] = doc
	}
	if err := projectMongoReturnNotes(documents, tasks, tenant, history.Notes); err != nil {
		return nil, err
	}
	if err := projectMongoReturnCheckpoints(documents, tasks, tenant, history); err != nil {
		return nil, err
	}
	rows := make([]any, 0, len(tasks))
	var changed []taskDocument
	for _, value := range documents[taskCollection] {
		doc := tasks[value.(taskDocument).ID]
		rows = append(rows, doc)
		if len(doc.Value.Notes) > 0 || doc.Value.Checkpoint != nil {
			changed = append(changed, doc)
		}
	}
	documents[taskCollection] = rows
	return changed, nil
}

func projectMongoReturnNotes(documents map[string][]any, tasks map[taskID]taskDocument, tenant string, notes []storage.MongoReturnNote) error {
	projectCursors := make(map[projectID]int64, len(documents[projectCollection]))
	for _, value := range documents[projectCollection] {
		project := value.(archivedMongoProject).State
		projectCursors[project.ID] = project.EventCursor
	}
	type noteID struct {
		projectID
		cursor int64
	}
	seen := make(map[noteID]bool, len(notes))
	for _, item := range notes {
		id := returnReviewTaskID(tenant, item.Project, item.TaskID)
		doc, found := tasks[id]
		note := item.Note
		key := noteID{projectID: id.Scope, cursor: note.ID}
		if !found || note.ID < 1 || note.ID > projectCursors[id.Scope] || seen[key] || note.Created.IsZero() ||
			note.Author == "" || note.Kind == "" || !storage.ValidTaskText(note.Author, note.Kind, note.Body) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid task timeline entry.")
		}
		if prior := doc.Value.Notes; len(prior) > 0 && prior[len(prior)-1].ID >= note.ID {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return task timeline is out of order.")
		}
		seen[key] = true
		doc.Value.Notes = append(doc.Value.Notes, note)
		tasks[id] = doc
	}
	return nil
}

func projectMongoReturnCheckpoints(documents map[string][]any, tasks map[taskID]taskDocument, tenant string,
	history storage.MongoReturnHistory) error {
	latest := make(map[taskID]storage.TaskCheckpoint, len(history.Current))
	invalid := fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid checkpoint or version sequence.")
	for _, item := range history.Versions {
		id := returnReviewTaskID(tenant, item.Project, item.TaskID)
		cp := item.Checkpoint
		if _, found := tasks[id]; !found || cp.Version < 1 || cp.Version-1 != latest[id].Version ||
			!identifier.MatchString(cp.Author) || cp.SavedAt.IsZero() {
			return invalid
		}
		if _, err := storage.EncodeTaskCheckpoint(cp.Snapshot); err != nil {
			return invalid
		}
		latest[id] = cp
		doc := checkpointDocument{ID: checkpointID{Task: id, Version: cp.Version}, Author: cp.Author, Snapshot: cp.Snapshot,
			SavedAt: cp.SavedAt}
		documents[checkpointCollection] = append(documents[checkpointCollection], doc)
	}
	for _, item := range history.Current {
		id := returnReviewTaskID(tenant, item.Project, item.TaskID)
		head, found := latest[id]
		cp := item.Checkpoint
		if !found || cp.Version != head.Version || cp.Author != head.Author || !cp.SavedAt.Equal(head.SavedAt) ||
			!reflect.DeepEqual(cp.Snapshot, head.Snapshot) {
			return invalid
		}
		delete(latest, id)
		doc := tasks[id]
		doc.Value.Checkpoint = &cp
		tasks[id] = doc
	}
	if len(latest) > 0 {
		return invalid
	}
	return nil
}

func mongoReturnHistoryReceipt(previous map[string]int64, history storage.MongoReturnHistory) (mongoReturnDataReceipt, error) {
	notes, versions, current := int64(len(history.Notes)), int64(len(history.Versions)), int64(len(history.Current))
	if previous["task_notes"]+previous["imported_task_notes"] != notes ||
		previous["task_checkpoint_versions"] != versions || previous["task_checkpoints"] != current {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return history counts do not match the verified source.")
	}
	deferred := maps.Clone(previous)
	for _, name := range []string{"task_notes", "imported_task_notes", "task_checkpoint_versions", "task_checkpoints"} {
		delete(deferred, name)
	}
	return mongoReturnDataReceipt{Copied: map[string]int64{"task_notes": notes, "task_checkpoint_versions": versions, "task_checkpoints": current},
		Deferred: deferred}, nil
}

func (s *Store) checkMongoReturnHistoryAuthors(ctx context.Context, tenant string, versions []storage.RuntimeArchiveCheckpoint) error {
	if len(versions) == 0 {
		return nil
	}
	authors := make(map[string]bool)
	var ids []agentID
	for _, item := range versions {
		author := item.Checkpoint.Author
		if !authors[author] {
			ids = append(ids, agentID{Tenant: tenant, Actor: author})
			authors[author] = true
		}
	}
	count, err := s.db.Collection(agentCollection).CountDocuments(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	if err == nil && count != int64(len(ids)) {
		return mongoReturnCoreMismatch(agentCollection)
	}
	return err
}
