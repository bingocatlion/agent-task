// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

var _ storage.TaskReviews = (*Store)(nil)

func writebackPlanID(in storage.TaskWritebackAccess) planID {
	return planID{Scope: keyForProject(in.ProjectKey), Change: in.Change}
}

func validWritebackAccess(in storage.TaskWritebackAccess) bool {
	return identifier.MatchString(in.Tenant) && identifier.MatchString(in.Project) && identifier.MatchString(in.Change)
}

// fenceOwnerProject serializes a project command with current Owner authority.
func (s *Store) fenceOwnerProject(ctx context.Context, key storage.ProjectKey, credential string) (storage.RuntimeActor, projectState, error) {
	actor, err := s.fenceActor(ctx, key.Tenant, key.Project, credential)
	if err != nil {
		return actor, projectState{}, err
	}
	if !actor.Owner {
		return actor, projectState{}, fault("FORBIDDEN", "Owner access is required.")
	}
	project, err := s.fenceLeaseProject(ctx, key)
	return actor, project, err
}

// PendingWriteback lists the current approved revisions and their source proof.
func (s *Store) PendingWriteback(ctx context.Context, in storage.TaskWritebackAccess) ([]storage.ApprovedTask, error) {
	if !validWritebackAccess(in) {
		return nil, fault("VALIDATION", "A valid project and change are required.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.ApprovedTask, error) {
		if _, _, err := s.fenceOwnerProject(ctx, in.ProjectKey, in.Credential); err != nil {
			return nil, err
		}
		key := writebackPlanID(in)
		source, found, err := s.readWritebackSource(ctx, key)
		if err != nil || !found {
			return nil, err
		}
		intents, err := s.readWritebackIntents(ctx, key, nil)
		if err != nil || len(intents) == 0 {
			return nil, err
		}
		ids := make([]taskID, 0, len(intents))
		for id := range intents {
			ids = append(ids, taskID{Scope: key.Scope, Task: id})
		}
		rows, err := s.readWritebackTasks(ctx, ids)
		if err != nil {
			return nil, err
		}
		if len(rows) != len(intents) {
			return nil, errors.New("MongoDB checklist writeback is missing approved tasks")
		}
		pending := make([]storage.ApprovedTask, 0, len(rows))
		for _, row := range rows {
			if !matchesWritebackIntent(key, row, intents[row.ID.Task]) {
				return nil, errors.New("MongoDB checklist writeback does not match the approved revision")
			}
			pending = append(pending, storage.ApprovedTask{TaskID: row.ID.Task, SpecKey: row.Value.Key, Fingerprint: row.Fingerprint,
				Revision: row.Value.Revision, Source: source})
		}
		return pending, nil
	})
}

func (s *Store) readWritebackIntents(ctx context.Context, key planID, ids []writebackID) (map[string]writebackIntent, error) {
	filter := append(projectTaskFilter(key.Scope), bson.E{Key: "_id.change", Value: key.Change})
	if ids != nil {
		filter = bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	}
	cursor, err := s.db.Collection(writebackCollection).Find(ctx, filter)
	if err != nil {
		return nil, err
	}
	var rows []writebackIntent
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, err
	}
	intents := make(map[string]writebackIntent, len(rows))
	for _, row := range rows {
		if row.ID.Scope != key.Scope || row.ID.Change != key.Change {
			return nil, errors.New("MongoDB writeback intent has invalid coordinates")
		}
		intents[row.ID.Task] = row
	}
	return intents, nil
}

func (s *Store) readWritebackTasks(ctx context.Context, ids []taskID) ([]taskDocument, error) {
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	query := options.Find().
		SetSort(bson.D{{Key: "position", Value: 1}, {Key: "ordinal", Value: 1}, {Key: "_id.task", Value: 1}}).
		SetProjection(bson.D{{Key: "value.id", Value: 1}, {Key: "value.project", Value: 1}, {Key: "value.change", Value: 1},
			{Key: "value.key", Value: 1}, {Key: "value.source", Value: 1}, {Key: "value.status", Value: 1},
			{Key: "value.revision", Value: 1}, {Key: "value.version", Value: 1}, {Key: "value.syncstatus", Value: 1},
			{Key: "fingerprint", Value: 1}})
	cursor, err := s.db.Collection(taskCollection).Find(ctx, filter, query)
	if err != nil {
		return nil, err
	}
	var rows []taskDocument
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func approvedWritebackTask(key planID, row taskDocument) bool {
	task := row.Value
	return validChecklistTask(key.Scope, row) && task.Change == key.Change && task.Status == "done" && task.Revision > 0
}

func matchesWritebackIntent(key planID, row taskDocument, intent writebackIntent) bool {
	return approvedWritebackTask(key, row) &&
		(row.Value.SyncStatus == "pending" || row.Value.SyncStatus == "conflict") &&
		intent.ID == (writebackID{Scope: key.Scope, Change: key.Change, Task: row.ID.Task}) &&
		intent.SpecKey == row.Value.Key && intent.Revision == row.Value.Revision
}

func writebackReceiptID(key planID, confirmation string) receiptID {
	return receiptID{Scope: key.Scope, Principal: "@project", Kind: "writeback:" + key.Change, Request: confirmation}
}

// RecordWriteback commits confirmation or conflict, the task updates, and a replayable receipt.
func (s *Store) RecordWriteback(ctx context.Context, in storage.TaskWritebackReport) (storage.TaskWritebackReceipt, error) {
	var empty storage.TaskWritebackReceipt
	if err := storage.ValidateTaskWritebackReport(in); err != nil {
		return empty, err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return empty, err
	}
	fingerprint := digestCredential(string(raw))
	key := writebackPlanID(in.TaskWritebackAccess)
	receiptKey := writebackReceiptID(key, in.ConfirmationID)
	out, err := runTenantMutation(ctx, s, keyForProject(in.ProjectKey), in.ConfirmationID, func(ctx context.Context) (storage.TaskWritebackReceipt, error) {
		actor, project, err := s.fenceOwnerProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return empty, err
		}
		prior, found, err := readTaskResultReceipt[storage.TaskWritebackRecord](ctx, s, receiptKey, fingerprint)
		if err != nil || found {
			return prior.Receipt, err
		}
		source, found, err := s.readWritebackSource(ctx, key)
		if err != nil {
			return empty, err
		}
		if !found {
			return empty, fault("CONFLICT", "The writeback report no longer matches an approved plan.")
		}
		if err := checkWritebackSource(in, source); err != nil {
			return empty, err
		}
		changes, err := s.matchWritebackReport(ctx, key, in)
		if err != nil {
			return empty, err
		}
		if err := s.publishWriteback(ctx, project, actor.ID, key, changes, in.Outcome); err != nil {
			return empty, err
		}
		receipt := storage.TaskWritebackReceipt{Acknowledged: len(in.Tasks), Outcome: in.Outcome, FileSHA256: in.FileSHA256,
			RecordedAt: project.LeaseClock.UTC()}
		record := storage.TaskWritebackRecord{Report: in, Receipt: receipt}
		return receipt, saveTaskResultReceipt(ctx, s, receiptKey, fingerprint, record)
	})
	var rejected *storage.TaskClaimError
	if !errors.As(err, &rejected) || ctx.Err() != nil ||
		(rejected.Code != "COMMIT_UNKNOWN" && rejected.Code != "STORAGE_FROZEN") {
		return out, err
	}

	// A tenant can freeze after committing a report whose reply was lost.
	// Read the existing receipt under current authority without taking write fences.
	snapshot := context.WithValue(ctx, mongoReceiptRecovery{}, true)
	recovered, readErr := runTransaction(snapshot, s.db.Client(), "", func(ctx context.Context) (storage.TaskWritebackReceipt, error) {
		if _, _, err := s.fenceOwnerProject(ctx, in.ProjectKey, in.Credential); err != nil {
			return empty, err
		}
		prior, found, err := readTaskResultReceipt[storage.TaskWritebackRecord](ctx, s, receiptKey, fingerprint)
		if err != nil {
			return empty, err
		}
		if !found {
			return empty, rejected
		}
		return prior.Receipt, nil
	})
	if readErr == nil {
		return recovered, nil
	}
	var denied *storage.TaskClaimError
	if errors.As(readErr, &denied) {
		switch denied.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return empty, denied
		}
	}
	return empty, rejected
}

// matchWritebackReport reads all tasks and intents in two queries under the fenced snapshot.
func (s *Store) matchWritebackReport(ctx context.Context, key planID, in storage.TaskWritebackReport) ([]taskID, error) {
	taskIDs := make([]taskID, len(in.Tasks))
	intentIDs := make([]writebackID, len(in.Tasks))
	for i, item := range in.Tasks {
		taskIDs[i] = taskID{Scope: key.Scope, Task: item.TaskID}
		intentIDs[i] = writebackID{Scope: key.Scope, Change: key.Change, Task: item.TaskID}
	}
	tasks, err := s.readWritebackTasks(ctx, taskIDs)
	if err != nil {
		return nil, err
	}
	intents, err := s.readWritebackIntents(ctx, key, intentIDs)
	if err != nil {
		return nil, err
	}
	byTask := make(map[string]taskDocument, len(tasks))
	for _, row := range tasks {
		byTask[row.ID.Task] = row
	}
	changes := make([]taskID, 0, len(tasks))
	for _, item := range in.Tasks {
		row := byTask[item.TaskID]
		if !approvedWritebackTask(key, row) || row.Value.Key != item.SpecKey || row.Fingerprint != item.Fingerprint ||
			row.Value.Revision != item.Revision {
			return nil, fault("CONFLICT", "The writeback report no longer matches an approved submission.")
		}
		if row.Value.SyncStatus == "synced" {
			continue
		}
		if !matchesWritebackIntent(key, row, intents[item.TaskID]) {
			return nil, fault("CONFLICT", "The writeback report no longer matches an approved submission.")
		}
		if in.Outcome == "conflict" && row.Value.SyncStatus == "conflict" {
			continue
		}
		if row.Value.Version == math.MaxInt64 {
			return nil, errors.New("MongoDB task version is exhausted")
		}
		changes = append(changes, row.ID)
	}
	return changes, nil
}

func (s *Store) publishWriteback(ctx context.Context, project projectState, actor string, key planID, changes []taskID, outcome string) error {
	if len(changes) == 0 {
		return nil
	}
	count := int64(len(changes))
	if project.EventCursor > math.MaxInt64-count {
		return errors.New("MongoDB project event cursor is exhausted")
	}
	status, kind := "conflict", "spec_sync_conflict"
	if outcome == "confirmed" {
		status, kind = "synced", "spec_synced"
	}
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: changes}}}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "value.syncstatus", Value: status}}},
		{Key: "$inc", Value: bson.D{{Key: "value.version", Value: 1}}}}
	result, err := s.db.Collection(taskCollection).UpdateMany(ctx, filter, update)
	if err != nil {
		return err
	}
	if result.MatchedCount != count {
		return errors.New("MongoDB approved writeback tasks changed")
	}
	if status == "synced" {
		if err := s.removeWritebackIntents(ctx, key, changes); err != nil {
			return err
		}
	}
	return s.appendWritebackEvents(ctx, project, actor, kind, changes)
}

func (s *Store) removeWritebackIntents(ctx context.Context, key planID, tasks []taskID) error {
	ids := make([]writebackID, len(tasks))
	for i, id := range tasks {
		ids[i] = writebackID{Scope: key.Scope, Change: key.Change, Task: id.Task}
	}
	result, err := s.db.Collection(writebackCollection).DeleteMany(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	if err == nil && result.DeletedCount != int64(len(ids)) {
		err = errors.New("MongoDB approved writeback intents changed")
	}
	return err
}

func (s *Store) appendWritebackEvents(ctx context.Context, project projectState, actor, kind string, tasks []taskID) error {
	increment := bson.D{{Key: "$inc", Value: bson.D{{Key: "event_cursor", Value: int64(len(tasks))}}}}
	if _, err := s.db.Collection(projectCollection).UpdateByID(ctx, project.ID, increment); err != nil {
		return err
	}
	events := make([]eventDocument, len(tasks))
	for i, id := range tasks {
		cursor := project.EventCursor + int64(i) + 1
		events[i] = eventDocument{ID: eventID{Scope: project.ID, Cursor: cursor},
			Value: storage.RuntimeProjectEvent{Cursor: cursor, TaskID: id.Task, Actor: actor, Kind: kind, Status: "done", At: project.LeaseClock}}
	}
	_, err := s.db.Collection(eventCollection).InsertMany(ctx, events)
	return err
}

// ReadWritebackReceipt retrieves an already committed report without its credential.
func (s *Store) ReadWritebackReceipt(ctx context.Context, in storage.TaskWritebackAccess, id string) (storage.TaskWritebackRecord, error) {
	var empty storage.TaskWritebackRecord
	if !validWritebackAccess(in) || !identifier.MatchString(id) {
		return empty, fault("VALIDATION", "A valid project, change and confirmation ID are required.")
	}
	key := writebackReceiptID(writebackPlanID(in), id)
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.TaskWritebackRecord, error) {
		if _, _, err := s.fenceOwnerProject(ctx, in.ProjectKey, in.Credential); err != nil {
			return empty, err
		}
		prior, found, err := s.findTaskResultReceipt(ctx, key)
		if err != nil {
			return empty, err
		}
		if !found {
			return empty, fault("NOT_FOUND", "Writeback confirmation not found for this change.")
		}
		var record storage.TaskWritebackRecord
		if err := json.Unmarshal(prior.Body, &record); err != nil {
			return empty, err
		}
		if record.Report.ProjectKey != in.ProjectKey || record.Report.Change != in.Change || record.Report.ConfirmationID != id {
			return empty, errors.New("MongoDB checklist receipt has invalid coordinates")
		}
		return record, nil
	})
}
