// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

// Store owns a MongoDB database and its authoritative collections.
type Store struct {
	db                *mongo.Database
	graphBlobs        graphblob.LockingStore
	contentKeys       *storage.ContentKeyring
	instanceID        string
	writeAdmission    bool
	bulkProjectEvents *atomic.Bool
	projectBatches    projectWriteBatches
}

const (
	taskCollection        = "tasks"
	planCollection        = "plans"
	dependencyCollection  = "task_dependencies"
	eventCollection       = "project_events"
	receiptCollection     = "command_receipts"
	receiptItemCollection = "task_receipt_items"
)

type taskID struct {
	Scope projectID `bson:",inline"`
	Task  string    `bson:"task"`
}
type taskDocument struct {
	ID          taskID              `bson:"_id"`
	Value       storage.RuntimeTask `bson:"value"`
	Position    int64               `bson:"position"`
	Ordinal     int                 `bson:"ordinal,omitempty"`
	Fingerprint string              `bson:"fingerprint,omitempty"`
	ClaimDigest string              `bson:"claim_digest,omitempty"`
	Recovery    *taskRecovery       `bson:"recovery,omitempty"`
	Submission  *taskSubmission     `bson:"submission,omitempty"`
	Preference  *taskPreference     `bson:"preference,omitempty"`
	Runner      *runnerOccupation   `bson:"runner_occupation,omitempty"`
	RunnerRetry bool                `bson:"runner_retry_required,omitempty"`
}

type planID struct {
	Scope  projectID `bson:",inline"`
	Change string    `bson:"change"`
}
type dependencyID struct {
	TaskRef      taskID `bson:",inline"`
	Prerequisite string `bson:"prerequisite"`
}
type eventID struct {
	Scope  projectID `bson:",inline"`
	Cursor int64     `bson:"cursor"`
}
type eventDocument struct {
	ID          eventID                     `bson:"_id"`
	Value       storage.RuntimeProjectEvent `bson:"value"`
	ExpiryBatch string                      `bson:"expiry_batch,omitempty"`
}
type receiptID struct {
	Scope     projectID `bson:",inline"`
	Principal string    `bson:"principal"`
	Kind      string    `bson:"kind"`
	Request   string    `bson:"request"`
}
type taskReceipt struct {
	ID          receiptID `bson:"_id"`
	Fingerprint string    `bson:"fingerprint"`
	Count       int       `bson:"count"`
}

type receiptItemID struct {
	Receipt receiptID `bson:"receipt"`
	Ordinal int       `bson:"ordinal"`
}
type receiptItem struct {
	ID    receiptItemID       `bson:"_id"`
	Value storage.RuntimeTask `bson:"value"`
}

// CreateRuntimeTasks appends a batch under one authoritative transaction.
func (s *Store) CreateRuntimeTasks(ctx context.Context, in storage.RuntimeTaskBatch) ([]storage.RuntimeTask, error) {
	if err := storage.ValidateRuntimeTaskBatch(in); err != nil {
		return nil, err
	}
	fingerprint, _, err := in.CreationReceiptFingerprint()
	if err != nil {
		return nil, err
	}
	key := keyForProject(in.ProjectKey)
	return runTenantMutationWithContendedReceipt(ctx, s, key, in.RequestID, func(ctx context.Context, replayOnly bool) ([]storage.RuntimeTask, error) {
		actor, err := s.fenceActor(ctx, key.Tenant, key.Project, in.Credential)
		if err != nil {
			return nil, err
		}
		if !actor.Owner && ((actor.Scope != "write" && actor.Scope != "admin") || actor.Reviewer ||
			slices.ContainsFunc(in.Drafts, func(draft storage.RuntimeTaskDraft) bool { return draft.HumanOnly })) {
			return nil, fault("FORBIDDEN", "Write permission is required for these tasks.")
		}
		var project projectState
		if err := s.fence(ctx, projectCollection, bson.D{{Key: "_id", Value: key}}, &project); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil, fault("NOT_FOUND", "Project not found.")
			}
			return nil, err
		}
		id := receiptID{Scope: key, Principal: actor.ID, Kind: "create-task", Request: in.RequestID}
		var prior taskReceipt
		err = s.db.Collection(receiptCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&prior)
		if err == nil {
			if prior.Fingerprint != fingerprint {
				return nil, fault("CONFLICT", "Request ID was already used with different command parameters.")
			}
			return s.readTaskReceipt(ctx, prior, len(in.Drafts))
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, err
		}
		if replayOnly {
			return nil, errMutationReceiptUnconfirmed
		}
		rows, err := s.appendTasks(ctx, key, project, actor.ID, in)
		if err != nil {
			return nil, err
		}
		return rows, s.writeTaskReceipt(ctx, id, fingerprint, rows)
	})
}

// writeTaskReceipt keeps each saved response below MongoDB's document size limit.
func (s *Store) writeTaskReceipt(ctx context.Context, id receiptID, fingerprint string, rows []storage.RuntimeTask) error {
	items := make([]receiptItem, len(rows))
	for i, row := range rows {
		items[i] = receiptItem{ID: receiptItemID{Receipt: id, Ordinal: i}, Value: row}
	}
	if _, err := s.db.Collection(receiptItemCollection).InsertMany(ctx, items); err != nil {
		return err
	}
	_, err := s.db.Collection(receiptCollection).InsertOne(ctx, taskReceipt{ID: id, Fingerprint: fingerprint, Count: len(rows)})
	return err
}

// readTaskReceipt reassembles exactly one verified batch inside the transaction.
func (s *Store) readTaskReceipt(ctx context.Context, receipt taskReceipt, count int) ([]storage.RuntimeTask, error) {
	if receipt.Count != count {
		return nil, errors.New("task receipt count mismatch")
	}
	cursor, err := s.db.Collection(receiptItemCollection).Find(ctx, bson.D{{Key: "_id.receipt", Value: receipt.ID}},
		options.Find().SetSort(bson.D{{Key: "_id.ordinal", Value: 1}}).SetLimit(int64(count)+1))
	if err != nil {
		return nil, err
	}
	var items []receiptItem
	if err := cursor.All(ctx, &items); err != nil {
		return nil, err
	}
	if len(items) != count {
		return nil, errors.New("missing or extra task receipt entries")
	}
	rows := make([]storage.RuntimeTask, count)
	for i, item := range items {
		if item.ID.Receipt != receipt.ID || item.ID.Ordinal != i {
			return nil, errors.New("task receipt order mismatch")
		}
		rows[i] = item.Value
	}
	return rows, nil
}

// appendTasks writes the batch, resolved dependency edges, and ordered events.
func (s *Store) appendTasks(ctx context.Context, key projectID, project projectState, actor string, in storage.RuntimeTaskBatch) ([]storage.RuntimeTask, error) {
	if in.Change != "" {
		id := planID{Scope: key, Change: in.Change}
		err := s.db.Collection(planCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, fault("NOT_FOUND", "Change not found.")
		}
		if err != nil {
			return nil, err
		}
	}
	rows := make([]storage.RuntimeTask, len(in.Drafts))
	newByRef := make(map[string]storage.RuntimeTask, len(rows))
	for i, draft := range in.Drafts {
		var value [16]byte
		if _, err := rand.Read(value[:]); err != nil {
			return nil, err
		}
		id := "task_" + hex.EncodeToString(value[:])
		rows[i] = storage.RuntimeTask{ID: id, Key: id, Project: key.Project, Change: in.Change, Title: draft.Title,
			Description: draft.Description, Source: "manual", Status: "todo", Version: 1, SyncStatus: "synced",
			Priority: draft.Priority, HumanOnly: draft.HumanOnly, Labels: draft.Labels}
		newByRef[draft.Ref] = rows[i]
	}
	existing, err := s.loadPrerequisites(ctx, key, in.Drafts)
	if err != nil {
		return nil, err
	}
	var edges []bson.D
	tasks := make([]taskDocument, len(rows))
	events := make([]eventDocument, len(rows))
	now := time.Now().UTC()
	for i, draft := range in.Drafts {
		row := &rows[i]
		id := taskID{Scope: key, Task: row.ID}
		prerequisites := make(map[string]storage.RuntimeTask, len(draft.DependsOn)+len(draft.DependsRefs))
		for _, ref := range draft.DependsRefs {
			prerequisite := newByRef[ref]
			prerequisites[prerequisite.ID] = prerequisite
		}
		for _, prerequisite := range draft.DependsOn {
			prerequisites[prerequisite] = existing[prerequisite]
		}
		for _, p := range prerequisites {
			row.Dependencies = append(row.Dependencies, storage.RuntimeDependency{ID: p.ID, Change: p.Change, Key: p.Key, Title: p.Title, Status: p.Status,
				Satisfied: p.Status == "done" || (project.UnblockOn == "review" && p.Status == "review")})
		}
		slices.SortFunc(row.Dependencies, func(a, b storage.RuntimeDependency) int { return strings.Compare(a.ID, b.ID) })
		for _, p := range row.Dependencies {
			edges = append(edges, bson.D{{Key: "_id", Value: dependencyID{TaskRef: id, Prerequisite: p.ID}}})
		}
		// The dependency rows own current prerequisites. The receipt records the original response.
		value := *row
		value.Dependencies = nil
		cursor := project.EventCursor + int64(i) + 1
		tasks[i] = taskDocument{ID: id, Value: value, Position: cursor}
		events[i] = eventDocument{ID: eventID{Scope: key, Cursor: cursor}, Value: storage.RuntimeProjectEvent{Cursor: cursor,
			TaskID: row.ID, Actor: actor, Kind: "task_created", Status: "todo", At: now}}
	}
	increments := bson.D{{Key: "event_cursor", Value: int64(len(rows))}}
	if len(edges) != 0 {
		increments = append(increments, bson.E{Key: "dependency_version", Value: 1})
	}
	if _, err := s.db.Collection(projectCollection).UpdateOne(ctx, bson.D{{Key: "_id", Value: key}}, bson.D{{Key: "$inc", Value: increments}}); err != nil {
		return nil, err
	}
	if _, err := s.db.Collection(taskCollection).InsertMany(ctx, tasks); err != nil {
		return nil, err
	}
	if len(edges) != 0 {
		if _, err := s.db.Collection(dependencyCollection).InsertMany(ctx, edges); err != nil {
			return nil, err
		}
	}
	_, err = s.db.Collection(eventCollection).InsertMany(ctx, events)
	return rows, err
}

// loadPrerequisites resolves existing IDs inside the locked project only.
func (s *Store) loadPrerequisites(ctx context.Context, key projectID, drafts []storage.RuntimeTaskDraft) (map[string]storage.RuntimeTask, error) {
	requested := map[string]bool{}
	for _, draft := range drafts {
		for _, id := range draft.DependsOn {
			requested[id] = true
		}
	}
	result := make(map[string]storage.RuntimeTask, len(requested))
	if len(requested) == 0 {
		return result, nil
	}
	ids := make([]taskID, 0, len(requested))
	for id := range requested {
		ids = append(ids, taskID{Scope: key, Task: id})
	}
	cursor, err := s.db.Collection(taskCollection).Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	if err != nil {
		return nil, err
	}
	var rows []taskDocument
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.ID.Scope != key || !requested[row.ID.Task] || row.Value.ID != row.ID.Task || row.Value.Project != key.Project {
			return nil, errors.New("MongoDB task record has invalid coordinates")
		}
		result[row.ID.Task] = row.Value
	}
	if len(result) != len(requested) {
		return nil, fault("NOT_FOUND", "A task prerequisite was not found in this project.")
	}
	return result, nil
}
