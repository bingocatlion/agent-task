// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const checkpointCollection = "task_checkpoints"

type checkpointID struct {
	Task    taskID `bson:",inline"`
	Version int64  `bson:"version"`
}

type checkpointDocument struct {
	ID       checkpointID         `bson:"_id"`
	Author   string               `bson:"author"`
	Snapshot storage.TaskSnapshot `bson:"snapshot"`
	SavedAt  time.Time            `bson:"saved_at"`
}

// SaveCheckpoint records a work snapshot with the current lease.
func (s *Store) SaveCheckpoint(ctx context.Context, lease storage.ActiveTaskLease, snapshot storage.TaskSnapshot) (*storage.TaskLease, error) {
	row, err := s.saveCheckpoint(ctx, storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease, Snapshot: snapshot})
	if err != nil {
		return nil, err
	}
	return leaseResponse(row, lease.ClaimToken), nil
}

// SaveRuntimeTaskCheckpoint supports stable request replays with the original snapshot result.
func (s *Store) SaveRuntimeTaskCheckpoint(ctx context.Context, in storage.RuntimeTaskCheckpoint) (storage.RuntimeTask, error) {
	sum, err := hex.DecodeString(in.InputSHA256)
	if !identifier.MatchString(in.RequestID) || err != nil || len(sum) != 32 {
		return storage.RuntimeTask{}, fault("VALIDATION", "Supply a valid request ID and input digest.")
	}
	return s.saveCheckpoint(ctx, in)
}

// saveCheckpoint commits the immutable version, latest snapshot, lease, event and receipt together.
func (s *Store) saveCheckpoint(ctx context.Context, in storage.RuntimeTaskCheckpoint) (storage.RuntimeTask, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.RuntimeTask{}, err
	}
	if in.ClaimToken == "" || in.LeaseGeneration < 0 {
		return storage.RuntimeTask{}, fault("VALIDATION", "A claim credential and valid lease generation are required.")
	}
	if _, err := storage.EncodeTaskCheckpoint(in.Snapshot); err != nil {
		return storage.RuntimeTask{}, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskSnapshot)
	fingerprint, err := in.LeaseReceiptFingerprint()
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(in.ProjectKey), in.RequestID, func(ctx context.Context, replayOnly bool) (storage.RuntimeTask, error) {
		actor, project, _, err := s.fenceWorkerProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return storage.RuntimeTask{}, err
		}
		key := receiptID{Scope: project.ID, Principal: actor.ID, Kind: storage.TaskCheckpointCommand, Request: in.RequestID}
		if in.RequestID != "" {
			if prior, found, err := s.readCheckpointReceipt(ctx, key, fingerprint, in.InputSHA256); err != nil || found {
				if err == nil && (prior.ID != in.TaskID || prior.Project != in.Project || prior.Checkpoint == nil) {
					err = errors.New("MongoDB checkpoint receipt does not match its task")
				}
				return prior, err
			}
		}
		if replayOnly {
			return storage.RuntimeTask{}, errMutationReceiptUnconfirmed
		}
		task, err := s.loadHeldTask(ctx, project, in.TaskID)
		if err != nil {
			return storage.RuntimeTask{}, err
		}
		if !activeLease(task, actor.ID, in.ClaimToken, in.LeaseGeneration, project.LeaseClock) {
			return storage.RuntimeTask{}, leaseLost()
		}
		if err := s.appendCheckpoint(ctx, &project, &task, actor.ID, in.Snapshot); err != nil {
			return storage.RuntimeTask{}, err
		}
		if in.RequestID != "" {
			return task.Value, saveTaskResultReceipt(ctx, s, key, fingerprint, task.Value)
		}
		return task.Value, nil
	})
}

func (s *Store) readCheckpointReceipt(ctx context.Context, key receiptID, leaseFingerprint, inputFingerprint string) (storage.RuntimeTask, bool, error) {
	postgresKey := key
	postgresKey.Kind = storage.PostgresCheckpointReceiptKind
	var prior taskResultReceipt
	var result storage.RuntimeTask
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{key, postgresKey}}}}}
	query := options.FindOne().SetSort(bson.D{{Key: "_id.kind", Value: -1}})
	err := s.db.Collection(receiptCollection).FindOne(ctx, filter, query).Decode(&prior)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return result, false, nil
	}
	if err != nil {
		return result, false, err
	}
	expected := leaseFingerprint
	if prior.ID == postgresKey {
		key, expected = postgresKey, inputFingerprint
	}
	if err := validateTaskResultReceipt(prior, key); err != nil {
		return result, true, err
	}
	if prior.Fingerprint != expected {
		return result, true, fault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	err = json.Unmarshal(prior.Body, &result)
	return result, true, err
}

// appendCheckpoint allocates the next history version under the project transaction fence.
func (s *Store) appendCheckpoint(ctx context.Context, project *projectState, task *taskDocument, actor string, snapshot storage.TaskSnapshot) error {
	history, err := nextCheckpointVersion(*project, task, actor, snapshot)
	if err != nil {
		return err
	}
	extendLease(&task.Value, project.LeaseClock)
	if s.canBulkWriteProjectEvent(ctx) {
		return s.writeCombinedCheckpoint(ctx, project, *task, actor, history)
	}
	if _, err := s.db.Collection(checkpointCollection).InsertOne(ctx, history); err != nil {
		return err
	}
	if err := s.writeLeaseTask(ctx, *task); err != nil {
		return err
	}
	if err := s.updateWorkerPresence(ctx, *project, actor, "", ""); err != nil {
		return err
	}
	return s.appendLeaseEvent(ctx, project, task.Value.ID, actor, "snapshot_saved", task.Value.Status)
}

func (s *Store) writeCombinedCheckpoint(ctx context.Context, project *projectState, task taskDocument, actor string, history checkpointDocument) error {
	event, err := nextLeaseEvent(project, task.Value.ID, actor, "snapshot_saved", task.Value.Status, nil)
	if err != nil {
		return err
	}
	return s.writeProjectBulk(ctx, []string{checkpointCollection, taskCollection, agentCollection, projectCollection, eventCollection}, bson.A{
		bulkInsert(0, history),
		bulkUpdateByID(1, task.ID, leaseTaskUpdate(task)),
		bulkUpdateByID(2, agentID{Tenant: project.ID.Tenant, Actor: actor}, workerPresenceUpdate(project.LeaseClock, "", "")),
		bulkUpdateByID(3, project.ID, incrementProjectEventCursor()),
		bulkInsert(4, event),
	}, 3, 2)
}

// writeCheckpointVersion inserts the immutable version for a transition that updates the task separately.
func (s *Store) writeCheckpointVersion(ctx context.Context, project projectState, task *taskDocument, actor string, snapshot storage.TaskSnapshot) error {
	history, err := nextCheckpointVersion(project, task, actor, snapshot)
	if err != nil {
		return err
	}
	_, err = s.db.Collection(checkpointCollection).InsertOne(ctx, history)
	return err
}

func nextCheckpointVersion(project projectState, task *taskDocument, actor string, snapshot storage.TaskSnapshot) (checkpointDocument, error) {
	version := int64(1)
	if prior := task.Value.Checkpoint; prior != nil {
		if prior.Version < 1 || prior.Version == math.MaxInt64 {
			return checkpointDocument{}, errors.New("MongoDB checkpoint version is invalid or exhausted")
		}
		version = prior.Version + 1
	}
	at := project.LeaseClock.UTC()
	history := checkpointDocument{ID: checkpointID{Task: task.ID, Version: version}, Author: actor, Snapshot: snapshot, SavedAt: at}
	task.Value.Checkpoint = &storage.TaskCheckpoint{Version: version, Author: actor, Snapshot: snapshot, SavedAt: at}
	return history, nil
}

// ReadRuntimeLatestCheckpoint reads the task's latest checkpoint under its current read grant.
func (s *Store) ReadRuntimeLatestCheckpoint(ctx context.Context, in storage.TaskAccess) (storage.TaskCheckpoint, error) {
	if err := validateTaskAccess(in); err != nil {
		return storage.TaskCheckpoint{}, err
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.TaskCheckpoint, error) {
		task, err := s.readCheckpointTask(ctx, in)
		if err != nil {
			return storage.TaskCheckpoint{}, err
		}
		if task.Value.Checkpoint == nil {
			return storage.TaskCheckpoint{}, fault("NOT_FOUND", "Task has no saved snapshot.")
		}
		return *task.Value.Checkpoint, nil
	})
}

// ListRuntimeCheckpointHistory pages immutable summaries by descending version.
func (s *Store) ListRuntimeCheckpointHistory(ctx context.Context, in storage.TaskAccess, beforeVersion int64, limit int) ([]storage.TaskCheckpointSummary, error) {
	if err := validateTaskAccess(in); err != nil {
		return nil, err
	}
	if beforeVersion < 0 || limit < 1 || limit > 101 {
		return nil, fault("VALIDATION", "Supply a valid snapshot cursor and page size.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.TaskCheckpointSummary, error) {
		task, err := s.readCheckpointTask(ctx, in)
		if err != nil {
			return nil, err
		}
		if task.Value.Checkpoint == nil || beforeVersion == 1 {
			return []storage.TaskCheckpointSummary{}, nil
		}
		last := task.Value.Checkpoint.Version
		if beforeVersion > 0 {
			last = min(last, beforeVersion-1)
		}
		return s.readCheckpointPage(ctx, task.ID, last, limit)
	})
}

// readCheckpointTask keeps the authorization fence and the task read in one snapshot.
func (s *Store) readCheckpointTask(ctx context.Context, in storage.TaskAccess) (taskDocument, error) {
	if _, err := s.fenceActor(ctx, in.Tenant, in.Project, in.Credential); err != nil {
		return taskDocument{}, err
	}
	return s.readClaimTask(ctx, keyForProject(in.ProjectKey), in.TaskID)
}

// readCheckpointPage includes only summary fields and rejects missing versions.
func (s *Store) readCheckpointPage(ctx context.Context, id taskID, last int64, limit int) ([]storage.TaskCheckpointSummary, error) {
	if last < 1 {
		return nil, errors.New("MongoDB checkpoint history has an invalid latest version")
	}
	filter := append(projectTaskFilter(id.Scope), bson.E{Key: "_id.task", Value: id.Task},
		bson.E{Key: "_id.version", Value: bson.D{{Key: "$lte", Value: last}}})
	count := min(int64(limit), last)
	opts := options.Find().SetSort(bson.D{{Key: "_id.version", Value: -1}}).SetLimit(count).
		SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "author", Value: 1}, {Key: "saved_at", Value: 1},
			{Key: checkpointRemainderField, Value: 1}, {Key: "snapshot.branch", Value: 1}, {Key: "snapshot.commit", Value: 1}})
	cursor, err := s.db.Collection(checkpointCollection).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var docs []checkpointDocument
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	if int64(len(docs)) != count {
		return nil, errors.New("MongoDB checkpoint history is incomplete")
	}
	out := make([]storage.TaskCheckpointSummary, len(docs))
	for i, doc := range docs {
		if doc.ID.Task != id || doc.ID.Version != last-int64(i) {
			return nil, errors.New("MongoDB checkpoint history is out of sequence")
		}
		out[i] = storage.TaskCheckpointSummary{Version: doc.ID.Version, Author: doc.Author, SavedAt: doc.SavedAt.UTC(),
			Branch: doc.Snapshot.Branch, Commit: doc.Snapshot.Commit}
	}
	return out, nil
}
