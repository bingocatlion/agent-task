// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	runnerTasks        = "execution_runner_tasks"
	runnerTaskPayloads = "execution_runner_task_payloads"
	runnerTaskEvents   = "execution_runner_task_events"

	runnerTaskListLimit = 200
	maxRunnerAttempt    = math.MaxInt64/domain.RunnerEventSequenceLimit + 1
)

var _ runnertaskstore.Store = (*RunnersRepo)(nil)

// RunnersRepo is the MongoDB execution store for Runner tasks and events.
type RunnersRepo struct {
	db                   *mongo.Database
	dispatchSnapshotRead bool
}

// OpenRunnersRepo verifies the execution catalog and requires an explicitly
// installed schema. It does not modify the database.
func OpenRunnersRepo(ctx context.Context, db *mongo.Database) (*RunnersRepo, error) {
	db = executionDatabase(db)
	primary, err := readReplicaPrimary(ctx, db)
	if err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return newRunnersRepo(db, primary), nil
}

func newRunnersRepo(db *mongo.Database, primary executionReplicaPrimary) *RunnersRepo {
	return &RunnersRepo{db: db, dispatchSnapshotRead: primary.MaxWireVersion == mongoSnapshotReadWireVersion}
}

// runnerTaskDoc contains the queue, scoped routing, and lease fields. Even
// very large invocations never enter the indexed task document.
type runnerTaskDoc struct {
	ID            string               `bson:"_id"`
	RunID         string               `bson:"run_id"`
	NodeID        string               `bson:"node_id"`
	Action        string               `bson:"action"`
	RunnerID      string               `bson:"runner_id"`
	Provider      string               `bson:"provider"`
	Status        string               `bson:"status"`
	DesiredState  string               `bson:"desired_state"`
	LeaseOwner    string               `bson:"lease_owner"`
	LeaseUntilNS  *int64               `bson:"lease_until_ns,omitempty"`
	StartedAtNS   *int64               `bson:"started_at_ns,omitempty"`
	CompletedAtNS *int64               `bson:"completed_at_ns,omitempty"`
	CreatedAtNS   int64                `bson:"created_at_ns"`
	UpdatedAtNS   int64                `bson:"updated_at_ns"`
	Attempt       int                  `bson:"attempt"`
	MaxAttempts   int                  `bson:"max_attempts"`
	LeaseExpired  bool                 `bson:"lease_expired"`
	EventCursor   int64                `bson:"event_cursor"`
	Payload       runnerTaskPayloadRef `bson:"payload"`
}

func (doc runnerTaskDoc) summary() domain.RunnerTask {
	return domain.RunnerTask{
		ID: doc.ID, RunID: doc.RunID, NodeID: doc.NodeID, Action: doc.Action,
		RunnerID: doc.RunnerID, Provider: doc.Provider, Status: doc.Status,
		DesiredState: doc.DesiredState, LeaseOwner: doc.LeaseOwner, LeaseUntil: timeFromUnixNS(doc.LeaseUntilNS),
		StartedAt: timeFromUnixNS(doc.StartedAtNS), CompletedAt: timeFromUnixNS(doc.CompletedAtNS),
		CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(), UpdatedAt: time.Unix(0, doc.UpdatedAtNS).UTC(),
		Attempt: doc.Attempt, MaxAttempts: doc.MaxAttempts,
	}
}

func runnerTaskDocument(task domain.RunnerTask, old runnerTaskDoc, payload runnerTaskPayloadRef) runnerTaskDoc {
	return runnerTaskDoc{
		ID: task.ID, RunID: task.RunID, NodeID: task.NodeID, Action: task.Action,
		RunnerID: task.RunnerID, Provider: task.Provider, Status: task.Status, DesiredState: task.DesiredState,
		LeaseOwner: task.LeaseOwner, LeaseUntilNS: timeToUnixNS(task.LeaseUntil),
		StartedAtNS: timeToUnixNS(task.StartedAt), CompletedAtNS: timeToUnixNS(task.CompletedAt),
		CreatedAtNS: task.CreatedAt.UnixNano(), UpdatedAtNS: task.UpdatedAt.UnixNano(),
		Attempt: task.Attempt, MaxAttempts: task.MaxAttempts, EventCursor: old.EventCursor, Payload: payload,
		LeaseExpired: task.Status == domain.RunnerTaskFailed && task.Error == runnertaskstore.LeaseExpiredFailure,
	}
}

func terminalRunnerTask(status string) bool {
	return status == domain.RunnerTaskSuccess || status == domain.RunnerTaskFailed || status == domain.RunnerTaskCanceled
}

func (r *RunnersRepo) PutRunnerTask(task domain.RunnerTask) error {
	if strings.TrimSpace(task.ID) == "" {
		return errors.New("runner task id is required")
	}
	if strings.TrimSpace(task.Provider) == "" {
		return errors.New("runner task provider is required")
	}
	if task.Attempt < 0 || int64(task.Attempt) > maxRunnerAttempt {
		return errors.New("invalid runner task attempt")
	}
	task.RunnerID = strings.TrimSpace(task.RunnerID)
	now := time.Now().UTC()
	if task.CreatedAt.IsZero() {
		task.CreatedAt = now
	}
	if task.Status == "" {
		task.Status = domain.RunnerTaskQueued
	}
	task.MaxAttempts = max(1, task.MaxAttempts)
	task.UpdatedAt = now
	if terminalRunnerTask(task.Status) {
		// Historical terminal imports retain their recorded completion time.
		completed := task.CompletedAt
		runnertaskstore.Finish(&task, now)
		if completed != nil {
			task.CompletedAt = completed
		}
	}

	_, err := runnerTaskTransaction(context.Background(), r, func(ctx context.Context, write *runnerTaskPayloadWrite) (struct{}, error) {
		// Each retry works with the caller's original input.
		next := task
		if next.Status == domain.RunnerTaskQueued {
			revoked, err := r.lockRunnerForQueue(ctx, next.RunnerID)
			if err != nil {
				return struct{}{}, err
			}
			if revoked {
				return struct{}{}, runnerstore.ErrNotFound
			}
			if err := r.ensureFixedRunCanQueue(ctx, next); err != nil {
				return struct{}{}, err
			}
		}
		old, err := r.lockRunnerTask(ctx, idFilter(task.ID))
		if errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, write.replace(ctx, runnerTaskDoc{}, next)
		}
		if err != nil {
			return struct{}{}, err
		}
		if old.RunID != next.RunID || old.Provider != next.Provider {
			return struct{}{}, runnertaskstore.ErrTaskConflict
		}
		switch old.Status {
		case domain.RunnerTaskLeased, domain.RunnerTaskRunning:
			if next.Status == domain.RunnerTaskQueued {
				// Concurrent producers of stable cleanup/preview IDs may
				// observe a stale status. They cannot reset a live claim.
				return struct{}{}, nil
			}
			return struct{}{}, runnertaskstore.ErrTaskConflict
		case domain.RunnerTaskQueued:
			if old.Attempt > next.Attempt {
				return struct{}{}, nil
			}
		default:
			if !terminalRunnerTask(old.Status) || next.Status != domain.RunnerTaskQueued {
				return struct{}{}, runnertaskstore.ErrTaskConflict
			}
			// A completed cleanup or preview task may be queued again under
			// its stable ID. Retain lifetime generations and add a fresh retry
			// budget so a request from the previous claim cannot match.
			next.Attempt = max(next.Attempt, old.Attempt)
			if int64(next.Attempt) >= maxRunnerAttempt ||
				int64(next.MaxAttempts) > maxRunnerAttempt-int64(next.Attempt) ||
				next.MaxAttempts > math.MaxInt-next.Attempt {
				return struct{}{}, errors.New("runner task retry budget exceeds the supported attempt range")
			}
			next.MaxAttempts += next.Attempt
		}
		// Replacing a queued payload does not move its position in the queue.
		if old.Status == domain.RunnerTaskQueued && next.Status == domain.RunnerTaskQueued {
			next.CreatedAt = time.Unix(0, old.CreatedAtNS).UTC()
		}
		return struct{}{}, write.replace(ctx, old, next)
	})
	return err
}

func (r *RunnersRepo) RunnerTask(id string) (domain.RunnerTask, bool) {
	task, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.RunnerTask, error) {
		var doc runnerTaskDoc
		if err := r.db.Collection(runnerTasks).FindOne(ctx, idFilter(id)).Decode(&doc); err != nil {
			return domain.RunnerTask{}, err
		}
		return r.readRunnerTask(ctx, doc)
	})
	return task, err == nil
}

func (r *RunnersRepo) RunnerTaskControl(id string) (domain.RunnerTask, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	projection := bson.D{
		{Key: "status", Value: 1}, {Key: "desired_state", Value: 1},
		{Key: "lease_owner", Value: 1}, {Key: "lease_until_ns", Value: 1}, {Key: "attempt", Value: 1},
	}
	var doc runnerTaskDoc
	err := r.db.Collection(runnerTasks).FindOne(ctx, idFilter(id), options.FindOne().SetProjection(projection)).Decode(&doc)
	if err != nil {
		return domain.RunnerTask{}, false
	}
	return domain.RunnerTask{
		ID: doc.ID, Status: doc.Status, DesiredState: doc.DesiredState,
		LeaseOwner: doc.LeaseOwner, LeaseUntil: timeFromUnixNS(doc.LeaseUntilNS), Attempt: doc.Attempt,
	}, true
}

func (r *RunnersRepo) RunnerTasks() []domain.RunnerTask {
	tasks, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) ([]domain.RunnerTask, error) {
		opts := options.Find().SetSort(runnerTaskOrder(-1)).SetLimit(runnerTaskListLimit)
		rows, err := r.db.Collection(runnerTasks).Find(ctx, bson.D{}, opts)
		if err != nil {
			return nil, err
		}
		var docs []runnerTaskDoc
		if err := rows.All(ctx, &docs); err != nil {
			return nil, err
		}
		tasks := make([]domain.RunnerTask, 0, len(docs))
		for _, doc := range docs {
			task, err := r.readRunnerTask(ctx, doc)
			if err != nil {
				return nil, err
			}
			tasks = append(tasks, task)
		}
		return tasks, nil
	})
	if err != nil {
		return []domain.RunnerTask{}
	}
	return tasks
}

func runnerTaskOrder(direction int) bson.D {
	return bson.D{{Key: "created_at_ns", Value: direction}, {Key: "_id", Value: direction}}
}

func activeRunnerTaskStatus() bson.D {
	return bson.D{{Key: "$in", Value: bson.A{domain.RunnerTaskQueued, domain.RunnerTaskLeased, domain.RunnerTaskRunning}}}
}

func (r *RunnersRepo) activeRunnerTaskDocs(ctx context.Context, runID string) ([]runnerTaskDoc, error) {
	filter := bson.D{{Key: "run_id", Value: runID}, {Key: "status", Value: activeRunnerTaskStatus()}}
	rows, err := r.db.Collection(runnerTasks).Find(ctx, filter, options.Find().SetSort(runnerTaskOrder(1)))
	if err != nil {
		return nil, err
	}
	var docs []runnerTaskDoc
	if err := rows.All(ctx, &docs); err != nil {
		return nil, err
	}
	return docs, nil
}

func (r *RunnersRepo) ActiveRunnerTasksForRun(runID string) ([]domain.RunnerTask, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	docs, err := r.activeRunnerTaskDocs(ctx, runID)
	if err != nil {
		return nil, err
	}
	out := make([]domain.RunnerTask, 0, len(docs))
	for _, doc := range docs {
		out = append(out, doc.summary())
	}
	return out, nil
}

func (r *RunnersRepo) OutstandingDispatchRunnerWork(runID string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return outstandingDispatchRunnerWork(ctx, r.db, runID)
}

func outstandingDispatchRunnerWork(ctx context.Context, db *mongo.Database, runID string) (bool, error) {
	return outstandingRunnerWork(ctx, db, bson.E{Key: "run_id", Value: runID})
}

func outstandingRunnerWork(ctx context.Context, db *mongo.Database, scope ...bson.E) (bool, error) {
	filter := append(bson.D(scope), bson.E{Key: "$or", Value: bson.A{
		bson.D{{Key: "status", Value: activeRunnerTaskStatus()}},
		bson.D{{Key: "status", Value: domain.RunnerTaskFailed}, {Key: "lease_expired", Value: true}},
	}})
	projection := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := db.Collection(runnerTasks).FindOne(ctx, filter, projection).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (r *RunnersRepo) updateRunnerTask(ctx context.Context, id string, fields bson.D) error {
	result, err := r.db.Collection(runnerTasks).UpdateOne(ctx, idFilter(id), setFields(fields))
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return fmt.Errorf("runner task %q vanished during mutation", id)
	}
	return nil
}

func (r *RunnersRepo) lockRunnerTask(ctx context.Context, filter bson.D) (runnerTaskDoc, error) {
	var doc runnerTaskDoc
	// Force a write conflict with competing state transitions rather than
	// process a lease using a stale transaction snapshot.
	update := setFields(bson.D{{Key: "write_fence", Value: bson.NewObjectID()}})
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	err := r.db.Collection(runnerTasks).FindOneAndUpdate(ctx, filter, update, opts).Decode(&doc)
	return doc, err
}
