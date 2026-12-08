// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const maxReapBatch = 64

var _ storage.TaskClaims = (*Store)(nil)

// Claim selects a specific task or the first eligible queue item in a snapshot transaction.
func (s *Store) Claim(ctx context.Context, cmd storage.TaskClaimCommand) (*storage.TaskLease, error) {
	if err := normalizeClaim(&cmd); err != nil {
		return nil, err
	}
	args, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	digest := digestCredential(string(args))
	kind := "claim-next"
	if cmd.TaskID != "" {
		kind = "claim-task"
	}
	return s.claim(ctx, cmd, kind, digest)
}

// claim executes the queue phase with its caller's stable receipt namespace and input digest.
func (s *Store) claim(ctx context.Context, cmd storage.TaskClaimCommand, kind, fingerprint string) (*storage.TaskLease, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, cmd.Project, cmd.TaskID, storage.CredentialTaskClaim)
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(cmd.ProjectKey), cmd.RequestID, func(ctx context.Context, recoveryOnly bool) (*storage.TaskLease, error) {
		actor, project, _, err := s.fenceWorkerProject(ctx, cmd.ProjectKey, cmd.Credential)
		if err != nil {
			return nil, err
		}
		key := storage.CommandKey{Project: cmd.Project, Principal: actor.ID, Kind: kind, RequestID: cmd.RequestID}
		return s.claimWithReceipt(ctx, cmd, project, key, digestCredential(cmd.Credential), fingerprint, recoveryOnly)
	})
}

// normalizeClaim canonicalizes interchangeable label filters for the command receipt.
func normalizeClaim(cmd *storage.TaskClaimCommand) error {
	if !identifier.MatchString(cmd.Tenant) || !identifier.MatchString(cmd.Project) || len(cmd.Labels) > storage.MaxTaskLabels {
		return fault("VALIDATION", "Invalid project or label filter.")
	}
	for _, id := range []string{cmd.TaskID, cmd.Change, cmd.RequestID} {
		if id != "" && !identifier.MatchString(id) {
			return fault("VALIDATION", "Invalid task, change or request identifier.")
		}
	}
	for _, label := range cmd.Labels {
		if !identifier.MatchString(label) {
			return fault("VALIDATION", "Invalid task label filter.")
		}
	}
	if cmd.Credential == "" {
		return fault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	cmd.Labels = append([]string{}, cmd.Labels...)
	slices.Sort(cmd.Labels)
	cmd.Labels = slices.Compact(cmd.Labels)
	return nil
}

// fenceLeaseProject serializes task transitions and reads the primary's clock in that write.
func (s *Store) fenceLeaseProject(ctx context.Context, key storage.ProjectKey) (projectState, error) {
	return s.loadLeaseProject(ctx, key, s.readOnlyTransaction(ctx))
}

func (s *Store) loadLeaseProject(ctx context.Context, key storage.ProjectKey, readOnly bool) (projectState, error) {
	var project projectState
	var err error
	filter := bson.D{{Key: "_id", Value: keyForProject(key)}}
	if readOnly {
		fields := bson.D{{Key: "_id", Value: 1}, {Key: "event_cursor", Value: 1}, {Key: "unblock_on", Value: 1},
			{Key: "rule_variables", Value: 1}, {Key: "runner_policy", Value: 1}, {Key: "lease_clock", Value: "$$NOW"}}
		err = s.db.Collection(projectCollection).FindOne(ctx, filter, options.FindOne().SetProjection(fields)).Decode(&project)
	} else {
		update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{
			{Key: "write_fence", Value: bson.D{{Key: "$add", Value: bson.A{bson.D{{Key: "$ifNull", Value: bson.A{"$write_fence", int64(0)}}}, int64(1)}}}},
			{Key: "lease_clock", Value: "$$NOW"},
		}}}}
		err = s.db.Collection(projectCollection).FindOneAndUpdate(ctx, filter,
			update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&project)
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return project, fault("NOT_FOUND", "Project not found.")
	}
	if err == nil && project.LeaseClock.IsZero() {
		err = errors.New("MongoDB did not return the primary lease clock")
	}
	return project, err
}

// selectClaim reads authoritative dependencies after any expired candidates are released.
func (s *Store) selectClaim(ctx context.Context, cmd storage.TaskClaimCommand, project projectState, agent string) (*storage.TaskLease, error) {
	task, err := s.selectClaimTask(ctx, cmd, &project, agent)
	if err != nil || task == nil {
		return nil, err
	}
	return s.issueLease(ctx, &project, *task, agent, "")
}

func (s *Store) selectClaimTask(ctx context.Context, cmd storage.TaskClaimCommand, project *projectState, agent string) (*taskDocument, error) {
	limit := maxReapBatch
	if cmd.TaskID != "" {
		limit = 1
	}
	if err := s.reapLeases(ctx, project, cmd.TaskID, limit, nil); err != nil {
		return nil, err
	}
	if cmd.TaskID != "" {
		task, err := s.readClaimTask(ctx, project.ID, cmd.TaskID)
		if err != nil {
			return nil, err
		}
		row := task.Value
		if row.Status != "todo" || task.Runner != nil || task.RunnerRetry || row.HumanOnly || (cmd.Change != "" && row.Change != cmd.Change) ||
			slices.ContainsFunc(cmd.Labels, func(label string) bool { return !slices.Contains(row.Labels, label) }) {
			return nil, fault("NOT_CLAIMABLE", "The task is unavailable for this Agent.")
		}
		ready, err := s.claimDependenciesReady(ctx, *project, task.ID)
		if err != nil {
			return nil, err
		}
		if !ready {
			return nil, fault("DEPS_UNMET", "Task prerequisites are not satisfied.")
		}
		other, err := s.reservedForAnotherWorker(ctx, *project, task, agent)
		if err != nil {
			return nil, err
		}
		if other {
			return nil, fault("NOT_CLAIMABLE", "The task is unavailable for this Agent.")
		}
		return &task, nil
	}
	return s.nextClaimTask(ctx, cmd, *project, agent)
}

// readClaimTask resolves exactly one task inside the fenced project.
func (s *Store) readClaimTask(ctx context.Context, key projectID, task string) (taskDocument, error) {
	var out taskDocument
	err := s.db.Collection(taskCollection).FindOne(ctx, bson.D{{Key: "_id", Value: taskID{Scope: key, Task: task}}}).Decode(&out)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return out, fault("NOT_FOUND", "Task not found.")
	}
	if err == nil && (out.ID != (taskID{Scope: key, Task: task}) || out.Value.ID != task || out.Value.Project != key.Project) {
		return out, errors.New("MongoDB task record has invalid coordinates")
	}
	return out, err
}

// nextClaimTask preserves priority, retry precedence and stable insertion order.
func (s *Store) nextClaimTask(ctx context.Context, cmd storage.TaskClaimCommand, project projectState, agent string) (*taskDocument, error) {
	filter := claimQueueFilter(project.ID)
	if cmd.Change != "" {
		filter = append(filter, bson.E{Key: "value.change", Value: cmd.Change})
	}
	if len(cmd.Labels) > 0 {
		filter = append(filter, bson.E{Key: "value.labels", Value: bson.D{{Key: "$all", Value: cmd.Labels}}})
	}
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: filter}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "priority", Value: "$value.priority"}, {Key: "position", Value: 1},
			{Key: "ordinal", Value: 1},
			{Key: "preference", Value: 1},
			{Key: "is_preferred", Value: bson.D{{Key: "$and", Value: bson.A{
				bson.D{{Key: "$eq", Value: bson.A{"$preference.agent", agent}}},
				bson.D{{Key: "$gt", Value: bson.A{"$preference.until", project.LeaseClock}}},
			}}}},
			{Key: "is_retry", Value: bson.D{{Key: "$gt", Value: bson.A{"$value.attempt", 0}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "is_preferred", Value: -1}, {Key: "priority", Value: -1}, {Key: "is_retry", Value: -1},
			{Key: "position", Value: 1}, {Key: "ordinal", Value: 1}, {Key: "_id.task", Value: 1}}}},
	}
	cursor, err := s.db.Collection(taskCollection).Aggregate(ctx, pipeline, options.Aggregate().SetBatchSize(64))
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var candidate taskDocument
		if err := cursor.Decode(&candidate); err != nil {
			return nil, err
		}
		ready, err := s.claimDependenciesReady(ctx, project, candidate.ID)
		if err != nil {
			return nil, err
		}
		if ready {
			other, err := s.reservedForAnotherWorker(ctx, project, candidate, agent)
			if err != nil {
				return nil, err
			}
			if !other {
				task, err := s.readClaimTask(ctx, project.ID, candidate.ID.Task)
				return &task, err
			}
		}
	}
	return nil, cursor.Err()
}

// projectTaskFilter scopes all MongoDB task and dependency queries.
func claimQueueFilter(key projectID) bson.D {
	return append(projectTaskFilter(key), bson.E{Key: "value.status", Value: "todo"}, bson.E{Key: "value.humanonly", Value: false},
		unoccupiedRunnerTask(), bson.E{Key: "runner_retry_required", Value: bson.D{{Key: "$ne", Value: true}}})
}

func projectTaskFilter(key projectID) bson.D {
	return bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project}}
}

// claimDependenciesReady evaluates the current prerequisite statuses, including missing rows.
func (s *Store) claimDependenciesReady(ctx context.Context, project projectState, id taskID) (bool, error) {
	filter := append(activeDependencyFilter(project.ID), bson.E{Key: "_id.task", Value: id.Task})
	cursor, err := s.db.Collection(dependencyCollection).Find(ctx, filter)
	if err != nil {
		return false, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var edge struct {
			ID dependencyID `bson:"_id"`
		}
		if err := cursor.Decode(&edge); err != nil {
			return false, err
		}
		task, err := s.readClaimTask(ctx, project.ID, edge.ID.Prerequisite)
		var domain *storage.TaskClaimError
		if errors.As(err, &domain) && domain.Code == "NOT_FOUND" {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if task.Value.Status != "done" && (project.UnblockOn != "review" || task.Value.Status != "review") {
			return false, nil
		}
	}
	return cursor.Err() == nil, cursor.Err()
}

// issueLease allocates a new lease and advances the event cursor inside the project transaction.
func (s *Store) issueLease(ctx context.Context, project *projectState, task taskDocument, agent, runnerRequest string) (*storage.TaskLease, error) {
	lease, err := prepareTaskLease(&task, project.LeaseClock, agent, runnerRequest)
	if err != nil {
		return nil, err
	}
	if err := s.publishTaskLease(ctx, project, task, agent); err != nil {
		return nil, err
	}
	return lease, nil
}

func prepareTaskLease(task *taskDocument, now time.Time, agent, runnerRequest string) (*storage.TaskLease, error) {
	row := &task.Value
	if row.Version == math.MaxInt64 || row.Generation == math.MaxInt64 || row.Attempt == math.MaxInt64 {
		return nil, errors.New("MongoDB task lease counters are exhausted")
	}
	token := "claim_" + rand.Text()
	until := now.Add(storage.DefaultTaskLease)
	row.Status, row.Holder, row.LeaseUntil = "doing", agent, &until
	row.Version++
	row.Generation++
	row.Attempt++
	task.ClaimDigest = digestCredential(token)
	task.Recovery = nil
	task.Preference = nil
	if runnerRequest != "" {
		task.Runner = &runnerOccupation{Request: runnerRequest, Attempt: row.Attempt, Generation: row.Generation}
	}
	return leaseResponse(*row, token), nil
}

func (s *Store) publishTaskLease(ctx context.Context, project *projectState, task taskDocument, agent string) error {
	if err := s.writeLeaseTask(ctx, task); err != nil {
		return err
	}
	return s.appendLeaseEvent(ctx, project, task.Value.ID, agent, "task_claimed", task.Value.Status)
}

// writeLeaseTask persists current task authority, keeping historical submission provenance.
func (s *Store) writeLeaseTask(ctx context.Context, task taskDocument) error {
	result, err := s.db.Collection(taskCollection).UpdateByID(ctx, task.ID, leaseTaskUpdate(task))
	if err == nil && result.MatchedCount != 1 {
		return errors.New("MongoDB fenced task is missing")
	}
	return err
}

func leaseTaskUpdate(task taskDocument) bson.D {
	set := bson.D{{Key: "value", Value: task.Value}}
	unset := bson.D{}
	if history := taskHistoryRemainders(task.Value); history != nil {
		set = append(set, bson.E{Key: taskHistoryTimeField, Value: history})
	} else {
		unset = append(unset, bson.E{Key: taskHistoryTimeField, Value: ""})
	}
	if task.ClaimDigest == "" {
		unset = append(unset, bson.E{Key: "claim_digest", Value: ""})
	} else {
		set = append(set, bson.E{Key: "claim_digest", Value: task.ClaimDigest})
	}
	if task.Recovery == nil {
		unset = append(unset, bson.E{Key: "recovery", Value: ""})
	} else {
		set = append(set, bson.E{Key: "recovery", Value: task.Recovery})
	}
	if task.Submission != nil {
		set = append(set, bson.E{Key: "submission", Value: task.Submission})
	}
	if task.Preference == nil {
		unset = append(unset, bson.E{Key: "preference", Value: ""})
	} else {
		set = append(set, bson.E{Key: "preference", Value: task.Preference})
	}
	if task.Runner == nil {
		unset = append(unset, bson.E{Key: "runner_occupation", Value: ""})
	} else {
		set = append(set, bson.E{Key: "runner_occupation", Value: task.Runner})
	}
	if task.RunnerRetry {
		set = append(set, bson.E{Key: "runner_retry_required", Value: true})
	} else {
		unset = append(unset, bson.E{Key: "runner_retry_required", Value: ""})
	}
	change := bson.D{{Key: "$set", Value: set}}
	if len(unset) != 0 {
		change = append(change, bson.E{Key: "$unset", Value: unset})
	}
	return change
}

// appendLeaseEvent writes a project event at the next fenced cursor.
func (s *Store) appendLeaseEvent(ctx context.Context, project *projectState, task, actor, kind, status string) error {
	return s.appendLeaseEventWithExpiryBatch(ctx, project, task, actor, kind, status, nil)
}

func (s *Store) appendLeaseEventWithExpiryBatch(ctx context.Context, project *projectState, task, actor, kind, status string, batch *expiryBatch) error {
	row, err := nextLeaseEvent(project, task, actor, kind, status, batch)
	if err != nil {
		return err
	}
	update := incrementProjectEventCursor()
	if batch == nil && s.canBulkWriteProjectEvent(ctx) {
		return s.writeCombinedProjectEvent(ctx, project.ID, update, row)
	}
	_, err = s.db.Collection(projectCollection).UpdateByID(ctx, project.ID, update)
	if err != nil {
		return err
	}
	_, err = s.db.Collection(eventCollection).InsertOne(ctx, row)
	return err
}

func incrementProjectEventCursor() bson.D {
	return bson.D{{Key: "$inc", Value: bson.D{{Key: "event_cursor", Value: int64(1)}}}}
}

func nextLeaseEvent(project *projectState, task, actor, kind, status string, batch *expiryBatch) (eventDocument, error) {
	if project.EventCursor == math.MaxInt64 {
		return eventDocument{}, errors.New("MongoDB project event cursor is exhausted")
	}
	project.EventCursor++
	event := storage.RuntimeProjectEvent{Cursor: project.EventCursor, TaskID: task, Actor: actor, Kind: kind, Status: status, At: project.LeaseClock}
	id := eventID{Scope: project.ID, Cursor: event.Cursor}
	return eventDocument{ID: id, Value: event, ExpiryBatch: batch.witness(id)}, nil
}
