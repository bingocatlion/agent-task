// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

// Heartbeat renews the current lease. The response returns the supplied secret only to its holder.
func (s *Store) Heartbeat(ctx context.Context, in storage.TaskHeartbeat) (*storage.TaskLease, error) {
	row, err := s.heartbeat(ctx, storage.RuntimeTaskHeartbeat{TaskHeartbeat: in})
	if err != nil {
		return nil, err
	}
	return leaseResponse(row, in.ClaimToken), nil
}

// HeartbeatRuntimeTask records an explicit heartbeat with a stable response receipt.
func (s *Store) HeartbeatRuntimeTask(ctx context.Context, in storage.RuntimeTaskHeartbeat) (storage.RuntimeTask, error) {
	if !identifier.MatchString(in.RequestID) || len(in.InputSHA256) != 64 {
		return storage.RuntimeTask{}, fault("VALIDATION", "Supply a valid request ID and input digest.")
	}
	return s.heartbeat(ctx, in)
}

// heartbeat commits lease renewal, presence and incidental progress in one transaction.
func (s *Store) heartbeat(ctx context.Context, in storage.RuntimeTaskHeartbeat) (storage.RuntimeTask, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.RuntimeTask{}, err
	}
	if in.LeaseGeneration < 0 || in.ClaimToken == "" {
		return storage.RuntimeTask{}, fault("VALIDATION", "A claim credential and valid lease generation are required.")
	}
	if utf8.RuneCountInString(in.Progress) > storage.TaskProgressLimit || len(in.Machine) > 128 || len(in.Model) > 128 ||
		!storage.ValidTaskText(in.Progress, in.Machine, in.Model) {
		return storage.RuntimeTask{}, fault("VALIDATION", "Supply valid heartbeat text, with progress up to 500 characters and machine and model up to 128 bytes.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskHeartbeat)
	scope := keyForProject(in.ProjectKey)
	quiet := s.writeAdmission && in.RequestID == "" && strings.TrimSpace(in.Progress) == ""
	apply := func(ctx context.Context, replayOnly bool) (storage.RuntimeTask, error) {
		actor, project, _, err := s.authorizeLeaseWorker(ctx, in.ProjectKey, in.Credential, quiet || s.readOnlyTransaction(ctx))
		if err != nil {
			return storage.RuntimeTask{}, err
		}
		key := receiptID{Scope: project.ID, Principal: actor.ID, Kind: storage.TaskHeartbeatCommand, Request: in.RequestID}
		if in.RequestID != "" {
			if prior, found, err := readTaskResultReceipt[storage.RuntimeTask](ctx, s, key, in.InputSHA256); found || err != nil {
				if err == nil && (prior.ID != in.TaskID || prior.Project != in.Project) {
					return storage.RuntimeTask{}, errors.New("MongoDB heartbeat receipt does not match its task")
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
		if err := s.renewTask(ctx, &project, &task, actor.ID, in.TaskHeartbeat); err != nil {
			return storage.RuntimeTask{}, err
		}
		if in.RequestID != "" {
			return task.Value, saveTaskResultReceipt(ctx, s, key, in.InputSHA256, task.Value)
		}
		return task.Value, nil
	}
	if quiet {
		renew := func(ctx context.Context) (storage.RuntimeTask, error) { return apply(ctx, false) }
		return runTransaction(ctx, s.db.Client(), "", guardedTenantWrite(s, quietHeartbeatLane(scope, in.TaskID), renew))
	}
	return runTenantMutationWithContendedReceipt(ctx, s, scope, in.RequestID, apply)
}

// renewTask applies a heartbeat and throttles progress notes per task and Agent.
func (s *Store) renewTask(ctx context.Context, project *projectState, task *taskDocument, agent string, in storage.TaskHeartbeat) error {
	extendLease(&task.Value, project.LeaseClock)
	progress := strings.TrimSpace(in.Progress)
	if progress != "" && !hasRecentProgress(task.Value, agent, *project) {
		if err := s.appendLeaseEvent(ctx, project, task.Value.ID, agent, "task_note_added", task.Value.Status); err != nil {
			return err
		}
		task.Value.Notes = append(task.Value.Notes, storage.RuntimeNote{ID: project.EventCursor, Author: agent, Kind: "progress",
			Body: progress, Created: project.LeaseClock})
	}
	if err := s.updateWorkerPresence(ctx, *project, agent, in.Machine, in.Model); err != nil {
		return err
	}
	return s.writeLeaseTask(ctx, *task)
}

// hasRecentProgress checks the rate limit at the transaction's database time.
func hasRecentProgress(row storage.RuntimeTask, agent string, project projectState) bool {
	since := project.LeaseClock.Add(-storage.TaskProgressInterval)
	for _, note := range row.Notes {
		if note.Author == agent && note.Kind == "progress" && note.Created.After(since) {
			return true
		}
	}
	return false
}

// updateWorkerPresence updates the fenced identity without dropping an omitted machine or model.
func (s *Store) updateWorkerPresence(ctx context.Context, project projectState, agent, machine, model string) error {
	result, err := s.db.Collection(agentCollection).UpdateByID(ctx, agentID{Tenant: project.ID.Tenant, Actor: agent},
		workerPresenceUpdate(project.LeaseClock, machine, model))
	if err == nil && result.MatchedCount != 1 {
		return errors.New("MongoDB fenced Agent is missing")
	}
	return err
}

func workerPresenceUpdate(now time.Time, machine, model string) mongo.Pipeline {
	previous := bson.D{{Key: "$ifNull", Value: bson.A{"$last_heartbeat_at", now}}}
	caughtUp := bson.D{{Key: "$gte", Value: bson.A{now, previous}}}
	fields := bson.D{
		{Key: "last_heartbeat_at", Value: bson.D{{Key: "$max", Value: bson.A{"$last_heartbeat_at", now}}}},
		{Key: heartbeatBeforeMillisField, Value: bson.D{{Key: "$cond", Value: bson.A{caughtUp, "$$REMOVE", "$" + heartbeatBeforeMillisField}}}},
	}
	for _, field := range workerPresenceFields(machine, model) {
		fields = append(fields, bson.E{Key: field.Key, Value: bson.D{{Key: "$literal", Value: field.Value}}})
	}
	return mongo.Pipeline{{{Key: "$set", Value: fields}}}
}

func workerPresenceFields(machine, model string) bson.D {
	set := bson.D{}
	if machine != "" {
		set = append(set, bson.E{Key: "machine", Value: machine})
	}
	if model != "" {
		set = append(set, bson.E{Key: "model", Value: model})
	}
	return set
}
