package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// ReleaseTaskInput is either a voluntary release of a held lease or an
// Owner release of an explicitly inspected task version and lease generation.
type ReleaseTaskInput struct {
	Project         string `json:"project"`
	TaskID          string `json:"task_id"`
	ClaimToken      string `json:"claim_token,omitempty"`
	LeaseGeneration int64  `json:"lease_generation,omitempty"`
	ExpectedVersion int64  `json:"expected_version,omitempty"`
	RequestID       string `json:"request_id"`
	Reason          string `json:"reason"`
}

// ReleaseTask invalidates one lease and publishes its reason and receipt.
func (s *Store) ReleaseTask(ctx context.Context, actor Actor, in ReleaseTaskInput) (TaskDetail, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRelease)
	if err := writeAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskRelease(actor, in); err != nil {
		return TaskDetail{}, err
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "release-task", RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, encoded, func(tx *sql.Tx, now int64) (TaskDetail, error) {
		if err := s.authorizeLeaseRelease(ctx, tx, actor, in, now); err != nil {
			return TaskDetail{}, err
		}
		if err := sqlite.ReleaseTaskLease(ctx, tx, in.Project, in.TaskID); err != nil {
			return TaskDetail{}, err
		}
		kind := "task_released"
		if actor.Owner {
			kind = "task_force_released"
		}
		if err := note(ctx, tx, in.TaskID, actor.ID, kind, in.Reason, now); err != nil {
			return TaskDetail{}, err
		}
		if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, kind, "todo", now); err != nil {
			return TaskDetail{}, err
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

func validateTaskRelease(actor Actor, in ReleaseTaskInput) error {
	if !validID(in.TaskID) || !validID(in.RequestID) || !validateNote(in.Reason) ||
		in.LeaseGeneration < 0 || in.ExpectedVersion < 0 ||
		(actor.Owner && (in.LeaseGeneration == 0 || in.ExpectedVersion == 0)) {
		return fault("VALIDATION", "Supply a task, request ID and reason. Owner releases also require the inspected version and generation.")
	}
	return nil
}

// authorizeLeaseRelease checks the current lease and unresolved execution
// together so a released task cannot leave a duplicate Runner attempt.
func (s *Store) authorizeLeaseRelease(ctx context.Context, tx *sql.Tx, actor Actor, in ReleaseTaskInput, now int64) error {
	if !actor.Owner {
		if err := s.requireLease(ctx, tx, actor, LeaseInput{
			Project: in.Project, TaskID: in.TaskID, ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration,
		}, now); err != nil {
			return err
		}
	}
	task, err := sqlite.ReadTaskLifecycle(ctx, tx, in.Project, in.TaskID)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("NOT_FOUND", "Task not found.")
	}
	if err != nil {
		return err
	}
	if in.ExpectedVersion != 0 && task.Version != in.ExpectedVersion {
		return fault("VERSION_CONFLICT", "Task changed since it was inspected.")
	}
	if task.Status != "doing" || (in.LeaseGeneration != 0 && task.Generation != in.LeaseGeneration) {
		return fault("LEASE_LOST", "This inspected lease is no longer current.")
	}
	return requireSettledTaskDispatch(ctx, tx, in.Project, in.TaskID)
}
