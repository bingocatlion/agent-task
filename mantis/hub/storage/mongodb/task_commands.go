// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"
	"strings"

	"mantis.local/mantis/hub/storage"
)

const releaseTaskCommand = "release-task"

type taskCommand struct {
	storage.TaskAccess
	kind, requestID, fingerprint string
	ownerOnly                    bool
}

type taskCommandApply func(context.Context, storage.RuntimeActor, *projectState, *taskDocument) error

// executeTaskCommand revalidates authority before replay or mutation. A replay
// uses the committed receipt before reading the current task or lease.
func (s *Store) executeTaskCommand(ctx context.Context, command taskCommand, apply taskCommandApply) (storage.RuntimeTask, error) {
	var empty storage.RuntimeTask
	if err := validateTaskAccess(command.TaskAccess); err != nil {
		return empty, err
	}
	if command.requestID != "" && (!identifier.MatchString(command.requestID) || !storage.ValidSHA256(command.fingerprint)) {
		return empty, fault("VALIDATION", "Supply a valid request ID and SHA-256 fingerprint.")
	}
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(command.ProjectKey), command.requestID, func(ctx context.Context, replayOnly bool) (storage.RuntimeTask, error) {
		actor, project, err := s.fenceTaskCommand(ctx, command)
		if err != nil {
			return empty, err
		}
		key := receiptID{Scope: project.ID, Principal: actor.ID, Kind: command.kind, Request: command.requestID}
		if command.requestID != "" {
			if prior, found, err := readTaskResultReceipt[storage.RuntimeTask](ctx, s, key, command.fingerprint); found || err != nil {
				if err == nil && (prior.ID != command.TaskID || prior.Project != command.Project) {
					return empty, errors.New("MongoDB task command receipt does not match the requested task")
				}
				return prior, err
			}
		}
		if replayOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		task, err := s.readClaimTask(ctx, project.ID, command.TaskID)
		if err != nil {
			var domain *storage.TaskClaimError
			if command.kind == releaseTaskCommand && !actor.Owner && errors.As(err, &domain) && domain.Code == "NOT_FOUND" {
				err = leaseLost()
			}
			return empty, err
		}
		if err := apply(ctx, actor, &project, &task); err != nil {
			return empty, err
		}
		rows := []storage.RuntimeTask{task.Value}
		if err := s.hydrateRuntimeDependencies(ctx, project, rows); err != nil {
			return empty, err
		}
		result := rows[0]
		result.Notes = result.Notes[max(0, len(result.Notes)-100):]
		if command.requestID != "" {
			return result, saveTaskResultReceipt(ctx, s, key, command.fingerprint, result)
		}
		return result, nil
	})
}

func (s *Store) fenceTaskCommand(ctx context.Context, command taskCommand) (storage.RuntimeActor, projectState, error) {
	actor, err := s.fenceActor(ctx, command.Tenant, command.Project, command.Credential)
	if err != nil {
		return actor, projectState{}, err
	}
	if !actor.Owner && (command.ownerOnly || actor.Reviewer || (actor.Scope != "write" && actor.Scope != "admin")) {
		return actor, projectState{}, fault("FORBIDDEN", "Write permission is required for this task command.")
	}
	project, err := s.fenceLeaseProject(ctx, command.ProjectKey)
	if err != nil || actor.Owner {
		return actor, project, err
	}
	_, err = s.workerCredentialDeadline(ctx, project, command.Credential)
	return actor, project, err
}

// ReleaseRuntimeTask removes a lease and its recovery ticket with the release note and receipt.
func (s *Store) ReleaseRuntimeTask(ctx context.Context, in storage.RuntimeTaskRelease) (storage.RuntimeTask, error) {
	if in.RequestID == "" || !validLifecycleNote(in.Reason) || in.ExpectedVersion < 0 || in.LeaseGeneration < 0 {
		return storage.RuntimeTask{}, fault("VALIDATION", "Supply a task, request ID and valid release reason.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRelease)
	command := taskCommand{TaskAccess: in.TaskAccess, kind: releaseTaskCommand, requestID: in.RequestID, fingerprint: in.InputSHA256}
	return s.executeTaskCommand(ctx, command, func(ctx context.Context, actor storage.RuntimeActor, project *projectState, task *taskDocument) error {
		if actor.Owner && (in.ExpectedVersion == 0 || in.LeaseGeneration == 0) {
			return fault("VALIDATION", "Owner releases require the inspected version and lease generation.")
		}
		row := &task.Value
		if !actor.Owner && !activeLease(*task, actor.ID, in.ClaimToken, in.LeaseGeneration, project.LeaseClock) {
			return leaseLost()
		}
		if in.ExpectedVersion != 0 && row.Version != in.ExpectedVersion {
			return taskVersionConflict()
		}
		if row.Status != "doing" || (in.LeaseGeneration != 0 && row.Generation != in.LeaseGeneration) {
			return leaseLost()
		}
		if task.Runner != nil {
			return runnerStillOccupied()
		}
		if row.Version == math.MaxInt64 {
			return errors.New("MongoDB task version is exhausted")
		}
		row.Status, row.Holder, row.LeaseUntil = "todo", "", nil
		row.Version++
		task.ClaimDigest, task.Recovery = "", nil
		kind := "task_released"
		if actor.Owner {
			kind = "task_force_released"
		}
		if err := s.appendTaskTimeline(ctx, project, row, actor.ID, actor.ID, kind, kind, in.Reason); err != nil {
			return err
		}
		return s.writeLeaseTask(ctx, *task)
	})
}

// AddRuntimeTaskNote checks and renews the current lease when recording worker progress.
func (s *Store) AddRuntimeTaskNote(ctx context.Context, in storage.RuntimeTaskNoteInput) (storage.RuntimeTask, error) {
	if !validLifecycleNote(in.Body) || in.LeaseGeneration < 0 {
		return storage.RuntimeTask{}, fault("VALIDATION", "Supply a valid, non-empty note up to 16 KiB.")
	}
	switch in.Kind {
	case "progress", "decision", "question", "review":
	default:
		return storage.RuntimeTask{}, fault("VALIDATION", "Use a progress, decision, question or review note.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskNote)
	command := taskCommand{TaskAccess: in.TaskAccess, kind: storage.TaskNoteCommand, requestID: in.RequestID, fingerprint: in.InputSHA256}
	return s.executeTaskCommand(ctx, command, func(ctx context.Context, actor storage.RuntimeActor, project *projectState, task *taskDocument) error {
		row := &task.Value
		if row.HumanOnly && !actor.Owner {
			return fault("FORBIDDEN", "Only the Owner can annotate a human-only task.")
		}
		if in.ClaimToken != "" || in.LeaseGeneration != 0 || (!actor.Owner && (row.Status == "doing" || in.Kind == "progress")) {
			if !activeLease(*task, actor.ID, in.ClaimToken, in.LeaseGeneration, project.LeaseClock) {
				return leaseLost()
			}
			extendLease(row, project.LeaseClock)
			if err := s.updateWorkerPresence(ctx, *project, actor.ID, "", ""); err != nil {
				return err
			}
		}
		if err := s.appendTaskTimeline(ctx, project, row, actor.ID, actor.ID, "task_note_added", in.Kind, in.Body); err != nil {
			return err
		}
		return s.writeLeaseTask(ctx, *task)
	})
}

func validLifecycleNote(text string) bool {
	return storage.ValidTaskText(text) && strings.TrimSpace(text) != "" && len(text) <= 16*1024
}

func taskVersionConflict() error {
	return fault("VERSION_CONFLICT", "Task changed since it was inspected.")
}
