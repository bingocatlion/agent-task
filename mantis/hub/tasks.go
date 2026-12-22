package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func readSQLiteTask(ctx context.Context, tx *sql.Tx, project, id string) (Task, error) {
	row, err := sqlite.ReadTask(ctx, tx, project, id)
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, fault("NOT_FOUND", "Task not found.")
	}
	if err != nil {
		return Task{}, err
	}
	return runtimeTask(row), nil
}

func taskInTx(ctx context.Context, tx *sql.Tx, project, id string) (TaskDetail, error) {
	row, err := sqlite.ReadTaskDetail(ctx, tx, project, id)
	if errors.Is(err, sql.ErrNoRows) {
		return TaskDetail{}, fault("NOT_FOUND", "Task not found.")
	}
	if err != nil {
		return TaskDetail{}, err
	}
	documents, err := sqlite.ListDocumentMetadata(ctx, tx, DocumentScope{Project: project, Change: row.Change, TaskID: id}, true)
	if err != nil {
		return TaskDetail{}, err
	}
	detail := runtimeTaskDetail(row)
	detail.Documents = documents
	// Snapshot Git coordinates describe local work. A successor must
	// confirm that the referenced revision is available remotely.
	if snap := detail.Snapshot; snap != nil && (snap.Repo != "" || snap.Branch != "" || snap.Commit != "") {
		detail.WorkspaceRevisionStatus = "needs_confirmation"
	}
	for _, note := range detail.Notes {
		if note.Kind == "review_reject" {
			detail.ReviewFeedback = note.Body
		}
	}
	return detail, nil
}

func (s *Store) GetTask(ctx context.Context, actor Actor, project, id string) (TaskDetail, error) {
	if err := projectAccess(actor, project); err != nil {
		return TaskDetail{}, err
	}
	ctx, err := authorizeTaskCredential(ctx, actor, project, id, storage.CredentialTaskRead)
	if err != nil {
		return TaskDetail{}, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (TaskDetail, error) {
		detail, err := taskInTx(ctx, tx, project, id)
		if err != nil || actor.credentialPolicy != "" {
			return detail, err
		}
		hierarchy, err := sqlite.ReadTaskHierarchy(ctx, tx, project, id, "")
		if err != nil {
			return TaskDetail{}, err
		}
		applyTaskHierarchy(&detail.Task, hierarchy[id])
		return detail, nil
	})
}

func (s *Store) ListTasks(ctx context.Context, actor Actor, project string) ([]Task, error) {
	return s.listTasks(ctx, actor, listTaskInput{Project: project})
}

func (s *Store) listTasks(ctx context.Context, actor Actor, in listTaskInput) ([]Task, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if in.Change != "" && !validID(in.Change) {
		return nil, fault("VALIDATION", "Provide a valid change key.")
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]Task, error) {
		return projectTasksWithDependencies(ctx, tx, actor, in.Project, in.Change)
	})
}

func projectTasksWithDependencies(ctx context.Context, tx *sql.Tx, actor Actor, project, change string) ([]Task, error) {
	rows, err := sqlite.ReadProjectTasks(ctx, tx, project, change)
	if err != nil {
		return nil, err
	}
	tasks := runtimeTasks(rows)
	if actor.credentialPolicy != "" {
		return tasks, nil
	}
	hierarchy, err := sqlite.ReadTaskHierarchy(ctx, tx, project, "", change)
	if err != nil {
		return nil, err
	}
	for index := range tasks {
		applyTaskHierarchy(&tasks[index], hierarchy[tasks[index].ID])
	}
	return tasks, nil
}

func note(ctx context.Context, tx *sql.Tx, task, author, kind, body string, at int64) error {
	return sqlite.AppendTaskNote(ctx, tx, task, author, kind, body, at)
}

func (s *Store) Reap(ctx context.Context) (int64, error) {
	return s.runSQLiteExpiryBatch(ctx, func(tx *sql.Tx, batch string) (int64, error) {
		return sqlite.ReapExpiredTaskLeases(ctx, tx, "", s.now().UnixMilli(), batch)
	})
}

func (s *Store) claimTx(ctx context.Context, tx *sql.Tx, actor Actor, in ClaimInput, taskID string, now int64) (*Claim, error) {
	if !validTaskLabels(in.Labels) {
		return nil, fault("VALIDATION", "Invalid task label filter.")
	}
	if _, err := sqlite.ReapExpiredTaskLeases(ctx, tx, in.Project, now, ""); err != nil {
		return nil, err
	}
	selection := storage.TaskClaimCommand{
		ProjectKey: storage.ProjectKey{Project: in.Project},
		TaskID:     taskID, Change: in.Change, Labels: normalizeTaskLabels(in.Labels),
	}
	id, err := sqlite.ClaimableTaskID(ctx, tx, selection, actor.ID, now)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	token := randomID("claim_")
	if err := sqlite.SetTaskClaim(ctx, tx, id, actor.ID, hash(token), now+s.lease.Milliseconds()); err != nil {
		return nil, err
	}
	if err := event(ctx, tx, in.Project, id, actor.ID, "task_claimed", "doing", now); err != nil {
		return nil, err
	}
	if err := recordHeartbeat(ctx, tx, actor.ID, now, PresenceInput{}); err != nil {
		return nil, err
	}
	d, err := taskInTx(ctx, tx, in.Project, id)
	if err != nil {
		return nil, err
	}
	return &Claim{TaskDetail: d, Token: token}, nil
}

func (s *Store) ClaimNext(ctx context.Context, actor Actor, in ClaimInput) (*Claim, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, "", storage.CredentialTaskClaim)
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "claim-next", RequestID: in.RequestID}
	return s.executeClaim(ctx, actor, key, in, func(tx *sql.Tx, now int64) (*Claim, error) {
		return s.claimTx(ctx, tx, actor, in, "", now)
	})
}

// ClaimTask acquires a lease only for the selected task, under the same
// credential, dependency, dispatch and rework checks as a queue claim.
func (s *Store) ClaimTask(ctx context.Context, actor Actor, in ClaimTaskInput) (*Claim, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskClaim)
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.TaskID) {
		return nil, fault("VALIDATION", "A valid task identifier is required.")
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "claim-task", RequestID: in.RequestID}
	return s.executeClaim(ctx, actor, key, in, func(tx *sql.Tx, now int64) (*Claim, error) {
		claim, err := s.claimTx(ctx, tx, actor, ClaimInput{Project: in.Project}, in.TaskID, now)
		if err != nil || claim != nil {
			return claim, err
		}
		task, err := sqlite.ReadTaskLifecycle(ctx, tx, in.Project, in.TaskID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fault("NOT_FOUND", "Task not found.")
		}
		if err != nil {
			return nil, err
		}
		if task.Status == "todo" {
			dependencies, err := sqlite.ReadTaskDependencies(ctx, tx, in.Project, in.TaskID)
			if err != nil {
				return nil, err
			}
			for _, dep := range dependencies[in.TaskID] {
				if !dep.Satisfied {
					return nil, fault("DEPS_UNMET", "Task prerequisites are not satisfied.")
				}
			}
		}
		return nil, fault("NOT_CLAIMABLE", "The task is unavailable for this Agent.")
	})
}

func (s *Store) requireLease(ctx context.Context, tx *sql.Tx, actor Actor, in LeaseInput, now int64) error {
	if err := requireActive(ctx, tx, actor, now); err != nil {
		return err
	}
	active, err := sqlite.ActiveTaskLease(ctx, tx, in.Project, in.TaskID, actor.ID, hash(in.ClaimToken), in.LeaseGeneration, now)
	if err != nil {
		return err
	}
	if !active {
		return fault("LEASE_LOST", "This Agent no longer holds a valid lease.")
	}
	return nil
}

// renew advances the task and Agent presence using the same transaction and
// clock sample. A delayed request cannot shorten a current deadline.
func (s *Store) renew(ctx context.Context, tx *sql.Tx, id, agentID string, now int64, presence PresenceInput) error {
	if err := sqlite.ExtendTaskLease(ctx, tx, id, now+s.lease.Milliseconds()); err != nil {
		return err
	}
	return recordHeartbeat(ctx, tx, agentID, now, presence)
}

func saveSnapshot(ctx context.Context, tx *sql.Tx, id, agent string, snapshot Snapshot, now int64) error {
	if strings.TrimSpace(snapshot.NextStep) == "" {
		return fault("VALIDATION", "Snapshot next_step is required.")
	}
	buf, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	if len(buf) > 64*1024 {
		return fault("VALIDATION", "Snapshot exceeds 64 KiB.")
	}
	return sqlite.SaveTaskCheckpoint(ctx, tx, id, agent, string(buf), now)
}

func (s *Store) SaveSnapshot(ctx context.Context, actor Actor, in SnapshotInput) (TaskDetail, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskSnapshot)
	if err := workerAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return TaskDetail{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: storage.TaskCheckpointCommand, RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (TaskDetail, error) {
		if err := s.requireLease(ctx, tx, actor, in.LeaseInput, now); err != nil {
			return TaskDetail{}, err
		}
		if err := saveSnapshot(ctx, tx, in.TaskID, actor.ID, in.Snapshot, now); err != nil {
			return TaskDetail{}, err
		}
		if err := s.renew(ctx, tx, in.TaskID, actor.ID, now, PresenceInput{}); err != nil {
			return TaskDetail{}, err
		}
		if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "snapshot_saved", "doing", now); err != nil {
			return TaskDetail{}, err
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

func validateNote(body string) bool { return strings.TrimSpace(body) != "" && len(body) <= 16*1024 }

func (s *Store) Handoff(ctx context.Context, actor Actor, in HandoffInput) (HandoffResult, error) {
	ctx = storage.WithTaskHandoffOperation(ctx, in.Project, in.TaskID, in.ClaimNext, in.Snapshot != nil)
	if err := workerAccess(actor, in.Project); err != nil {
		return HandoffResult{}, err
	}
	if !validID(in.RequestID) || !validateNote(in.Note) ||
		(in.ToStatus != "review" && in.ToStatus != "blocked" && in.ToStatus != "todo") {
		return HandoffResult{}, fault("VALIDATION", "Supply a request ID, note and a review, blocked, or todo target.")
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		return HandoffResult{}, err
	}
	fingerprint := hash(string(encoded))
	var replayNative bool
	findReceipt := func(tx *sql.Tx, now int64) (bool, error) {
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return false, err
		}
		var err error
		replayNative, err = sqlite.HasReturnedHandoffReceipt(ctx, tx, in.Project, actor.ID, in.RequestID)
		if err != nil || replayNative {
			return replayNative, err
		}
		existing, err := sqlite.ReadTaskHandoffReceipt(ctx, tx, actor.ID, in.RequestID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if existing.Fingerprint != fingerprint {
			return false, fault("CONFLICT", "Request ID was used for a different handoff.")
		}
		return true, nil
	}
	prior, err := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (HandoffResult, error) {
		found, err := findReceipt(tx, s.now().UnixMilli())
		if err != nil {
			return HandoffResult{}, err
		}
		if !found {
			return HandoffResult{}, errSQLiteReceiptMissing
		}
		return s.resolveHandoff(ctx, tx, actor, in, fingerprint, replayNative, true)
	})
	if !errors.Is(err, errSQLiteReceiptMissing) {
		return prior, err
	}
	// Commit the handoff first. A second transaction returns or durably records one next claim.
	committed, err := commandTx(ctx, s.db, in.RequestID, func(tx *sql.Tx) (struct{}, error) {
		now := s.now().UnixMilli()
		found, err := findReceipt(tx, now)
		if found || err != nil {
			return struct{}{}, err
		}
		if err := s.requireLease(ctx, tx, actor, in.LeaseInput, now); err != nil {
			return struct{}{}, err
		}
		if err := requireSettledTaskDispatch(ctx, tx, in.Project, in.TaskID); err != nil {
			return struct{}{}, err
		}
		if in.Snapshot != nil {
			if err := saveSnapshot(ctx, tx, in.TaskID, actor.ID, *in.Snapshot, now); err != nil {
				return struct{}{}, err
			}
		}
		if err := note(ctx, tx, in.TaskID, actor.ID, "handoff", in.Note, now); err != nil {
			return struct{}{}, err
		}
		if err := sqlite.FinishTaskAttempt(ctx, tx, in.TaskID, actor.ID, in.ToStatus); err != nil {
			return struct{}{}, err
		}
		if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "task_handoff", in.ToStatus, now); err != nil {
			return struct{}{}, err
		}
		task, err := taskInTx(ctx, tx, in.Project, in.TaskID)
		if err != nil {
			return struct{}{}, err
		}
		payload, err := json.Marshal(HandoffResult{Task: task})
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, sqlite.SaveTaskHandoffReceipt(ctx, tx, actor.ID, in.RequestID, sqlite.TaskHandoffReceipt{
			Fingerprint: fingerprint, Response: string(payload), WantsNext: in.ClaimNext,
		})
	})
	_, err = recoverSQLiteCommandReceipt(ctx, s.db, in.RequestID, committed, err, func(tx *sql.Tx, _ error) (struct{}, error) {
		found, err := findReceipt(tx, s.now().UnixMilli())
		if err == nil && !found {
			err = sql.ErrNoRows
		}
		return struct{}{}, err
	})
	if err != nil {
		return HandoffResult{}, err
	}
	result, err := commandTx(ctx, s.db, in.RequestID, func(tx *sql.Tx) (HandoffResult, error) {
		return s.resolveHandoff(ctx, tx, actor, in, fingerprint, replayNative, false)
	})
	return recoverSQLiteCommandReceipt(ctx, s.db, in.RequestID, result, err, func(tx *sql.Tx, _ error) (HandoffResult, error) {
		return s.resolveHandoff(ctx, tx, actor, in, fingerprint, replayNative, true)
	})
}
