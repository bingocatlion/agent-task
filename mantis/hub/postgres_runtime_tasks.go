// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) activeLease(actor Actor, in LeaseInput) storage.ActiveTaskLease {
	return storage.ActiveTaskLease{TaskAccess: s.taskAccess(actor, in.Project, in.TaskID),
		ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration}
}

func (s *PostgresRuntime) issuedClaim(ctx context.Context, actor Actor, project string, ticket *storage.TaskLease, err error) (*Claim, error) {
	if err != nil || ticket == nil {
		return nil, err
	}
	detail := TaskDetail{Task: Task{ID: ticket.TaskID, Project: project}}
	if canReadCredentialTask(ctx, actor, project, ticket.TaskID) {
		detail, err = s.getTask(ctx, actor, project, ticket.TaskID)
		if err != nil {
			return nil, err
		}
		setIssuedCheckpoint(&detail, ticket)
	}
	setIssuedLease(&detail, ticket)
	return &Claim{TaskDetail: detail, Token: ticket.Token}, nil
}

func setIssuedCheckpoint(detail *TaskDetail, ticket *storage.TaskLease) {
	if ticket.Checkpoint != nil {
		detail.Snapshot, detail.SnapshotAuthor = &ticket.Checkpoint.Snapshot, ticket.Checkpoint.Author
	}
}

func setIssuedLease(detail *TaskDetail, ticket *storage.TaskLease) {
	detail.Status, detail.ClaimedBy, detail.LeaseUntil = "doing", ticket.AgentID, &ticket.LeaseUntil
	detail.LeaseGeneration, detail.Attempt, detail.Version = ticket.LeaseGeneration, int(ticket.Attempt), ticket.Version
}

func (s *PostgresRuntime) nextTask(ctx context.Context, actor Actor, in nextTaskRuleInput) (*claimRuleResult, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if err := in.taskRuleBaseline.normalize(); err != nil {
		return nil, err
	}
	source, err := json.Marshal(in.ClaimInput)
	if err != nil {
		return nil, err
	}
	lease, err := s.schema.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: s.projectKey(in.Project),
		Change: in.Change, Labels: in.Labels, RequestID: in.RequestID, Credential: actor.runtimeCredential,
		SQLiteInputSHA256: hash(string(source))})
	claim, err := s.issuedClaim(ctx, actor, in.Project, lease, err)
	if err != nil || claim == nil {
		return nil, err
	}
	return &claimRuleResult{Claim: claim, taskRuleNotice: readTaskRuleNotice(ctx, actor, claim.Task, in.taskRuleBaseline, s.rules)}, nil
}

func (s *PostgresRuntime) claimTask(ctx context.Context, actor Actor, in ClaimTaskInput) (*Claim, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.TaskID) {
		return nil, fault("VALIDATION", "A valid task identifier is required.")
	}
	source, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	timing := storage.PostgresClaimTimingFrom(ctx)
	var started time.Time
	if timing != nil {
		started = time.Now()
	}
	lease, err := s.schema.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: s.projectKey(in.Project),
		TaskID: in.TaskID, RequestID: in.RequestID, Credential: actor.runtimeCredential, SQLiteInputSHA256: hash(string(source))})
	if timing == nil {
		return s.issuedClaim(ctx, actor, in.Project, lease, err)
	}
	timing.Transaction = time.Since(started)
	claim, err := s.issuedClaim(ctx, actor, in.Project, lease, err)
	timing.Detail = time.Since(started) - timing.Transaction
	return claim, err
}

func (s *PostgresRuntime) heartbeat(ctx context.Context, actor Actor, in heartbeatRuleInput) (heartbeatRuleResult, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return heartbeatRuleResult{}, err
	}
	if err := in.taskRuleBaseline.normalize(); err != nil {
		return heartbeatRuleResult{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return heartbeatRuleResult{}, err
	}
	command := storage.TaskHeartbeat{ActiveTaskLease: s.activeLease(actor, in.LeaseInput),
		Machine: in.Machine, Model: in.Model, Progress: in.Progress}
	timing := storage.PostgresHeartbeatTimingFrom(ctx)
	var leaseStarted time.Time
	if timing != nil {
		leaseStarted = time.Now()
	}
	finish := func(detail TaskDetail) heartbeatRuleResult {
		if timing != nil {
			timing.Lease = time.Since(leaseStarted)
		}
		notice := readTaskRuleNotice(ctx, actor, detail.Task, in.taskRuleBaseline, s.rules)
		if timing != nil {
			timing.Rules = time.Since(leaseStarted) - timing.Lease
		}
		return heartbeatRuleResult{TaskDetail: detail, taskRuleNotice: notice}
	}
	if in.RequestID != "" {
		payload, err := json.Marshal(in.HeartbeatInput)
		if err != nil {
			return heartbeatRuleResult{}, err
		}
		out, err := s.schema.HeartbeatRuntimeTask(ctx, storage.RuntimeTaskHeartbeat{
			TaskHeartbeat: command, RequestID: in.RequestID, InputSHA256: hash(string(payload)),
		})
		detail, err := runtimeTaskCommandResult(out, err)
		if err != nil {
			return heartbeatRuleResult{}, err
		}
		detail = filterTaskOutcome(ctx, actor, detail)
		return finish(detail), nil
	}
	if backend, ok := s.schema.(storage.RuntimeHeartbeatDetail); ok && canReadCredentialTask(ctx, actor, in.Project, in.TaskID) {
		row, err := backend.HeartbeatTaskDetail(ctx, command)
		if err != nil {
			return heartbeatRuleResult{}, err
		}
		detail := filterTaskCredential(actor, runtimeTaskDetail(row))
		return finish(detail), nil
	}
	lease, err := s.schema.TaskLeases().Heartbeat(ctx, command)
	claim, err := s.issuedClaim(ctx, actor, in.Project, lease, err)
	if err != nil {
		return heartbeatRuleResult{}, err
	}
	return finish(claim.TaskDetail), nil
}

func (s *PostgresRuntime) saveSnapshot(ctx context.Context, actor Actor, in SnapshotInput) (TaskDetail, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return TaskDetail{}, err
	}
	if in.RequestID != "" {
		payload, err := json.Marshal(in)
		if err != nil {
			return TaskDetail{}, err
		}
		out, err := s.schema.SaveRuntimeTaskCheckpoint(ctx, storage.RuntimeTaskCheckpoint{
			ActiveTaskLease: s.activeLease(actor, in.LeaseInput),
			Snapshot:        in.Snapshot, RequestID: in.RequestID, InputSHA256: hash(string(payload)),
		})
		result, err := runtimeTaskCommandResult(out, err)
		return filterTaskOutcome(ctx, actor, result), err
	}
	active := s.activeLease(actor, in.LeaseInput)
	if backend, ok := s.schema.(storage.RuntimeCheckpointDetail); ok && actor.credentialPolicy == "" {
		row, ticket, err := backend.SaveCheckpointAndReadTask(ctx, active, in.Snapshot)
		if err != nil {
			return TaskDetail{}, err
		}
		detail := runtimeTaskDetail(row)
		setIssuedCheckpoint(&detail, ticket)
		setIssuedLease(&detail, ticket)
		return detail, nil
	}
	lease, err := s.schema.TaskLeases().SaveCheckpoint(ctx, active, in.Snapshot)
	claim, err := s.issuedClaim(ctx, actor, in.Project, lease, err)
	if err != nil {
		return TaskDetail{}, err
	}
	return claim.TaskDetail, nil
}

func (s *PostgresRuntime) prepareResume(ctx context.Context, actor Actor, in PrepareResumeInput) (ResumeCredential, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return ResumeCredential{}, err
	}
	ticket, err := s.schema.TaskLeases().PrepareResumeWithReceipt(ctx, storage.TaskRecoveryPreparation{
		TaskAccess: s.taskAccess(actor, in.Project, in.TaskID), LeaseGeneration: in.LeaseGeneration, RequestID: in.RequestID,
	})
	return ResumeCredential{RecoveryToken: ticket.Token, ExpiresAt: ticket.ExpiresAt}, err
}

func (s *PostgresRuntime) resumeTask(ctx context.Context, actor Actor, in ResumeTaskInput) (Claim, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return Claim{}, err
	}
	lease, err := s.schema.TaskLeases().Resume(ctx, s.taskAccess(actor, in.Project, in.TaskID), in.RecoveryToken)
	claim, err := s.issuedClaim(ctx, actor, in.Project, lease, err)
	if err != nil {
		return Claim{}, err
	}
	return *claim, nil
}

func (s *PostgresRuntime) handoff(ctx context.Context, actor Actor, in HandoffInput) (HandoffResult, error) {
	if err := workerAccess(actor, in.Project); err != nil {
		return HandoffResult{}, err
	}
	source, err := json.Marshal(in)
	if err != nil {
		return HandoffResult{}, err
	}
	result, err := s.schema.TaskLeases().Handoff(ctx, storage.TaskHandoff{ActiveTaskLease: s.activeLease(actor, in.LeaseInput),
		ToStatus: in.ToStatus, Note: in.Note, Snapshot: in.Snapshot, ClaimNext: in.ClaimNext, RequestID: in.RequestID,
		SQLiteInputSHA256: hash(string(source))})
	if err != nil {
		return HandoffResult{}, err
	}
	if len(result.ImportedResponse) != 0 {
		return s.importedHandoff(ctx, actor, in, result)
	}
	current := TaskDetail{Task: Task{ID: in.TaskID, Project: in.Project}}
	if canReadCredentialTask(ctx, actor, in.Project, in.TaskID) {
		current, err = s.getTask(ctx, actor, in.Project, in.TaskID)
		if err != nil {
			return HandoffResult{}, err
		}
		if result.Checkpoint != nil {
			current.Snapshot, current.SnapshotAuthor = &result.Checkpoint.Snapshot, result.Checkpoint.Author
		}
	}
	current.Status, current.Version, current.ClaimedBy, current.LeaseUntil = result.Status, result.Version, "", nil
	if result.SubmissionRevision != 0 {
		current.SubmissionRevision = int(result.SubmissionRevision)
	}
	next, err := s.issuedClaim(ctx, actor, in.Project, result.Next, nil)
	return HandoffResult{Task: current, Next: next, NextLeaseLost: result.NextLeaseLost}, err
}

func (s *PostgresRuntime) importedHandoff(ctx context.Context, actor Actor, in HandoffInput, result storage.TaskHandoffResult) (HandoffResult, error) {
	var original HandoffResult
	if err := json.Unmarshal(result.ImportedResponse, &original); err != nil {
		return HandoffResult{}, err
	}
	if original.Task.ID != in.TaskID || original.Task.Project != in.Project {
		return HandoffResult{}, errors.New("imported handoff receipt has an invalid task coordinate")
	}
	detail := original.Task
	if !canReadCredentialTask(ctx, actor, in.Project, in.TaskID) {
		detail = TaskDetail{Task: Task{ID: in.TaskID, Project: in.Project, Status: detail.Status, Version: detail.Version,
			SubmissionRevision: detail.SubmissionRevision}}
	}
	next, err := s.issuedClaim(ctx, actor, in.Project, result.Next, nil)
	return HandoffResult{Task: detail, Next: next, NextLeaseLost: result.NextLeaseLost}, err
}

func (s *PostgresRuntime) review(ctx context.Context, actor Actor, in ReviewInput) (TaskDetail, error) {
	if err := reviewAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	var revision int64
	if in.ExpectedRevision != nil {
		if *in.ExpectedRevision <= 0 {
			return TaskDetail{}, fault("VALIDATION", "A positive submission revision is required.")
		}
		revision = int64(*in.ExpectedRevision)
	}
	result, err := s.schema.TaskReviews().Review(ctx, storage.TaskReview{TaskAccess: s.taskAccess(actor, in.Project, in.TaskID),
		Verdict: in.Verdict, Note: in.Note, Revision: revision, RequestID: in.RequestID})
	if err != nil {
		return TaskDetail{}, err
	}
	return s.reviewedTask(ctx, actor, in.Project, result)
}

func (s *PostgresRuntime) reviewedTask(ctx context.Context, actor Actor, project string, result storage.TaskReviewResult) (TaskDetail, error) {
	if len(result.ImportedResponse) != 0 {
		var task TaskDetail
		err := json.Unmarshal(result.ImportedResponse, &task)
		return task, err
	}
	if result.Task != nil {
		return runtimeTaskDetail(*result.Task), nil
	}
	// Receipts written before the response was stored contain decision coordinates only.
	task := TaskDetail{Task: Task{ID: result.TaskID, Project: project}}
	var err error
	if canReadCredentialTask(ctx, actor, project, result.TaskID) {
		task, err = s.getTask(ctx, actor, project, result.TaskID)
	}
	task.Status, task.Version, task.SubmissionRevision = result.Status, result.Version, int(result.Revision)
	return task, err
}

func (s *PostgresRuntime) reviewBatch(ctx context.Context, actor Actor, in BatchReviewInput) (BatchReviewReport, error) {
	if err := reviewAccess(actor, in.Project); err != nil {
		return BatchReviewReport{}, err
	}
	if len(in.Items) == 0 || len(in.Items) > storage.MaxReviewBatchSize {
		return BatchReviewReport{}, fault("VALIDATION", "Supply between 1 and 100 review items.")
	}
	items := make([]storage.TaskReviewItem, 0, len(in.Items))
	for _, item := range in.Items {
		items = append(items, storage.TaskReviewItem{TaskID: item.TaskID, Verdict: item.Verdict,
			Note: item.Note, Revision: int64(item.Revision), RequestID: item.Request})
	}
	decisions, err := s.schema.TaskReviews().ReviewBatch(ctx, storage.TaskReviewBatch{
		ProjectKey: s.projectKey(in.Project), Credential: actor.runtimeCredential, Items: items,
	})
	if err != nil {
		return BatchReviewReport{}, err
	}
	report := BatchReviewReport{Results: make([]BatchReviewResult, 0, len(decisions))}
	for _, item := range decisions {
		result := BatchReviewResult{TaskID: item.TaskID}
		if item.Error != nil {
			result.Error = PublicFault(item.Error)
		} else {
			task, err := s.reviewedTask(ctx, actor, in.Project, *item.Decision)
			if err != nil {
				result.Error = PublicFault(err)
			} else {
				result.Task = &task
			}
		}
		report.Results = append(report.Results, result)
	}
	return report, nil
}
