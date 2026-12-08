// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

// ObserveRunnerDispatch records verified platform results under the outbox lease.
func (s *Store) ObserveRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, claim string, in storage.RunnerObservation) (storage.Dispatch, error) {
	var empty storage.Dispatch
	if !validRunnerRef(ref) || !identifier.MatchString(claim) || len(in.Evidence) > 16*1024 || !storage.ValidTaskText(in.Evidence) {
		return empty, fault("VALIDATION", "Supply a valid Runner dispatch, outbox claim and evidence.")
	}
	switch in.Status {
	case "running", "succeeded", "failed", "cancelled", "unresolved":
	default:
		return empty, fault("VALIDATION", "Unrecognized Runner status.")
	}
	progressMarker := ""
	if !(storage.Dispatch{Status: in.Status}).Terminal() {
		progressMarker = rand.Text()
	}
	apply := func(ctx context.Context) (storage.Dispatch, error) {
		row, project, authorized, err := s.lockRunnerDispatch(ctx, ref)
		if err != nil {
			return empty, err
		}
		if row.Value.Terminal() {
			return replayRunnerTerminalObservation(row, in)
		}
		if !ownsRunnerWork(row.Work, claim, project.LeaseClock) {
			return empty, fault("LEASE_LOST", "Another worker owns the Runner outbox entry.")
		}
		if in.Status == "unresolved" && in.RunID == "" && row.Value.RunID != "" {
			return row.Value, nil
		}
		if err := verifyObservationRun(row.Value, in); err != nil {
			return empty, err
		}
		task, err := s.readClaimTask(ctx, project.ID, row.Value.TaskID)
		if err != nil {
			return empty, err
		}
		row.Value.Status, row.Value.RunID = in.Status, in.RunID
		current := row.ownsTask(task)
		active := current && authorized && heldBy(task.Value, row.Agent, project.LeaseClock)
		if progressMarker != "" {
			row.Work.ProgressObservation = progressMarker
		}
		if row.Value.Terminal() {
			row.Value.ReleasePending = current && !active
			row.Work, row.Evidence = nil, in.Evidence
			row.ResultDigest = digestCredential(in.Evidence)
			row.TerminalResponse, err = json.Marshal(row.Value)
			if err != nil {
				return empty, err
			}
			if err := s.finishRunnerObservation(ctx, &project, &task, row, active); err != nil {
				return empty, err
			}
		} else if active && row.Value.Status == "running" && !row.Value.CancelRequested {
			extendLease(&task.Value, project.LeaseClock)
			if err := s.writeLeaseTask(ctx, task); err != nil {
				return empty, err
			}
		}
		return row.Value, s.saveRunnerDispatch(ctx, row)
	}
	read := func(ctx context.Context) (storage.Dispatch, bool, error) {
		return s.readRunnerObservationReceipt(ctx, ref, in, progressMarker)
	}
	return s.commitRunnerObservation(ctx, ref, progressMarker == "", apply, read)
}

func (s *Store) commitRunnerObservation(ctx context.Context, ref storage.RunnerDispatchRef, terminal bool,
	apply func(context.Context) (storage.Dispatch, error), read func(context.Context) (storage.Dispatch, bool, error),
) (storage.Dispatch, error) {
	write := guardedTenantWrite(s, tenantWriteLane(keyForProject(ref.ProjectKey)), apply)
	var onConflict func(context.Context) (storage.Dispatch, bool, error)
	if terminal {
		onConflict = func(ctx context.Context) (storage.Dispatch, bool, error) {
			value, found, err := readRunnerCommitSnapshot(ctx, s, read)
			var domain *storage.TaskClaimError
			if errors.As(err, &domain) && domain.Code == "CONFLICT" {
				return value, false, domain
			}
			return value, found, nil
		}
	}
	value, err := executeTransaction(ctx, s.db.Client(), ref.RequestID, true, false, write, onConflict)
	var domain *storage.TaskClaimError
	if ctx.Err() != nil || !errors.As(err, &domain) {
		return value, err
	}
	var recovered storage.Dispatch
	var found bool
	var readErr error
	switch domain.Code {
	case "COMMIT_UNKNOWN":
		recovered, found, readErr = confirmRunnerCommit(ctx, s, read)
	case "STORAGE_FROZEN":
		recovered, found, readErr = readRunnerCommitSnapshot(ctx, s, read)
	default:
		return value, err
	}
	if found {
		return recovered, nil
	}
	if errors.As(readErr, &domain) && domain.Code == "CONFLICT" {
		return value, domain
	}
	return value, err
}

func (s *Store) readRunnerObservationReceipt(ctx context.Context, ref storage.RunnerDispatchRef, in storage.RunnerObservation,
	progressMarker string,
) (storage.Dispatch, bool, error) {
	row, err := s.readRunnerDispatch(ctx, runnerRefID(ref))
	if errors.Is(err, mongo.ErrNoDocuments) {
		return storage.Dispatch{}, false, nil
	}
	if err != nil {
		return storage.Dispatch{}, false, err
	}
	if progressMarker != "" {
		if row.Work == nil || row.Work.ProgressObservation != progressMarker || row.Value.Status != in.Status || row.Value.RunID != in.RunID {
			return storage.Dispatch{}, false, nil
		}
		return row.Value, true, nil
	}
	if !row.Value.Terminal() || row.ResultDigest == "" {
		return storage.Dispatch{}, false, nil
	}
	value, err := replayRunnerTerminalObservation(row, in)
	return value, err == nil, err
}

func replayRunnerTerminalObservation(row runnerDispatch, in storage.RunnerObservation) (storage.Dispatch, error) {
	if row.Value.Status != in.Status || row.Value.RunID != in.RunID ||
		(row.ResultDigest != "" && row.ResultDigest != digestCredential(in.Evidence)) {
		return storage.Dispatch{}, fault("CONFLICT", "This Runner dispatch is closed with a different result.")
	}
	if len(row.TerminalResponse) != 0 {
		return storage.RestoreRunnerTerminalReceipt(row.Value, storage.Receipt{Fingerprint: row.ResultDigest, Body: row.TerminalResponse})
	}
	return row.Value, nil
}

func verifyObservationRun(current storage.Dispatch, in storage.RunnerObservation) error {
	sealed := current.CancelRequested && in.Status == "cancelled" && current.RunID == "" && in.RunID == ""
	if (in.Status == "unresolved" && in.RunID != "") || (in.Status != "unresolved" && !sealed && !identifier.MatchString(in.RunID)) ||
		(current.RunID != "" && current.RunID != in.RunID) {
		return fault("CONFLICT", "The observed run does not match this dispatch.")
	}
	return nil
}

func (s *Store) finishRunnerObservation(ctx context.Context, project *projectState, task *taskDocument, dispatch runnerDispatch, active bool) error {
	row := &task.Value
	event, note := "dispatch_stale_result", "runner_result_stale"
	if active {
		event, note = "task_handoff", "runner_result"
		if err := finishActiveRunnerTask(task, dispatch); err != nil {
			return err
		}
	}
	if err := s.appendTaskTimeline(ctx, project, row, dispatch.Agent, dispatch.Agent, event, note, dispatch.Evidence); err != nil {
		return err
	}
	return s.writeLeaseTask(ctx, *task)
}

func finishActiveRunnerTask(task *taskDocument, dispatch runnerDispatch) error {
	row := &task.Value
	if row.Version == math.MaxInt64 || (dispatch.Value.Status == "succeeded" && row.Revision == math.MaxInt64) {
		return errors.New("MongoDB Runner result counters are exhausted")
	}
	clearRunnerLease(task)
	row.Status = "blocked"
	task.RunnerRetry = dispatch.Value.Status == "failed" || dispatch.Value.Status == "cancelled"
	if dispatch.Value.Status == "succeeded" {
		row.Status = "review"
		row.Revision++
		task.Submission = &taskSubmission{Agent: dispatch.Agent, CredentialDigest: dispatch.CredentialDigest, Revision: row.Revision}
	}
	return nil
}

func clearRunnerLease(task *taskDocument) {
	task.Value.Version++
	task.Value.Holder, task.Value.LeaseUntil = "", nil
	task.ClaimDigest, task.Recovery, task.Runner = "", nil, nil
}
