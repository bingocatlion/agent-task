// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

const runnerWorkDuration = 15 * time.Second
const unresolvedRunnerProbeDelay = time.Second
const runnerPendingLimit = 64

type dueRunnerDispatch struct {
	ref storage.RunnerDispatchRef
	due time.Time
}

func (s *TenantStore) PendingRunnerDispatches(ctx context.Context, tenant, platform string) (_ []storage.RunnerDispatchRef, resultErr error) {
	if !storage.ValidRuntimeIdentifier(tenant) || !validRunnerEndpoint(platform) {
		return nil, runtimeFault("VALIDATION", "Supply a valid tenant and execution platform.")
	}
	view, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	at, err := leaseTime(ctx, view)
	if err != nil {
		return nil, err
	}
	projects, err := readProjectDirectory(ctx, view)
	if err != nil {
		return nil, err
	}
	var due []dueRunnerDispatch
	for _, project := range projects {
		ids, err := readRuntimeIDDirectory(ctx, view, runnerPendingKey(project))
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: project}, RequestID: id}
			row, found, err := readRunnerDispatch(ctx, view, ref)
			if err != nil {
				return nil, err
			}
			if !found || row.Value.Terminal() {
				return nil, ErrNodeIntegrity
			}
			if row.Value.Target.BaseURL == platform && !row.WorkUntil.After(at) {
				due = append(due, dueRunnerDispatch{ref: ref, due: row.WorkUntil})
			}
		}
	}
	slices.SortFunc(due, func(a, b dueRunnerDispatch) int {
		if order := a.due.Compare(b.due); order != 0 {
			return order
		}
		if order := cmp.Compare(a.ref.Project, b.ref.Project); order != 0 {
			return order
		}
		return cmp.Compare(a.ref.RequestID, b.ref.RequestID)
	})
	limit := min(len(due), runnerPendingLimit)
	out := make([]storage.RunnerDispatchRef, 0, limit)
	for _, item := range due[:limit] {
		out = append(out, item.ref)
	}
	return out, nil
}

func runnerAuthority(ctx context.Context, view Snapshot, project string, row runtimeRunnerDispatch, at time.Time) (bool, error) {
	ctx = storage.WithCredentialRequestChannel(storage.WithCredentialOperation(ctx, storage.CredentialOperation{}), storage.CredentialChannelREST)
	actor, expiry, err := resolveRuntimeActorKey(ctx, view, project, row.CredentialKey, false)
	if err != nil {
		if runnerAccessLost(err) {
			return false, nil
		}
		return false, err
	}
	return actor.ID == row.Agent && !actor.Owner && !actor.Reviewer && (actor.Scope == "write" || actor.Scope == "admin") &&
		expiry.After(at.Add(leaseClockMargin)), nil
}

func runnerCanAdvance(ctx context.Context, view Snapshot, ref storage.RunnerDispatchRef, row runtimeRunnerDispatch, at time.Time) (bool, error) {
	task, err := loadTaskRecord(ctx, view, ref.Project, row.Value.TaskID)
	if err != nil || !row.ownsTask(ref, task) || task.LeaseUntil == nil || !task.LeaseUntil.After(at.Add(leaseClockMargin)) {
		return false, err
	}
	return runnerAuthority(ctx, view, ref.Project, row, at)
}

func (s *TenantStore) ClaimRunnerDispatch(ctx context.Context, platform string, ref storage.RunnerDispatchRef) (storage.RunnerDispatchWork, error) {
	var empty storage.RunnerDispatchWork
	if !validRunnerRef(ref) || !validRunnerEndpoint(platform) {
		return empty, runtimeFault("VALIDATION", "Supply a valid Runner dispatch and platform.")
	}
	claim := "outbox_" + rand.Text()
	out, err := runRuntimeReconciledCommand(ctx, s, ref.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (storage.RunnerDispatchWork, error) {
		row, err := requireRunnerDispatch(ctx, tx.snapshot, ref)
		if err != nil {
			return empty, err
		}
		if row.Value.Target.BaseURL != platform {
			return empty, runtimeFault("FORBIDDEN", "The dispatch belongs to a different execution platform.")
		}
		out := storage.RunnerDispatchWork{Dispatch: row.Value}
		if row.Value.Terminal() {
			if replayOnly {
				return empty, ErrCommitUnknown
			}
			return out, nil
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return empty, err
		}
		if replayOnly {
			// The digest and current deadline prove this attempt owns the slot.
			if !ownsRunnerClaim(row, claim, at) {
				return empty, ErrCommitUnknown
			}
		} else if row.WorkUntil.After(at) {
			out.Dispatch.Reconciling = true
			return out, nil
		}
		allowed, err := runnerCanAdvance(ctx, tx.snapshot, ref, row, at)
		if err != nil {
			return empty, err
		}
		out.ClaimID, out.CanAdvance = claim, allowed && !row.Value.CancelRequested
		if replayOnly {
			return out, nil
		}
		row.WorkClaim, row.WorkUntil = contentRef([]byte(claim)), at.Add(runnerWorkDuration)
		tx.fenceLeaseTime(at, row.WorkUntil)
		return out, tx.put(runnerDispatchKey(ref), row)
	})
	if ctx.Err() != nil && errors.Is(err, ErrCommitUnknown) {
		return empty, storage.ReleaseAbandonedRunnerClaim(ctx, err, func(cleanup context.Context) error {
			return s.ReleaseRunnerDispatch(cleanup, ref, claim)
		})
	}
	return out, err
}

func ownsRunnerClaim(row runtimeRunnerDispatch, claim string, at time.Time) bool {
	return row.WorkClaim == contentRef([]byte(claim)) && row.WorkUntil.After(at.Add(leaseClockMargin))
}

func (s *TenantStore) MayStartRunnerDispatch(ctx context.Context, platform string, ref storage.RunnerDispatchRef, claim string) (_ bool, resultErr error) {
	if !validRunnerRef(ref) || !validRunnerEndpoint(platform) || !storage.ValidRuntimeIdentifier(claim) {
		return false, runtimeFault("VALIDATION", "Supply a valid Runner dispatch, platform and outbox claim.")
	}
	view, err := s.OpenSnapshot(ctx, ref.Tenant)
	if err != nil {
		return false, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	row, err := requireRunnerDispatch(ctx, view, ref)
	if err != nil || row.Value.Target.BaseURL != platform || row.Value.Terminal() || row.Value.CancelRequested || row.Value.RunID != "" {
		return false, err
	}
	at, err := leaseTime(ctx, view)
	if err != nil || !ownsRunnerClaim(row, claim, at) {
		return false, err
	}
	target, found, err := readRunnerBinding(ctx, view, ref.Project, row.Value.Target.ID)
	if err != nil || !found || !target.Enabled || target != *row.Value.Target {
		return false, err
	}
	if row.Value.Automatic {
		policy, err := readRunnerAutoPolicy(ctx, view, ref.Project)
		if err != nil || !policy.matches(row.Agent, row.PolicyVersion, target) {
			return false, err
		}
	}
	return runnerCanAdvance(ctx, view, ref, row, at)
}

func (s *TenantStore) ReleaseRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, claim string) error {
	if !validRunnerRef(ref) || !storage.ValidRuntimeIdentifier(claim) {
		return runtimeFault("VALIDATION", "Supply a valid Runner dispatch and outbox claim.")
	}
	_, err := runRuntimeReconciledCommand(ctx, s, ref.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (bool, error) {
		row, err := requireRunnerDispatch(ctx, tx.snapshot, ref)
		if err != nil || row.Value.Terminal() || row.WorkClaim != contentRef([]byte(claim)) {
			return false, err
		}
		// A released or superseded claim was handled above. If the original
		// claim remains, a read cannot prove that release succeeded.
		if replayOnly {
			return false, ErrCommitUnknown
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return false, err
		}
		row.WorkClaim, row.WorkUntil = "", at
		// Keep several Hub processes from repeatedly publishing the same
		// unresolved lookup while other project commands need the tenant head.
		if row.Value.Status == "unresolved" && !row.Value.CancelRequested {
			row.WorkUntil = at.Add(unresolvedRunnerProbeDelay)
		}
		return true, tx.put(runnerDispatchKey(ref), row)
	})
	return err
}

func (s *TenantStore) ObserveRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, claim string, in storage.RunnerObservation) (storage.Dispatch, error) {
	var empty storage.Dispatch
	if !validRunnerRef(ref) || !storage.ValidRuntimeIdentifier(claim) || !storage.ValidTaskText(in.Evidence) || len(in.Evidence) > 16*1024 {
		return empty, runtimeFault("VALIDATION", "Supply a valid Runner dispatch, claim and result evidence.")
	}
	switch in.Status {
	case "unresolved", "running", "succeeded", "failed", "cancelled":
	default:
		return empty, runtimeFault("VALIDATION", "Unrecognized Runner status.")
	}
	marker := ""
	if !(storage.Dispatch{Status: in.Status}).Terminal() {
		marker = rand.Text()
	}
	out, err := runRuntimeMutation(ctx, s, ref.Tenant, func(tx *runtimeMutation) (storage.Dispatch, error) {
		row, err := requireRunnerDispatch(ctx, tx.snapshot, ref)
		if err != nil {
			return empty, err
		}
		if row.Value.Terminal() {
			if matchesRunnerObservation(row, in) {
				return originalRunnerTerminalResponse(row)
			}
			return empty, runtimeFault("CONFLICT", "This Runner dispatch is already closed.")
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return empty, err
		}
		if !ownsRunnerClaim(row, claim, at) {
			return empty, runtimeFault("LEASE_LOST", "Another worker owns the Runner outbox entry.")
		}
		if in.Status == "unresolved" && in.RunID == "" && (row.Value.RunID != "" || row.Value.Status == "unresolved") {
			return row.Value, nil
		}
		sealed := row.Value.CancelRequested && in.Status == "cancelled" && row.Value.RunID == "" && in.RunID == ""
		if (in.Status == "unresolved" && in.RunID != "") || (in.Status != "unresolved" && !sealed && !storage.ValidRuntimeIdentifier(in.RunID)) ||
			(row.Value.RunID != "" && row.Value.RunID != in.RunID) {
			return empty, runtimeFault("CONFLICT", "The observed run does not match this dispatch.")
		}
		tx.fenceLeaseTime(at, row.WorkUntil)
		tx.deadline = row.WorkUntil.Add(-leaseClockMargin)
		row.ProgressObservation = marker
		return tx.applyRunnerObservation(ctx, ref, row, in, at)
	})
	if !errors.Is(err, ErrCommitUnknown) {
		return out, err
	}
	return s.reconcileRunnerObservation(ctx, ref, in, marker)
}

func matchesRunnerObservation(row runtimeRunnerDispatch, in storage.RunnerObservation) bool {
	return row.Value.Status == in.Status && row.Value.RunID == in.RunID && row.Evidence == in.Evidence
}

func originalRunnerTerminalResponse(row runtimeRunnerDispatch) (storage.Dispatch, error) {
	if len(row.TerminalResponse) == 0 {
		return row.Value, nil
	}
	return storage.RestoreRunnerTerminalReceipt(row.Value, storage.Receipt{
		Fingerprint: contentRef([]byte(row.Evidence)), Body: row.TerminalResponse,
	})
}

func (s *TenantStore) reconcileRunnerObservation(ctx context.Context, ref storage.RunnerDispatchRef,
	in storage.RunnerObservation, marker string,
) (result storage.Dispatch, resultErr error) {
	var empty storage.Dispatch
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original Runner result to reconcile its publication.")
	if ctx.Err() != nil {
		return empty, unknown
	}
	view, err := s.OpenSnapshot(ctx, ref.Tenant)
	if err != nil {
		return empty, unknown
	}
	defer func() {
		view.finishSnapshotRead(ctx, &resultErr)
		if resultErr != nil && result.TaskID != "" {
			result, resultErr = empty, errors.Join(unknown, resultErr)
		}
	}()
	row, err := requireRunnerDispatch(ctx, view, ref)
	if err != nil {
		return empty, unknown
	}
	if marker != "" {
		// Repeated polls can leave the same status and run ID. Match this publication.
		if row.ProgressObservation != marker || row.Value.Status != in.Status || row.Value.RunID != in.RunID {
			return empty, unknown
		}
		return row.Value, nil
	}
	if !row.Value.Terminal() {
		return empty, unknown
	}
	if !matchesRunnerObservation(row, in) {
		return empty, runtimeFault("CONFLICT", "This Runner dispatch is already closed.")
	}
	return originalRunnerTerminalResponse(row)
}

func (tx *runtimeMutation) applyRunnerObservation(ctx context.Context, ref storage.RunnerDispatchRef, row runtimeRunnerDispatch,
	in storage.RunnerObservation, at time.Time) (storage.Dispatch, error) {
	task, err := loadTaskRecord(ctx, tx.snapshot, ref.Project, row.Value.TaskID)
	if err != nil {
		return storage.Dispatch{}, err
	}
	authorized, err := runnerAuthority(ctx, tx.snapshot, ref.Project, row, at)
	if err != nil {
		return storage.Dispatch{}, err
	}
	current := row.ownsTask(ref, task)
	active := current && authorized && task.LeaseUntil != nil && task.LeaseUntil.After(at.Add(leaseClockMargin))
	row.Value.Status, row.Value.RunID = in.Status, in.RunID
	if row.Value.Terminal() {
		row.WorkClaim, row.WorkUntil, row.Evidence = "", time.Time{}, in.Evidence
		row.Value.ReleasePending = current && !active
		row.TerminalResponse, err = json.Marshal(row.Value)
		if err != nil {
			return storage.Dispatch{}, err
		}
		if err := tx.finishRunnerObservation(ctx, ref, row, task, active, at); err != nil {
			return storage.Dispatch{}, err
		}
	} else if active && in.Status == "running" && !row.Value.CancelRequested {
		renewTask(&task, at)
		if err := tx.putLeasedTask(task); err != nil {
			return storage.Dispatch{}, err
		}
	}
	return row.Value, tx.put(runnerDispatchKey(ref), row)
}

func (tx *runtimeMutation) finishRunnerObservation(ctx context.Context, ref storage.RunnerDispatchRef, row runtimeRunnerDispatch,
	task storage.RuntimeTask, active bool, at time.Time) error {
	project, err := projectRecord(ctx, tx.snapshot, ref.Project)
	if err != nil {
		return err
	}
	if err := tx.updateRunnerDirectory(ctx, runnerPendingKey(ref.Project), ref.RequestID, true); err != nil {
		return err
	}
	event, note := "dispatch_stale_result", "runner_result_stale"
	if active {
		event, note = "task_handoff", "runner_result"
		if err := tx.clearRunnerTask(&task, row); err != nil {
			return err
		}
		if row.Value.Status == "succeeded" {
			if task.Revision == math.MaxInt64 {
				return ErrNodeIntegrity
			}
			task.Status = "review"
			task.Revision++
			if err := tx.put(submissionKey(ref.Project, task.ID), runtimeSubmission{Actor: row.Agent, CredentialKey: row.CredentialKey, Revision: task.Revision}); err != nil {
				return err
			}
		}
	}
	if err := tx.runnerEvent(&project, task.ID, row.Agent, event, task.Status, at); err != nil {
		return err
	}
	task.Notes = append(task.Notes, storage.RuntimeNote{ID: project.Cursor, Author: row.Agent, Kind: note, Body: row.Evidence, Created: at})
	return tx.putLeasedTask(task)
}

func (tx *runtimeMutation) clearRunnerTask(task *storage.RuntimeTask, row runtimeRunnerDispatch) error {
	if task.Version == math.MaxInt64 {
		return errors.New("ScyllaDB Runner task version is exhausted")
	}
	task.Version++
	task.Status, task.Holder, task.LeaseUntil, task.RunnerRequest = "blocked", "", nil, ""
	task.RunnerRetry = row.Value.Status == "failed" || row.Value.Status == "cancelled"
	tx.changes = append(tx.changes, Mutation{Key: leaseKey(task.Project, task.ID), Delete: true}, Mutation{Key: recoveryKey(task.Project, task.ID), Delete: true})
	return nil
}
