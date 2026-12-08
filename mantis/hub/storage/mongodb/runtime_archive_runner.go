// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) projectRunner(ctx context.Context) (storage.RuntimeArchiveRunner, error) {
	var image storage.RuntimeArchiveRunner
	for id, binding := range rows.runnerBindings {
		if err := ctx.Err(); err != nil {
			return image, err
		}
		if _, found := rows.projects[id.Scope]; !found || !validArchivedRunnerBinding(binding.Value, id) {
			return image, errors.New("MongoDB archive has an invalid Runner binding")
		}
		image.Bindings = append(image.Bindings, binding.Value)
	}
	for id, project := range rows.projects {
		if err := ctx.Err(); err != nil {
			return image, err
		}
		if policy := project.State.RunnerPolicy; policy != nil {
			value := policy.Value
			binding := rows.runnerBindings[runnerBindingID{Scope: id, Binding: value.BindingID}].Value
			_, granted := rows.grants[grantID{Tenant: id.Tenant, Actor: value.AgentID, Project: id.Project}]
			if value.Project != id.Project || value.AgentID == archiveOwner || !granted || policy.Version < 1 ||
				binding.ID == "" || binding.BaseURL != policy.Platform || value.BindingVersion < 1 || value.BindingVersion > binding.Version {
				return image, errors.New("MongoDB archive has an invalid Runner policy binding or authority")
			}
			image.Policies = append(image.Policies, storage.RuntimeArchiveRunnerPolicy{AutoDispatchPolicy: value, Version: policy.Version})
		}
	}
	dispatches := make(map[taskID][]runnerDispatch)
	keys := make(map[string]bool, len(rows.runnerDispatches))
	for id, row := range rows.runnerDispatches {
		if err := ctx.Err(); err != nil {
			return image, err
		}
		key := taskID{Scope: id.Scope, Task: row.Value.TaskID}
		task, found := rows.tasks[key]
		if !found || keys[row.Value.Key] || !rows.validArchivedRunnerDispatch(row, task) {
			return image, errors.New("MongoDB archive has an invalid Runner dispatch or immutable input")
		}
		keys[row.Value.Key] = true
		dispatches[key] = append(dispatches[key], row)
	}
	retries, err := rows.projectRunnerRetries(ctx, dispatches)
	if err != nil {
		return image, err
	}
	for id, task := range rows.tasks {
		if err := ctx.Err(); err != nil {
			return image, err
		}
		if err := rows.projectRunnerTask(&image, task, dispatches[id], retries[id]); err != nil {
			return image, err
		}
	}
	slices.SortFunc(image.Bindings, func(a, b storage.DispatchBinding) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.ID, b.ID))
	})
	slices.SortFunc(image.Policies, func(a, b storage.RuntimeArchiveRunnerPolicy) int { return cmp.Compare(a.Project, b.Project) })
	slices.SortFunc(image.Dispatches, func(a, b storage.RuntimeArchiveRunnerDispatch) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.RequestID, b.RequestID))
	})
	return image, nil
}

type runnerRetryHistory struct {
	claim, retry int64
}

func (history runnerRetryHistory) cleared() bool {
	return history.claim > 0 && history.retry > history.claim
}

func (rows *mongoArchiveRows) projectRunnerRetries(ctx context.Context, dispatches map[taskID][]runnerDispatch) (map[taskID]runnerRetryHistory, error) {
	if len(dispatches) == 0 {
		return nil, nil
	}
	result := make(map[taskID]runnerRetryHistory, len(dispatches))
	for id, row := range rows.events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		event := row.Value
		task := taskID{Scope: id.Scope, Task: event.TaskID}
		if len(dispatches[task]) == 0 {
			continue
		}
		history := result[task]
		switch {
		case event.Kind == "task_claimed" && event.Status == "doing":
			history.claim = max(history.claim, id.Cursor)
		case event.Kind == "dispatch_retry_enabled" && event.Status == "todo" && event.Actor == archiveOwner:
			history.retry = max(history.retry, id.Cursor)
		default:
			continue
		}
		result[task] = history
	}
	return result, nil
}

func validArchivedRunnerBinding(value storage.DispatchBinding, id runnerBindingID) bool {
	return value.Project == id.Scope.Project && value.ID == id.Binding && identifier.MatchString(id.Binding) &&
		value.Version > 0 && validRunnerEndpoint(value.BaseURL) && identifier.MatchString(value.PlatformProject) &&
		identifier.MatchString(value.WorkflowID) && identifier.MatchString(value.RunnerID)
}

func (rows *mongoArchiveRows) validArchivedRunnerDispatch(row runnerDispatch, task taskDocument) bool {
	d := row.Value
	if !identifier.MatchString(row.ID.Request) || d.Target == nil || !d.Target.Enabled || d.Attempt < 1 || int64(d.Attempt) > task.Value.Attempt ||
		row.Generation < 1 || row.Generation > task.Value.Generation || row.Agent == archiveOwner || d.Start || d.Reconciling ||
		!d.KeyedCreation() || !storage.ValidSHA256(strings.TrimPrefix(d.Key, storage.KeyedDispatchPrefix)) ||
		!storage.ValidTaskText(d.Title, row.Evidence) || len(d.Title) > storage.MaxTaskTitle || len(row.Evidence) > 16*1024 ||
		!storage.ValidSHA256(row.Fingerprint) || !storage.ValidSHA256(row.CredentialDigest) {
		return false
	}
	credential, found := rows.credentials[credentialID{Tenant: row.ID.Scope.Tenant, Digest: row.CredentialDigest}]
	bindingID := runnerBindingID{Scope: row.ID.Scope, Binding: d.Target.ID}
	binding := rows.runnerBindings[bindingID].Value
	if !found || credential.OwnerKey || credential.Token.Authority.Actor != row.Agent || credential.Token.Authority.Project != row.ID.Scope.Project ||
		!validArchivedRunnerBinding(*d.Target, bindingID) || binding.BaseURL != d.Target.BaseURL || binding.PlatformProject != d.Target.PlatformProject ||
		binding.WorkflowID != d.Target.WorkflowID || binding.Version < d.Target.Version || (binding.Version == d.Target.Version && binding != *d.Target) {
		return false
	}
	ref := archiveRunnerRef(row.ID)
	if d.Input != storage.RunnerDispatchInput(ref, d.TaskID, d.Attempt, d.Title) || d.InputDigest != digestCredential(d.Input) ||
		row.AutoPolicyVersion < 0 || d.Automatic != (row.AutoPolicyVersion > 0) {
		return false
	}
	if d.Automatic {
		policy := rows.projects[row.ID.Scope].State.RunnerPolicy
		if policy == nil || row.AutoPolicyVersion > policy.Version || row.Fingerprint != digestCredential(row.ID.Request) {
			return false
		}
	}
	if d.Terminal() {
		if len(row.TerminalResponse) != 0 {
			if _, err := storage.RestoreRunnerTerminalReceipt(d, storage.Receipt{Fingerprint: row.ResultDigest, Body: row.TerminalResponse}); err != nil {
				return false
			}
		}
		return row.Work == nil && (row.ResultDigest == "" || row.ResultDigest == digestCredential(row.Evidence)) &&
			(identifier.MatchString(d.RunID) || (d.RunID == "" && d.Status == "cancelled" && d.CancelRequested))
	}
	return !d.ReleasePending && row.Evidence == "" && row.ResultDigest == "" && len(row.TerminalResponse) == 0 && row.Work != nil && !row.Work.Until.IsZero() &&
		(row.Work.ClaimDigest == "" || storage.ValidSHA256(row.Work.ClaimDigest)) &&
		((d.Status == "running" && identifier.MatchString(d.RunID)) || ((d.Status == "submitting" || d.Status == "unresolved") && d.RunID == ""))
}

func (rows *mongoArchiveRows) projectRunnerTask(image *storage.RuntimeArchiveRunner, task taskDocument, runs []runnerDispatch, history runnerRetryHistory) error {
	slices.SortFunc(runs, func(a, b runnerDispatch) int { return cmp.Compare(a.Value.Attempt, b.Value.Attempt) })
	var latest runnerDispatch
	if len(runs) > 0 {
		latest = runs[len(runs)-1]
	}
	if task.Runner != nil && !latest.ownsTask(task) {
		return errors.New("MongoDB archive Runner occupancy has no matching dispatch")
	}
	needsVerifiedRetry := task.runnerFailedAttempt(latest)
	retryCleared := history.cleared()
	if task.RunnerRetry && (!needsVerifiedRetry || retryCleared) {
		return errors.New("MongoDB archive Runner retry flag has no matching failed attempt")
	}
	if task.RunnerRetry {
		image.RetryTasks++
	} else if needsVerifiedRetry {
		if retryCleared {
			image.RetryClearedTasks++
		} else {
			rows.unmapped[storage.RuntimeArchiveUnverifiedRunnerRetry]++
		}
	}
	var notes []storage.RuntimeNote
	for _, note := range task.Value.Notes {
		if note.Kind == "runner_result" || note.Kind == "runner_result_stale" {
			notes = append(notes, note)
		}
	}
	slices.SortFunc(notes, func(a, b storage.RuntimeNote) int { return cmp.Compare(a.ID, b.ID) })
	previousAttempt, observed := 0, 0
	for _, run := range runs {
		d := run.Value
		if previousAttempt >= d.Attempt {
			return errors.New("MongoDB archive contains duplicate Runner task attempts")
		}
		previousAttempt = d.Attempt
		if d.Terminal() {
			if observed >= len(notes) || notes[observed].Author != run.Agent || notes[observed].Body != run.Evidence {
				return errors.New("MongoDB archive Runner result disagrees with the task timeline")
			}
			observed++
		}
		occupied := run.ownsTask(task)
		if occupied != (!d.Terminal() || d.ReleasePending) {
			return errors.New("MongoDB archive Runner dispatch disagrees with task occupancy")
		}
		if occupied {
			rows.unmapped[storage.RuntimeArchiveUnsettledRunner]++
			continue
		}
		image.Dispatches = append(image.Dispatches, storage.RuntimeArchiveRunnerDispatch{RunnerDispatchRef: archiveRunnerRef(run.ID), Dispatch: d,
			AgentID: run.Agent, Fingerprint: run.Fingerprint, CredentialDigest: run.CredentialDigest, LeaseGeneration: run.Generation,
			PolicyVersion: run.AutoPolicyVersion, ResultEvidenceSHA256: run.ResultDigest, TerminalResponse: run.TerminalResponse})
	}
	if observed != len(notes) {
		return errors.New("MongoDB archive Runner timeline is missing its original dispatch")
	}
	return nil
}

func (task taskDocument) runnerFailedAttempt(latest runnerDispatch) bool {
	return task.Value.Status == "blocked" && task.Runner == nil && task.Value.Attempt > 0 &&
		task.Value.Attempt == int64(latest.Value.Attempt) && task.Value.Generation == latest.Generation &&
		(latest.Value.Status == "failed" || latest.Value.Status == "cancelled")
}

func archiveRunnerRef(id runnerDispatchID) storage.RunnerDispatchRef {
	return storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: id.Scope.Tenant, Project: id.Scope.Project}, RequestID: id.Request}
}
