// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type runtimeRunnerDispatch struct {
	Value               storage.Dispatch
	Agent               string
	CredentialKey       string
	Fingerprint         string
	Generation          int64
	PolicyVersion       int64 `json:",omitempty"`
	WorkUntil           time.Time
	WorkClaim           string
	Evidence            string
	TerminalResponse    json.RawMessage `json:",omitempty"`
	ProgressObservation string          `json:",omitempty"`
}

func runnerBindingDirectory(project string) string { return "runner-bindings/" + project }
func runnerBindingKey(project, id string) string   { return "runner-binding/" + project + "/" + id }
func runnerPendingKey(project string) string       { return "runner-pending/" + project }
func runnerTaskDirectory(project string) string    { return "runner-tasks/" + project }
func runnerLatestKey(project, task string) string  { return "runner-task/" + project + "/" + task }
func runnerDispatchKey(ref storage.RunnerDispatchRef) string {
	return "runner-dispatch/" + ref.Project + "/" + ref.RequestID
}

func runnerBindingID(base, project, workflow string) string {
	return "b_" + contentRef([]byte(base+"\x00"+project+"\x00"+workflow))
}

func validRunnerEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || len(raw) > 512 || strings.HasSuffix(raw, "/") {
		return false
	}
	return u.Scheme == "https" || (u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))
}

func validRunnerRef(ref storage.RunnerDispatchRef) bool {
	return validProject(ref.ProjectKey) && storage.ValidRuntimeIdentifier(ref.RequestID)
}

func runnerOccupied() error {
	return runtimeFault("NOT_CLAIMABLE", "Reconcile the active Runner execution before moving this task.")
}

func (row runtimeRunnerDispatch) ownsTask(ref storage.RunnerDispatchRef, task storage.RuntimeTask) bool {
	return task.Project == ref.Project && task.ID == row.Value.TaskID && task.RunnerRequest == ref.RequestID &&
		task.Attempt == int64(row.Value.Attempt) && task.Generation == row.Generation && task.Holder == row.Agent && task.Status == "doing"
}

func readRunnerBinding(ctx context.Context, view Snapshot, project, id string) (storage.DispatchBinding, bool, error) {
	row, found, err := record[storage.DispatchBinding](ctx, view, runnerBindingKey(project, id))
	if err == nil && found && !validStoredRunnerBinding(row, project, id) {
		err = ErrNodeIntegrity
	}
	return row, found, err
}

func validStoredRunnerBinding(row storage.DispatchBinding, project, id string) bool {
	return row.Project == project && row.ID == id && row.Version > 0 && validRunnerEndpoint(row.BaseURL) &&
		storage.ValidRuntimeIdentifier(row.PlatformProject) && storage.ValidRuntimeIdentifier(row.WorkflowID) &&
		storage.ValidRuntimeIdentifier(row.RunnerID) && row.ID == runnerBindingID(row.BaseURL, row.PlatformProject, row.WorkflowID)
}

func readRunnerDispatch(ctx context.Context, view Snapshot, ref storage.RunnerDispatchRef) (runtimeRunnerDispatch, bool, error) {
	row, found, err := record[runtimeRunnerDispatch](ctx, view, runnerDispatchKey(ref))
	if err == nil && found && !validStoredRunnerDispatch(row, ref) {
		err = ErrNodeIntegrity
	}
	return row, found, err
}

func validStoredRunnerDispatch(row runtimeRunnerDispatch, ref storage.RunnerDispatchRef) bool {
	d := row.Value
	return storage.ValidRuntimeIdentifier(row.Agent) && validNodeRef(row.Fingerprint) && strings.HasPrefix(row.CredentialKey, "credential/") &&
		validNodeRef(strings.TrimPrefix(row.CredentialKey, "credential/")) && d.Target != nil && d.Target.Project == ref.Project &&
		d.KeyedCreation() && d.Attempt > 0 && row.Generation > 0 && storage.ValidRuntimeIdentifier(d.TaskID) &&
		d.InputDigest == contentRef([]byte(d.Input)) && row.PolicyVersion >= 0 && d.Automatic == (row.PolicyVersion > 0) &&
		row.WorkUntil.IsZero() == d.Terminal() && (row.WorkClaim == "" || validNodeRef(row.WorkClaim)) &&
		(row.ProgressObservation == "" || (!d.Terminal() && storage.ValidRuntimeIdentifier(row.ProgressObservation)))
}

func requireRunnerDispatch(ctx context.Context, view Snapshot, ref storage.RunnerDispatchRef) (runtimeRunnerDispatch, error) {
	row, found, err := readRunnerDispatch(ctx, view, ref)
	if err == nil && !found {
		err = runtimeFault("NOT_FOUND", "Runner dispatch not found in this project.")
	}
	return row, err
}

func readRuntimeIDDirectory(ctx context.Context, view Snapshot, key string) ([]string, error) {
	ids, _, err := record[[]string](ctx, view, key)
	if err != nil {
		return nil, err
	}
	for i, id := range ids {
		if !storage.ValidRuntimeIdentifier(id) || (i > 0 && ids[i-1] >= id) {
			return nil, ErrNodeIntegrity
		}
	}
	return ids, nil
}

func (tx *runtimeMutation) updateRunnerDirectory(ctx context.Context, key, id string, remove bool) error {
	ids, staged := tx.runnerDirectories[key]
	if !staged {
		var err error
		ids, err = readRuntimeIDDirectory(ctx, tx.snapshot, key)
		if err != nil {
			return err
		}
	}
	index, found := slices.BinarySearch(ids, id)
	if found != remove {
		return ErrNodeIntegrity
	}
	if remove {
		ids = slices.Delete(ids, index, index+1)
	} else {
		ids = slices.Insert(ids, index, id)
	}
	if tx.runnerDirectories == nil {
		tx.runnerDirectories = make(map[string][]string)
	}
	tx.runnerDirectories[key] = ids
	return tx.put(key, ids)
}

func (s *TenantStore) PutRunnerBinding(ctx context.Context, key storage.ProjectKey, credential string, input storage.DispatchBinding) (storage.DispatchBinding, error) {
	var empty storage.DispatchBinding
	if !validProject(key) || input.Project != key.Project || input.ID != "" || input.Version != 0 || !validRunnerEndpoint(input.BaseURL) ||
		!storage.ValidRuntimeIdentifier(input.PlatformProject) || !storage.ValidRuntimeIdentifier(input.WorkflowID) || !storage.ValidRuntimeIdentifier(input.RunnerID) {
		return empty, runtimeFault("VALIDATION", "Supply a project, platform URL, workflow and Runner.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.DispatchBinding, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, credential)
		if err != nil {
			return empty, err
		}
		return input.Record(ctx, receipts, func(in storage.DispatchBinding) (storage.DispatchBinding, error) {
			in.ID = runnerBindingID(in.BaseURL, in.PlatformProject, in.WorkflowID)
			prior, found, err := readRunnerBinding(ctx, tx.snapshot, key.Project, in.ID)
			if err != nil {
				return empty, err
			}
			if found && prior.RunnerID == in.RunnerID && prior.Enabled == in.Enabled {
				return prior, nil
			}
			if prior.Version == math.MaxInt {
				return empty, ErrNodeIntegrity
			}
			in.Version = prior.Version + 1
			if !found {
				if err := tx.updateRunnerDirectory(ctx, runnerBindingDirectory(key.Project), in.ID, false); err != nil {
					return empty, err
				}
			}
			if err := tx.put(runnerBindingKey(key.Project, in.ID), in); err != nil {
				return empty, err
			}
			if err := tx.runnerEvent(&project, "", runtimeOwner, "dispatch_binding_updated", "", tx.snapshot.observedTime()); err != nil {
				return empty, err
			}
			return in, nil
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, input.RequestID, credentialReceiptKey, plan)
	return out, reconcileRequestMutation(input.RequestID, err, "Read the current Runner binding before retrying this edit.")
}

func (tx *runtimeMutation) runnerEvent(project *runtimeProject, taskID, actor, kind, status string, at time.Time) error {
	if err := tx.event(project, storage.RuntimeProjectEvent{TaskID: taskID, Actor: actor, Kind: kind, Status: status, At: at}); err != nil {
		return err
	}
	return tx.put("project/"+project.ID, *project)
}

func (s *TenantStore) ReserveRunnerDispatch(ctx context.Context, in storage.RunnerDispatchReservation) (*storage.Dispatch, error) {
	if err := normalizeClaim(&in.TaskClaimCommand); err != nil {
		return nil, err
	}
	if in.RequestID == "" || !validRunnerEndpoint(in.BaseURL) || !storage.ValidRuntimeIdentifier(in.PlatformProject) ||
		!storage.ValidRuntimeIdentifier(in.WorkflowID) || (in.BindingID != "" && (!storage.ValidRuntimeIdentifier(in.BindingID) || in.BindingVersion < 1)) ||
		(in.BindingID == "" && in.BindingVersion != 0) {
		return nil, runtimeFault("VALIDATION", "Supply a dispatch request ID, execution platform, workflow and valid binding version.")
	}
	fingerprint, err := storage.RunnerReservationFingerprint(in)
	if err != nil {
		return nil, err
	}
	ref := storage.RunnerDispatchRef{ProjectKey: in.ProjectKey, RequestID: in.RequestID}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	out, err := runRuntimeReconciledCommand(ctx, s, ref.Tenant, true, func(tx *runtimeMutation, replayOnly bool) (*storage.Dispatch, error) {
		actor, expiry, err := worker(ctx, tx.snapshot, ref.Project, in.Credential)
		if err != nil {
			return nil, err
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return nil, err
		}
		if !expiry.After(at.Add(leaseClockMargin)) {
			return nil, runtimeFault("UNAUTHORIZED", "The Agent credential is expiring.")
		}
		credential := credentialKey(in.Credential)
		prior, found, err := readRunnerDispatch(ctx, tx.snapshot, ref)
		if err != nil {
			return nil, err
		}
		if found {
			if prior.Value.Automatic || prior.Agent != actor.ID || prior.CredentialKey != credential || prior.Fingerprint != fingerprint {
				return nil, runtimeFault("CONFLICT", "This dispatch request belongs to another Agent, credential or input.")
			}
			return &prior.Value, nil
		}
		emptyReceipt, err := in.EmptyReceipt(actor.ID, contentRef([]byte(in.Credential)))
		if err != nil {
			return nil, err
		}
		receipts := credentialReceipts{tx: tx}
		if found, err := emptyReceipt.Read(ctx, receipts); err != nil || found {
			return nil, err
		}
		if replayOnly {
			return nil, ErrCommitUnknown
		}
		target, found, err := readRunnerBinding(ctx, tx.snapshot, ref.Project, runnerBindingID(in.BaseURL, in.PlatformProject, in.WorkflowID))
		if err != nil {
			return nil, err
		}
		if !found || !target.Enabled {
			return nil, runtimeFault("FORBIDDEN", "No enabled binding for the requested execution target.")
		}
		if in.BindingID != "" && (in.BindingID != target.ID || in.BindingVersion != target.Version) {
			return nil, runtimeFault("CONFLICT", "The dispatch binding was updated. Reload it before submitting.")
		}
		project, err := projectRecord(ctx, tx.snapshot, ref.Project)
		if err != nil {
			return nil, err
		}
		task, err := selectRuntimeClaimTask(ctx, tx, &project, in.TaskClaimCommand, actor.ID, at)
		if err != nil {
			return nil, err
		}
		if task == nil {
			if len(tx.changes) != 0 {
				if err := tx.put("project/"+project.ID, project); err != nil {
					return nil, err
				}
			}
			tx.fenceLeaseTime(at, expiry)
			tx.deadline = expiry.Add(-leaseClockMargin)
			return nil, emptyReceipt.Save(ctx, receipts)
		}
		tx.fenceLeaseTime(at, expiry)
		tx.deadline = expiry.Add(-leaseClockMargin)
		return tx.reserveRunnerTask(ctx, ref, &project, *task, target, actor.ID, credential, fingerprint, at, 0)
	})
	return out, reconcileRequestMutation(in.RequestID, err, "")
}

func (tx *runtimeMutation) reserveRunnerTask(ctx context.Context, ref storage.RunnerDispatchRef, project *runtimeProject, task storage.RuntimeTask,
	target storage.DispatchBinding, actor, credential, fingerprint string, at time.Time, policyVersion int64) (*storage.Dispatch, error) {
	task.RunnerRequest = ref.RequestID
	lease, err := issueRuntimeLease(tx, project, task, actor, at)
	if err != nil {
		return nil, err
	}
	d := storage.Dispatch{TaskID: task.ID, Attempt: int(lease.Attempt), Status: "submitting", Title: task.Title,
		Key: storage.NewRunnerDispatchKey(), Target: &target, Automatic: policyVersion > 0}
	d.Input = storage.RunnerDispatchInput(ref, d.TaskID, d.Attempt, d.Title)
	d.InputDigest = contentRef([]byte(d.Input))
	row := runtimeRunnerDispatch{Value: d, Agent: actor, CredentialKey: credential, Fingerprint: fingerprint,
		Generation: lease.LeaseGeneration, PolicyVersion: policyVersion, WorkUntil: at}
	if err := tx.put(runnerDispatchKey(ref), row); err != nil {
		return nil, err
	}
	if _, found, err := record[string](ctx, tx.snapshot, runnerLatestKey(ref.Project, task.ID)); err != nil {
		return nil, err
	} else if !found {
		if err := tx.updateRunnerDirectory(ctx, runnerTaskDirectory(ref.Project), task.ID, false); err != nil {
			return nil, err
		}
	}
	if err := tx.put(runnerLatestKey(ref.Project, task.ID), ref.RequestID); err != nil {
		return nil, err
	}
	if err := tx.updateRunnerDirectory(ctx, runnerPendingKey(ref.Project), ref.RequestID, false); err != nil {
		return nil, err
	}
	if err := tx.runnerEvent(project, task.ID, actor, "dispatch_reserved", "doing", at); err != nil {
		return nil, err
	}
	d.Start = true
	return &d, nil
}

func runnerAccessLost(err error) bool {
	var fault *storage.TaskClaimError
	return errors.As(err, &fault) && (fault.Code == "UNAUTHORIZED" || fault.Code == "FORBIDDEN")
}
