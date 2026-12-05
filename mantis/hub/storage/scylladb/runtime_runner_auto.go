// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type runtimeRunnerPolicy struct {
	Value    storage.AutoDispatchPolicy
	Version  int64
	Platform string
}

func runnerPolicyKey(project string) string    { return "runner-policy/" + project }
func runnerPolicyDirectory(base string) string { return "runner-policies/" + contentRef([]byte(base)) }
func runnerAutoLastKey(project string) string  { return "runner-auto-last/" + project }

func readRunnerAutoPolicy(ctx context.Context, view Snapshot, project string) (runtimeRunnerPolicy, error) {
	policy, found, err := record[runtimeRunnerPolicy](ctx, view, runnerPolicyKey(project))
	if err != nil {
		return policy, err
	}
	if !found {
		return runtimeRunnerPolicy{Value: storage.AutoDispatchPolicy{Project: project}}, nil
	}
	if !validStoredRunnerPolicy(policy, project) {
		return policy, ErrNodeIntegrity
	}
	return policy, nil
}

func validStoredRunnerPolicy(policy runtimeRunnerPolicy, project string) bool {
	return policy.Value.Project == project && policy.Version > 0 && validRunnerEndpoint(policy.Platform) &&
		storage.ValidRuntimeIdentifier(policy.Value.AgentID) && policy.Value.AgentID != runtimeOwner &&
		storage.ValidRuntimeIdentifier(policy.Value.BindingID) && policy.Value.BindingVersion > 0
}

func (p runtimeRunnerPolicy) matches(agent string, version int64, binding storage.DispatchBinding) bool {
	return p.Value.Enabled && p.Version == version && p.Value.AgentID == agent && binding.Enabled &&
		p.Value.Project == binding.Project && p.Value.BindingID == binding.ID &&
		p.Value.BindingVersion == binding.Version && p.Platform == binding.BaseURL
}

func (s *TenantStore) ReadRunnerAutoPolicy(ctx context.Context, key storage.ProjectKey, credential string) (_ storage.AutoDispatchPolicy, resultErr error) {
	var empty storage.AutoDispatchPolicy
	if !validProject(key) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return empty, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	if _, err := ownerProject(ctx, view, key, credential); err != nil {
		return empty, err
	}
	policy, err := readRunnerAutoPolicy(ctx, view, key.Project)
	return policy.Value, err
}

func (s *TenantStore) PutRunnerAutoPolicy(ctx context.Context, key storage.ProjectKey, credential string, in storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
	var empty storage.AutoDispatchPolicy
	if !validProject(key) || (in.Project != "" && in.Project != key.Project) ||
		(in.Enabled && (!storage.ValidRuntimeIdentifier(in.BindingID) || !storage.ValidRuntimeIdentifier(in.AgentID) || in.AgentID == runtimeOwner)) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project and, when enabling, a Runner binding and Agent.")
	}
	in.Project = key.Project
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.AutoDispatchPolicy, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, credential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, func(in storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
			prior, err := readRunnerAutoPolicy(ctx, tx.snapshot, key.Project)
			if err != nil {
				return empty, err
			}
			next := prior
			next.Value.Enabled = false
			if in.Enabled {
				next, err = tx.enableRunnerAutoPolicy(ctx, prior, in)
				if err != nil {
					return empty, err
				}
			}
			if prior == next {
				return prior.Value, nil
			}
			if err := tx.publishRunnerAutoPolicy(ctx, &project, prior, next); err != nil {
				return empty, err
			}
			return next.Value, tx.put("project/"+project.ID, project)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, key.Tenant, in.RequestID, credentialReceiptKey, plan)
	return out, reconcileRequestMutation(in.RequestID, err, "Read the current automatic dispatch policy before retrying this edit.")
}

func (tx *runtimeMutation) enableRunnerAutoPolicy(ctx context.Context, prior runtimeRunnerPolicy, in storage.AutoDispatchPolicy) (runtimeRunnerPolicy, error) {
	var empty runtimeRunnerPolicy
	target, found, err := readRunnerBinding(ctx, tx.snapshot, in.Project, in.BindingID)
	if err != nil {
		return empty, err
	}
	if !found || !target.Enabled {
		return empty, invalidRunnerPolicyTarget()
	}
	at, err := leaseTime(ctx, tx.snapshot)
	if err != nil {
		return empty, err
	}
	key, expiry, err := scheduledRunnerCredential(ctx, tx.snapshot, in.Project, in.AgentID, at)
	if err != nil {
		return empty, err
	}
	if key == "" {
		return empty, invalidRunnerPolicyTarget()
	}
	tx.fenceLeaseTime(at, expiry)
	in.BindingVersion = target.Version
	return runtimeRunnerPolicy{Value: in, Platform: target.BaseURL, Version: prior.Version}, nil
}

func invalidRunnerPolicyTarget() error {
	return runtimeFault("FORBIDDEN", "An enabled binding and an active write Agent in this project are required.")
}

func (tx *runtimeMutation) publishRunnerAutoPolicy(ctx context.Context, project *runtimeProject, prior, next runtimeRunnerPolicy) error {
	if prior.Version == math.MaxInt64 {
		return ErrNodeIntegrity
	}
	next.Version = prior.Version + 1
	if prior.Value.Enabled && (!next.Value.Enabled || prior.Platform != next.Platform) {
		if err := tx.updateRunnerDirectory(ctx, runnerPolicyDirectory(prior.Platform), project.ID, true); err != nil {
			return err
		}
	}
	if next.Value.Enabled && (!prior.Value.Enabled || prior.Platform != next.Platform) {
		if err := tx.updateRunnerDirectory(ctx, runnerPolicyDirectory(next.Platform), project.ID, false); err != nil {
			return err
		}
	}
	if err := tx.put(runnerPolicyKey(project.ID), next); err != nil {
		return err
	}
	kind := "dispatch_auto_disabled"
	if next.Value.Enabled {
		kind = "dispatch_auto_enabled"
	}
	return tx.event(project, storage.RuntimeProjectEvent{Kind: kind, Actor: runtimeOwner, At: tx.snapshot.observedTime()})
}

func (tx *runtimeMutation) disableAgentRunnerPolicy(ctx context.Context, project *runtimeProject, agent string) (bool, error) {
	prior, err := readRunnerAutoPolicy(ctx, tx.snapshot, project.ID)
	if err != nil || !prior.Value.Enabled || prior.Value.AgentID != agent {
		return false, err
	}
	next := prior
	next.Value.Enabled = false
	return true, tx.publishRunnerAutoPolicy(ctx, project, prior, next)
}

// scheduledRunnerCredential selects the newest current project-wide REST credential.
func scheduledRunnerCredential(ctx context.Context, view Snapshot, project, agentID string, at time.Time) (string, time.Time, error) {
	var zero time.Time
	agent, found, err := record[runtimeAgent](ctx, view, "agent/"+agentID)
	if err != nil || !found || agent.Disabled {
		return "", zero, err
	}
	grant, found, err := record[runtimeGrant](ctx, view, grantKey(project, agentID))
	if err != nil || !found || !grant.Enabled || grant.Reviewer || (grant.Scope != "write" && grant.Scope != "admin") {
		return "", zero, err
	}
	rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	for generation := agent.Generation; generation > 0; generation-- {
		key, found, err := record[string](ctx, view, credentialGenerationKey(agentID, generation))
		if err != nil {
			return "", zero, err
		}
		if !found {
			continue
		}
		row, found, err := record[runtimeCredential](ctx, view, key)
		if err != nil {
			return "", zero, err
		}
		if !found || row.Agent != agentID || row.Generation != generation || !strings.HasPrefix(key, "credential/") ||
			!validNodeRef(strings.TrimPrefix(key, "credential/")) {
			return "", zero, ErrNodeIntegrity
		}
		if row.Project == project && row.GrantEpoch == grant.CredentialEpoch && row.Policy == "" &&
			storage.AllowsCredentialChannel(rest, row.Channel) && row.activeAt(at.Add(leaseClockMargin)) {
			return key, row.Expires, nil
		}
	}
	return "", zero, nil
}

func lastAutomaticRunnerPending(ctx context.Context, view Snapshot, key storage.ProjectKey) (bool, error) {
	request, found, err := record[string](ctx, view, runnerAutoLastKey(key.Project))
	if err != nil || !found {
		return false, err
	}
	ref := storage.RunnerDispatchRef{ProjectKey: key, RequestID: request}
	row, found, err := readRunnerDispatch(ctx, view, ref)
	if err != nil {
		return false, err
	}
	if !validRunnerRef(ref) || !found || !row.Value.Automatic {
		return false, ErrNodeIntegrity
	}
	return !row.Value.Terminal() || row.Value.ReleasePending, nil
}

func (s *TenantStore) AutomaticRunnerWork(ctx context.Context, tenant, platform, afterProject string) (_ []storage.AutomaticRunnerWork, resultErr error) {
	if !storage.ValidRuntimeIdentifier(tenant) || !validRunnerEndpoint(platform) ||
		(afterProject != "" && !storage.ValidRuntimeIdentifier(afterProject)) {
		return nil, runtimeFault("VALIDATION", "Supply a valid tenant, Runner platform and project cursor.")
	}
	view, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	projects, err := readRuntimeIDDirectory(ctx, view, runnerPolicyDirectory(platform))
	if err != nil || len(projects) == 0 {
		return nil, err
	}
	at, err := leaseTime(ctx, view)
	if err != nil {
		return nil, err
	}
	start, matched := slices.BinarySearch(projects, afterProject)
	if matched {
		start++
	}
	jobs := make([]storage.AutomaticRunnerWork, 0, min(len(projects)-start, runnerPendingLimit))
	for _, project := range projects[start:] {
		job, err := discoverRunnerAutoWork(ctx, view, storage.ProjectKey{Tenant: tenant, Project: project}, platform, at)
		if err != nil {
			return nil, err
		}
		if job != nil {
			jobs = append(jobs, *job)
			if len(jobs) == runnerPendingLimit {
				break
			}
		}
	}
	return jobs, nil
}

func discoverRunnerAutoWork(ctx context.Context, view Snapshot, key storage.ProjectKey, platform string, at time.Time) (*storage.AutomaticRunnerWork, error) {
	policy, err := readRunnerAutoPolicy(ctx, view, key.Project)
	if err != nil {
		return nil, err
	}
	if !policy.Value.Enabled || policy.Platform != platform {
		return nil, ErrNodeIntegrity
	}
	binding, found, err := readRunnerBinding(ctx, view, key.Project, policy.Value.BindingID)
	if err != nil || !found || !policy.matches(policy.Value.AgentID, policy.Version, binding) {
		return nil, err
	}
	pending, err := lastAutomaticRunnerPending(ctx, view, key)
	if err != nil || pending {
		return nil, err
	}
	credential, _, err := scheduledRunnerCredential(ctx, view, key.Project, policy.Value.AgentID, at)
	if err != nil || credential == "" {
		return nil, err
	}
	project, err := projectRecord(ctx, view, key.Project)
	if err != nil {
		return nil, err
	}
	// Stage lease expiry and selection against the read-only root. Reservation repeats it before publishing.
	preview := runtimeMutation{snapshot: view}
	task, err := selectRuntimeClaimTask(ctx, &preview, &project, storage.TaskClaimCommand{ProjectKey: key}, policy.Value.AgentID, at)
	if err != nil || task == nil {
		return nil, err
	}
	return &storage.AutomaticRunnerWork{ProjectKey: key, Target: binding, AgentID: policy.Value.AgentID, PolicyVersion: policy.Version}, nil
}

func (s *TenantStore) ReserveAutomaticRunnerDispatch(ctx context.Context, job storage.AutomaticRunnerWork) (storage.RunnerDispatchRef, error) {
	var empty storage.RunnerDispatchRef
	if !validProject(job.ProjectKey) || !storage.ValidRuntimeIdentifier(job.AgentID) || job.AgentID == runtimeOwner ||
		job.PolicyVersion < 1 || !job.Target.Enabled || job.Target.Project != job.Project || job.Target.Version < 1 ||
		!storage.ValidRuntimeIdentifier(job.Target.ID) || !validRunnerEndpoint(job.Target.BaseURL) {
		return empty, runtimeFault("VALIDATION", "Supply a valid automatic Runner project, policy and target.")
	}
	ref := storage.RunnerDispatchRef{ProjectKey: job.ProjectKey, RequestID: "auto_" + rand.Text()}
	result, err := runRuntimeMutation(ctx, s, job.Tenant, func(tx *runtimeMutation) (storage.RunnerDispatchRef, error) {
		policy, err := readRunnerAutoPolicy(ctx, tx.snapshot, job.Project)
		if err != nil || !policy.matches(job.AgentID, job.PolicyVersion, job.Target) {
			return empty, err
		}
		binding, found, err := readRunnerBinding(ctx, tx.snapshot, job.Project, job.Target.ID)
		if err != nil || !found || binding != job.Target {
			return empty, err
		}
		pending, err := lastAutomaticRunnerPending(ctx, tx.snapshot, job.ProjectKey)
		if err != nil || pending {
			return empty, err
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return empty, err
		}
		credential, expiry, err := scheduledRunnerCredential(ctx, tx.snapshot, job.Project, job.AgentID, at)
		if err != nil || credential == "" {
			return empty, err
		}
		project, err := projectRecord(ctx, tx.snapshot, job.Project)
		if err != nil {
			return empty, err
		}
		task, err := selectRuntimeClaimTask(ctx, tx, &project, storage.TaskClaimCommand{ProjectKey: job.ProjectKey}, job.AgentID, at)
		if err != nil {
			return empty, err
		}
		tx.fenceLeaseTime(at, expiry)
		tx.deadline = expiry.Add(-leaseClockMargin)
		if task == nil {
			if len(tx.changes) != 0 {
				return empty, tx.put("project/"+project.ID, project)
			}
			return empty, nil
		}
		if err := tx.put(runnerAutoLastKey(job.Project), ref.RequestID); err != nil {
			return empty, err
		}
		_, err = tx.reserveRunnerTask(ctx, ref, &project, *task, binding, job.AgentID, credential, contentRef([]byte(ref.RequestID)), at, job.PolicyVersion)
		return ref, err
	})
	if !errors.Is(err, ErrCommitUnknown) {
		return result, err
	}
	confirmed, readErr := s.confirmAutomaticRunnerReservation(ctx, job, ref)
	if readErr != nil || !confirmed {
		return empty, errors.Join(err, readErr)
	}
	return ref, nil
}

// The dispatch row is the durable receipt for this generated request. The
// outbox claim and start paths independently check current authority.
func (s *TenantStore) confirmAutomaticRunnerReservation(ctx context.Context, job storage.AutomaticRunnerWork, ref storage.RunnerDispatchRef) (_ bool, resultErr error) {
	view, err := s.OpenSnapshot(ctx, ref.Tenant)
	if err != nil {
		return false, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	row, found, err := readRunnerDispatch(ctx, view, ref)
	if err != nil || !found {
		return false, err
	}
	if row.Fingerprint != contentRef([]byte(ref.RequestID)) || row.Agent != job.AgentID ||
		row.PolicyVersion != job.PolicyVersion || *row.Value.Target != job.Target {
		return false, ErrNodeIntegrity
	}
	return true, nil
}
