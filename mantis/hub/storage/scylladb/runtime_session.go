// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

// ReportRuntimeIdentity returns the session data and records successful credential use when due.
func (s *TenantStore) ReportRuntimeIdentity(ctx context.Context, tenant, bearer string, presence storage.RuntimePresence) (storage.RuntimeIdentityReport, error) {
	var empty storage.RuntimeIdentityReport
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidTaskText(presence.Machine, presence.Model) ||
		len(presence.Machine) > 128 || len(presence.Model) > 128 {
		return empty, runtimeFault("VALIDATION", "Supply a valid tenant and machine or model text of at most 128 bytes.")
	}
	if bearer == "" {
		return empty, runtimeFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	key := credentialKey(bearer)
	if presence != (storage.RuntimePresence{}) {
		return s.commitRuntimeIdentity(ctx, tenant, key, presence)
	}
	out, due, err := s.readRuntimeIdentity(ctx, tenant, key, true)
	if err != nil || !due {
		return out, err
	}
	out, err = s.commitRuntimeIdentity(ctx, tenant, key, presence)
	var fault *storage.TaskClaimError
	if ctx.Err() == nil && (errors.Is(err, ErrCommitUnknown) || errors.Is(err, ErrTenantWriteFrozen) ||
		(errors.As(err, &fault) && fault.Code == "LEASE_LOST")) {
		// Recheck current authority without retrying the optional activity write.
		out, _, err = s.readRuntimeIdentity(ctx, tenant, key, false)
	}
	return out, err
}

type identityObservation struct {
	actor storage.RuntimeActor
	token runtimeCredential
	at    time.Time
}

// activityDue admits only currently observable non-Owner credentials to the write path.
func (in identityObservation) activityDue() bool {
	return !in.actor.Owner && in.token.Expires.After(in.at.Add(leaseClockMargin)) &&
		(in.token.LastUsedAt == nil || !in.token.LastUsedAt.After(in.at.Add(-storage.AgentCredentialObservationInterval)))
}

// readRuntimeIdentity serves recent observations from a pinned root without acquiring the write queue.
func (s *TenantStore) readRuntimeIdentity(ctx context.Context, tenant, key string, allowObservation bool) (_ storage.RuntimeIdentityReport, _ bool, resultErr error) {
	var empty storage.RuntimeIdentityReport
	view, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return empty, false, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	view.verifiedNodes = make(map[string]treeNode)
	observation, err := readIdentityObservation(ctx, view, key)
	if err != nil {
		return empty, false, err
	}
	if allowObservation && observation.activityDue() {
		return empty, true, nil
	}
	out, err := observation.report(ctx, view)
	return out, false, err
}

// commitRuntimeIdentity rechecks authority and the observation window after taking the write path.
func (s *TenantStore) commitRuntimeIdentity(ctx context.Context, tenant, key string, presence storage.RuntimePresence) (storage.RuntimeIdentityReport, error) {
	updatesPresence := presence != (storage.RuntimePresence{})
	return runRuntimeReconciledCommand(ctx, s, tenant, updatesPresence, func(tx *runtimeMutation, replayOnly bool) (storage.RuntimeIdentityReport, error) {
		var empty storage.RuntimeIdentityReport
		observation, err := readIdentityObservation(ctx, tx.snapshot, key)
		if err != nil {
			return empty, err
		}
		if updatesPresence && !observation.actor.Owner {
			if observation.actor.CredentialPolicy != "" {
				return empty, runtimeFault("FORBIDDEN", "Updating machine details requires a project-wide credential.")
			}
			if replayOnly {
				// The assignment is satisfied only while all supplied fields still match.
				current, found, err := record[runtimePresence](ctx, tx.snapshot, "presence/"+observation.actor.ID)
				if err != nil {
					return empty, err
				}
				if !found || (presence.Machine != "" && presence.Machine != current.Machine) ||
					(presence.Model != "" && presence.Model != current.Model) {
					return empty, ErrCommitUnknown
				}
				return observation.report(ctx, tx.snapshot)
			}
			if !observation.token.Expires.After(observation.at.Add(leaseClockMargin)) {
				return empty, runtimeFault("UNAUTHORIZED", "The Agent credential is expiring.")
			}
			if err := tx.writeRuntimeIdentityMetadata(ctx, observation.actor.ID, presence); err != nil {
				return empty, err
			}
		}
		if !replayOnly && observation.activityDue() {
			observation.token.LastUsedAt = &observation.at
			if err := tx.put(key, observation.token); err != nil {
				return empty, err
			}
		}
		if len(tx.changes) != 0 {
			tx.deadline = observation.token.Expires.Add(-leaseClockMargin)
			tx.fenceLeaseTime(observation.at, observation.token.Expires)
		}
		return observation.report(ctx, tx.snapshot)
	})
}

// readIdentityObservation pins credential authority to the same root and clock as identity details.
func readIdentityObservation(ctx context.Context, view Snapshot, key string) (identityObservation, error) {
	var empty identityObservation
	token, err := readActiveRuntimeCredential(ctx, view, key)
	if err != nil {
		return empty, err
	}
	actor, expires, err := resolveRuntimeCredentialActor(ctx, view, "", token, true)
	if err != nil {
		return empty, err
	}
	out := identityObservation{actor: actor, token: token}
	if actor.Owner {
		return out, nil
	}
	if !storage.AllowsCredentialOperation(ctx, actor.CredentialPolicy, actor.Project) {
		return empty, runtimeFault("FORBIDDEN", "This credential is not permitted for identity reporting.")
	}
	out.at, err = leaseTime(ctx, view)
	if err != nil {
		return empty, err
	}
	if !expires.After(out.at) {
		return empty, runtimeFault("UNAUTHORIZED", "The Agent credential has expired.")
	}
	return out, err
}

// report attaches active claims only for a project-wide execution credential.
func (in identityObservation) report(ctx context.Context, view Snapshot) (storage.RuntimeIdentityReport, error) {
	actor := in.actor
	out := storage.RuntimeIdentityReport{Actor: actor}
	if actor.Owner || actor.CredentialPolicy != "" {
		return out, nil
	}
	var err error
	out.RuleVersions, err = readLegacyRuleReferences(ctx, view, actor.Project)
	if err != nil || actor.Reviewer || actor.Scope == "read" {
		return out, err
	}
	out.ActiveClaims, err = readRuntimeIdentityClaims(ctx, view, actor, in.at)
	return out, err
}

func (tx *runtimeMutation) writeRuntimeIdentityMetadata(ctx context.Context, agent string, in storage.RuntimePresence) error {
	key := "presence/" + agent
	prior, found, err := record[runtimePresence](ctx, tx.snapshot, key)
	if err != nil {
		return err
	}
	next := prior
	if !found {
		next.SeenAt = time.Unix(0, 0).UTC()
	}
	if in.Machine != "" {
		next.Machine = in.Machine
	}
	if in.Model != "" {
		next.Model = in.Model
	}
	if next == prior {
		return nil
	}
	return tx.put(key, next)
}

func readRuntimeIdentityClaims(ctx context.Context, view Snapshot, actor storage.RuntimeActor, at time.Time) ([]storage.RuntimeLeaseReference, error) {
	project, err := projectRecord(ctx, view, actor.Project)
	if err != nil {
		return nil, err
	}
	rows, err := activeProjectLeaseRows(ctx, view, project, at)
	if err != nil {
		return nil, err
	}
	var out []storage.RuntimeLeaseReference
	for _, item := range rows {
		row := item.row
		if row.RunnerRequest != "" || row.Holder != actor.ID || row.Status != "doing" || row.LeaseUntil == nil || !row.LeaseUntil.After(at) {
			continue
		}
		claim := storage.RuntimeLeaseReference{TaskID: row.ID, Attempt: int(row.Attempt), LeaseGeneration: row.Generation, LeaseUntil: *row.LeaseUntil}
		for _, note := range slices.Backward(row.Notes) {
			if note.Kind == "review_reject" {
				claim.ReviewFeedback = note.Body
				break
			}
		}
		out = append(out, claim)
	}
	slices.SortFunc(out, func(a, b storage.RuntimeLeaseReference) int {
		if byDeadline := a.LeaseUntil.Compare(b.LeaseUntil); byDeadline != 0 {
			return byDeadline
		}
		return cmp.Compare(a.TaskID, b.TaskID)
	})
	return out, nil
}

func activeProjectLeaseRows(ctx context.Context, view Snapshot, project runtimeProject, at time.Time) ([]projectTask, error) {
	minutes, indexed, err := record[[]int64](ctx, view, leaseBucketsKey(project.ID))
	if err != nil {
		return nil, err
	}
	if !indexed {
		return projectTasks(ctx, view, project)
	}
	var out []projectTask
	for i, minute := range minutes {
		if i > 0 && minute <= minutes[i-1] {
			return nil, ErrNodeIntegrity
		}
		if minute < leaseBucketMinute(at) {
			continue
		}
		bucket, err := readLeaseBucket(ctx, view, project.ID, minute)
		if err != nil {
			return nil, err
		}
		for id, candidate := range bucket {
			if !candidate.Deadline.After(at) {
				continue
			}
			row, err := loadTaskRecord(ctx, view, project.ID, id)
			if err != nil {
				return nil, err
			}
			observed := currentLeaseCandidate(row)
			if observed.Generation == candidate.Generation && observed.Deadline.Equal(candidate.Deadline) && leaseBucketMinute(candidate.Deadline) == minute {
				out = append(out, projectTask{row: row})
			}
		}
	}
	return out, nil
}
