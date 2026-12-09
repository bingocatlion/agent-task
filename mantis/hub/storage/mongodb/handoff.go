// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var _ storage.TaskLeases = (*Store)(nil)

const handoffKind = "task-handoff"
const handoffNextKind = "handoff-next"

type taskSubmission struct {
	Agent            string `bson:"agent"`
	CredentialDigest string `bson:"credential_digest"`
	Revision         int64  `bson:"revision"`
}

// Handoff commits the old task before resolving an optional, separately replayable claim.
func (s *Store) Handoff(ctx context.Context, in storage.TaskHandoff) (storage.TaskHandoffResult, error) {
	var empty storage.TaskHandoffResult
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return empty, err
	}
	if in.ClaimToken == "" || in.LeaseGeneration < 0 || !identifier.MatchString(in.RequestID) ||
		!storage.ValidTaskText(in.Note) || strings.TrimSpace(in.Note) == "" || len(in.Note) > 16*1024 ||
		(in.ToStatus != "review" && in.ToStatus != "blocked" && in.ToStatus != "todo") {
		return empty, fault("VALIDATION", "Supply a valid lease, request ID, note and handoff status.")
	}
	if in.Snapshot != nil {
		if _, err := storage.EncodeTaskCheckpoint(*in.Snapshot); err != nil {
			return empty, err
		}
	}
	fingerprint, err := in.ReceiptFingerprint()
	if err != nil {
		return empty, err
	}
	ctx = storage.WithTaskHandoffOperation(ctx, in.Project, in.TaskID, in.ClaimNext, in.Snapshot != nil)
	result, err := runProjectBatchCommand(ctx, s, keyForProject(in.ProjectKey), in.RequestID, in.Snapshot == nil && !in.ClaimNext, func(ctx context.Context, recoveryOnly bool) (storage.TaskHandoffResult, error) {
		actor, project, _, err := s.fenceWorkerProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return empty, err
		}
		key := receiptID{Scope: project.ID, Principal: actor.ID, Kind: handoffKind, Request: in.RequestID}
		if prior, found, err := readTaskResultReceipt[storage.TaskHandoffResult](ctx, s, key, fingerprint); found || err != nil {
			if err == nil && (prior.TaskID != in.TaskID || prior.Status != in.ToStatus || prior.Version < 1 ||
				prior.Next != nil || prior.NextLeaseLost) {
				return empty, errors.New("MongoDB handoff receipt does not match the original publication")
			}
			return prior, err
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		task, err := s.loadHeldTask(ctx, project, in.TaskID)
		if err != nil {
			return empty, err
		}
		if !activeLease(task, actor.ID, in.ClaimToken, in.LeaseGeneration, project.LeaseClock) {
			return empty, leaseLost()
		}
		if task.Runner != nil {
			return empty, runnerStillOccupied()
		}
		out, err := s.publishHandoff(ctx, &project, task, actor.ID, in)
		if err != nil {
			return empty, err
		}
		return out, saveTaskResultReceipt(ctx, s, key, fingerprint, out)
	})
	if err != nil || !in.ClaimNext {
		return result, err
	}
	cmd := storage.TaskClaimCommand{ProjectKey: in.ProjectKey, RequestID: in.RequestID, Credential: in.Credential, Labels: []string{}}
	result.Next, err = s.claim(ctx, cmd, handoffNextKind, fingerprint)
	var domain *storage.TaskClaimError
	if errors.As(err, &domain) && domain.Code == "LEASE_LOST" {
		result.NextLeaseLost = true
		return result, nil
	}
	if err != nil {
		return empty, err
	}
	return result, nil
}

// publishHandoff records the current submission and retires both lease and recovery credentials.
func (s *Store) publishHandoff(ctx context.Context, project *projectState, task taskDocument, actor string,
	in storage.TaskHandoff) (storage.TaskHandoffResult, error) {
	var empty storage.TaskHandoffResult
	row := &task.Value
	if row.Version == math.MaxInt64 || (in.ToStatus == "review" && row.Revision == math.MaxInt64) {
		return empty, errors.New("MongoDB handoff counters are exhausted")
	}
	row.Status, row.Holder, row.LeaseUntil = in.ToStatus, "", nil
	row.Version++
	task.ClaimDigest, task.Recovery = "", nil
	if in.ToStatus == "review" {
		row.Revision++
		task.Submission = &taskSubmission{Agent: actor, CredentialDigest: digestCredential(in.Credential), Revision: row.Revision}
	}
	if in.Snapshot != nil {
		if err := s.writeCheckpointVersion(ctx, *project, &task, actor, *in.Snapshot); err != nil {
			return empty, err
		}
	}
	if err := s.appendLeaseEvent(ctx, project, row.ID, actor, "task_handoff", row.Status); err != nil {
		return empty, err
	}
	row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.EventCursor, Author: actor, Kind: "handoff",
		Body: in.Note, Created: project.LeaseClock.UTC()})
	if err := s.writeLeaseTask(ctx, task); err != nil {
		return empty, err
	}
	return storage.TaskHandoffResult{TaskID: row.ID, Status: row.Status, Version: row.Version, SubmissionRevision: row.Revision,
		Checkpoint: row.Checkpoint}, nil
}
