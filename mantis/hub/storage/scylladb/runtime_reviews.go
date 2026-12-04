// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type runtimeReviewReceipt struct {
	Fingerprint string
	Result      storage.TaskReviewResult
}

type reviewWritebackIntent struct {
	Change, TaskID, SpecKey string
	Revision                int64
}

func reviewWritebackKey(project, change, task string) string {
	return "writeback/" + project + "/" + change + "/" + task
}

func reviewKey(in storage.TaskReview, actor string) string {
	return "receipt/review-task/" + in.Project + "/" + actor + "/" + in.RequestID
}

func reviewAuthority(ctx context.Context, snap Snapshot, key storage.ProjectKey, bearer string) (storage.RuntimeActor, time.Time, error) {
	actor, expiry, err := runtimeActor(ctx, snap, key.Project, bearer)
	if err == nil && !actor.Owner && !actor.Reviewer {
		err = runtimeFault("FORBIDDEN", "A separately authorized Owner or Reviewer is required.")
	}
	return actor, expiry, err
}

// Review decides the inspected submission and publishes the decision with its receipt.
func (s *TenantStore) Review(ctx context.Context, in storage.TaskReview) (storage.TaskReviewResult, error) {
	var empty storage.TaskReviewResult
	if !validTaskAccess(in.TaskAccess) || (in.Verdict != "approve" && in.Verdict != "reject") ||
		(in.Verdict == "reject" && strings.TrimSpace(in.Note) == "") || len(in.Note) > 16*1024 || !storage.ValidTaskText(in.Note) {
		return empty, runtimeFault("VALIDATION", "Supply a task and an approval or rejection. A rejection requires feedback.")
	}
	if in.Revision < 0 || (in.Revision == 0 && in.RequestID != "") || (in.Revision > 0 && !storage.ValidRuntimeIdentifier(in.RequestID)) {
		return empty, runtimeFault("VALIDATION", "Supply both a positive submission revision and a valid review request ID.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskReview)
	fingerprint, err := in.ReceiptFingerprint()
	if err != nil {
		return empty, err
	}
	result, err := runRuntimeMutation(ctx, s, in.Tenant, func(tx *runtimeMutation) (storage.TaskReviewResult, error) {
		actor, expiry, err := reviewAuthority(ctx, tx.snapshot, in.ProjectKey, in.Credential)
		if err != nil {
			return empty, err
		}
		project, err := projectRecord(ctx, tx.snapshot, in.Project)
		if err != nil {
			return empty, err
		}
		at, err := leaseTime(ctx, tx.snapshot)
		if err != nil {
			return empty, err
		}
		if !expiry.IsZero() && !expiry.After(at.Add(leaseClockMargin)) {
			return empty, runtimeFault("UNAUTHORIZED", "The Reviewer credential is expiring.")
		}
		if in.RequestID != "" {
			if prior, found, err := readReviewReceipt(ctx, tx.snapshot, in, actor.ID, fingerprint); err != nil || found {
				return prior, err
			}
		} else if !actor.Owner {
			return empty, runtimeFault("VALIDATION", "A Reviewer must provide the inspected submission revision and request ID.")
		}
		if !expiry.IsZero() {
			tx.deadline = expiry.Add(-leaseClockMargin)
		}
		tx.fenceLeaseTime(at, expiry)
		result, err := tx.publishReview(ctx, &project, in, actor, at)
		if err != nil || in.RequestID == "" {
			return result, err
		}
		return result, tx.put(reviewKey(in, actor.ID), runtimeReviewReceipt{Fingerprint: fingerprint, Result: result})
	})
	if !errors.Is(err, ErrCommitUnknown) {
		return result, err
	}
	return s.reconcileReview(ctx, in, fingerprint)
}

func (tx *runtimeMutation) publishReview(ctx context.Context, project *runtimeProject, in storage.TaskReview, actor storage.RuntimeActor, at time.Time) (storage.TaskReviewResult, error) {
	var empty storage.TaskReviewResult
	row, err := readTaskWithDependencies(ctx, tx.snapshot, *project, in.TaskID)
	if err != nil {
		return empty, err
	}
	if row.Status != "review" || (in.Revision != 0 && in.Revision != row.Revision) {
		return empty, runtimeFault("CONFLICT", "This submission is no longer awaiting review at the inspected version.")
	}
	submission, found, err := record[runtimeSubmission](ctx, tx.snapshot, submissionKey(in.Project, in.TaskID))
	if err != nil {
		return empty, err
	}
	if !found || submission.Actor == "" || submission.Revision <= 0 || submission.Revision != row.Revision || row.Version == math.MaxInt64 {
		return empty, ErrNodeIntegrity
	}
	if submission.Actor == actor.ID {
		return empty, runtimeFault("FORBIDDEN", "The submitter cannot review this task.")
	}
	if in.Revision == 0 && slices.ContainsFunc(row.Notes, func(note storage.RuntimeNote) bool {
		return note.Kind == "review_approve" || note.Kind == "review_reject"
	}) {
		return empty, runtimeFault("CONFLICT", "A resubmission requires its current submission revision.")
	}
	row.Version++
	if in.Verdict == "approve" {
		row.Status = "done"
		if row.Source == "openspec" {
			row.SyncStatus = "pending"
			intent := reviewWritebackIntent{Change: row.Change, TaskID: row.ID, SpecKey: row.Key, Revision: row.Revision}
			if err := tx.put(reviewWritebackKey(project.ID, row.Change, row.ID), intent); err != nil {
				return empty, err
			}
		}
	} else {
		row.Status = "todo"
		if err := tx.put(preferenceKey(in.Project, in.TaskID), runtimePreference{
			Agent: submission.Actor, Until: at.Add(storage.DefaultTaskPreference), CredentialKey: submission.CredentialKey}); err != nil {
			return empty, err
		}
		if err := tx.reopenDependentTasks(ctx, project, row, actor.ID, at); err != nil {
			return empty, err
		}
	}
	kind := "review_" + in.Verdict
	if err := tx.event(project, storage.RuntimeProjectEvent{TaskID: row.ID, Actor: actor.ID, Kind: kind, Status: row.Status, At: at}); err != nil {
		return empty, err
	}
	body := in.Note
	if body == "" {
		role := "Reviewer"
		if actor.Owner {
			role = "Owner"
		}
		body = role + " verdict: " + in.Verdict
	}
	row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.Cursor, Author: actor.ID, Kind: kind, Body: body, Created: at})
	if err := tx.put(taskRecordKey(project.ID, row.ID), row); err != nil {
		return empty, err
	}
	return storage.TaskReviewResult{TaskID: row.ID, Version: row.Version, Status: row.Status, Revision: row.Revision, Task: &row},
		tx.put("project/"+project.ID, *project)
}

func (tx *runtimeMutation) reopenDependentTasks(ctx context.Context, project *runtimeProject, upstream storage.RuntimeTask, actor string, at time.Time) error {
	tasks, err := projectTasks(ctx, tx.snapshot, *project)
	if err != nil {
		return err
	}
	for _, item := range tasks {
		row := item.row
		if (row.Status != "doing" && row.Status != "review") || !slices.ContainsFunc(row.Dependencies, func(dep storage.RuntimeDependency) bool {
			return dep.ID == upstream.ID
		}) {
			continue
		}
		if err := tx.event(project, storage.RuntimeProjectEvent{TaskID: row.ID, Actor: actor, Kind: "dependency_reopened", Status: row.Status, At: at}); err != nil {
			return err
		}
		row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.Cursor, Author: "system", Kind: "dependency_reopened",
			Body: "Dependency returned for review: " + upstream.Key, Created: at})
		if err := tx.put(taskRecordKey(project.ID, row.ID), row); err != nil {
			return err
		}
	}
	return nil
}

func readReviewReceipt(ctx context.Context, snap Snapshot, in storage.TaskReview, actor, fingerprint string) (storage.TaskReviewResult, bool, error) {
	prior, found, err := record[runtimeReviewReceipt](ctx, snap, reviewKey(in, actor))
	if err != nil || !found {
		return storage.TaskReviewResult{}, found, err
	}
	if prior.Fingerprint != fingerprint {
		return storage.TaskReviewResult{}, true, runtimeFault("CONFLICT", "Request ID was used for a different review.")
	}
	if prior.Result.TaskID != in.TaskID || prior.Result.Revision != in.Revision || prior.Result.Task == nil {
		return storage.TaskReviewResult{}, true, ErrNodeIntegrity
	}
	return prior.Result, true, nil
}

func (s *TenantStore) reconcileReview(ctx context.Context, in storage.TaskReview, fingerprint string) (_ storage.TaskReviewResult, resultErr error) {
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the original review with the same identifier to reconcile the result.")
	var empty storage.TaskReviewResult
	if in.RequestID == "" {
		return empty, unknown
	}
	snap, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return empty, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, _, err := reviewAuthority(ctx, snap, in.ProjectKey, in.Credential)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return empty, err
		}
		return empty, unknown
	}
	result, found, err := readReviewReceipt(ctx, snap, in, actor.ID, fingerprint)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return empty, err
		}
		return empty, unknown
	}
	if !found {
		return empty, unknown
	}
	return result, nil
}

// ReviewBatch returns each independently committed decision in input order.
func (s *TenantStore) ReviewBatch(ctx context.Context, in storage.TaskReviewBatch) (_ []storage.TaskReviewItemResult, resultErr error) {
	if !validProject(in.ProjectKey) || len(in.Items) < 1 || len(in.Items) > storage.MaxReviewBatchSize {
		return nil, runtimeFault("VALIDATION", "Supply a valid project and between 1 and 100 review items.")
	}
	snap, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	if _, _, err := reviewAuthority(storage.WithCredentialOperation(ctx, storage.CredentialOperation{}), snap, in.ProjectKey, in.Credential); err != nil {
		return nil, err
	}
	if _, err := projectRecord(ctx, snap, in.Project); err != nil {
		return nil, err
	}
	out := make([]storage.TaskReviewItemResult, 0, len(in.Items))
	for _, item := range in.Items {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		result := storage.TaskReviewItemResult{TaskID: item.TaskID}
		if item.Revision <= 0 {
			result.Error = &storage.TaskClaimError{Code: "VALIDATION", Message: "A submission revision is required for each batch item."}
		} else {
			decision, err := s.Review(ctx, storage.TaskReview{TaskAccess: storage.TaskAccess{
				ProjectKey: in.ProjectKey, TaskID: item.TaskID, Credential: in.Credential},
				Verdict: item.Verdict, Note: item.Note, Revision: item.Revision, RequestID: item.RequestID})
			if err == nil {
				result.Decision = &decision
			} else if !errors.As(err, &result.Error) {
				if ctx.Err() != nil {
					return out, ctx.Err()
				}
				result.Error = &storage.TaskClaimError{Code: "INTERNAL", Message: "Could not complete this review."}
			}
		}
		out = append(out, result)
	}
	return out, nil
}
