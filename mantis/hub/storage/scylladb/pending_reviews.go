// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"math"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (s *TenantStore) PendingReviews(ctx context.Context, in storage.PendingTaskReviewQuery) (_ []storage.PendingTaskReview, resultErr error) {
	if !validProject(in.ProjectKey) || !in.ValidPage() {
		return nil, runtimeFault("VALIDATION", "Supply a valid project and pending review page.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snapshot, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return nil, err
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	snapshot.verifiedNodes = make(map[string]treeNode)
	actor, expiry, err := runtimeActor(ctx, snapshot, in.Project, in.Credential)
	if err != nil {
		return nil, err
	}
	if actor.ID != in.Principal {
		return nil, runtimeFault("UNAUTHORIZED", "The credential no longer identifies this reviewer.")
	}
	project, err := projectRecord(ctx, snapshot, in.Project)
	if err != nil {
		return nil, err
	}
	if !actor.Owner && !actor.Reviewer {
		return nil, nil
	}
	if !expiry.IsZero() {
		at, err := leaseTime(ctx, snapshot)
		if err != nil {
			return nil, err
		}
		if !expiry.After(at.Add(leaseClockMargin)) {
			return nil, runtimeFault("UNAUTHORIZED", "The Reviewer credential is expiring.")
		}
	}
	positions, err := projectTaskPositions(ctx, snapshot, project, false)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(positions, func(a, b taskPosition) int { return strings.Compare(a.TaskID, b.TaskID) })
	var out []storage.PendingTaskReview
	for _, pos := range positions {
		if pos.TaskID <= in.AfterTask {
			continue
		}
		row, err := loadTaskRecord(ctx, snapshot, project.ID, pos.TaskID)
		if err != nil {
			return nil, err
		}
		if row.Status != "review" || row.Revision <= 0 || row.Version == math.MaxInt64 {
			continue
		}
		submission, found, err := record[runtimeSubmission](ctx, snapshot, submissionKey(in.Project, row.ID))
		if err != nil {
			return nil, err
		}
		if !found || submission.Actor == "" || submission.Revision != row.Revision || submission.Actor == actor.ID {
			continue
		}
		out = append(out, storage.PendingTaskReview{Project: in.Project, TaskID: row.ID, Title: row.Title, Revision: row.Revision})
		if len(out) > in.PageSize {
			break
		}
	}
	return out, nil
}
