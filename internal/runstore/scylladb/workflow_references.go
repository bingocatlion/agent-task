// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"slices"
	"sync"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"golang.org/x/sync/errgroup"
)

var _ runstore.WorkflowRunReader = (*RunsRepo)(nil)
var _ issuestore.WorkflowBindingReader = (*IssuesRepo)(nil)

// ActiveWorkflowRunCount walks all eligible recovery partitions, including
// queued work. The presentation cap on recent runs is unsafe for references.
func (r *RunsRepo) ActiveWorkflowRunCount(ctx context.Context, workflowID string) (int, error) {
	if !validProjectID(workflowID) {
		return 0, apperr.New(apperr.Invalid, "invalid workflow ID")
	}
	if !r.runIndexEnabled() {
		return 0, errRunIndexUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	partitions := addRunIndexPartitions(nil, runIndexRecovery, runIndexGlobalShards)
	if err := r.advanceRunIndexMonths(ctx, partitions); err != nil {
		return 0, err
	}
	const budget = 2 * runReadParallelism
	count := 0
	for active := latestRunIndexPartitions(partitions); len(active) > 0; active = latestRunIndexPartitions(partitions) {
		err := r.walkRunIndexMonth(ctx, active, budget, func(batch []runIndexCandidate) (int, error) {
			runs, err := r.readIndexedRuns(ctx, batch, 0, r.readCommandHeader, true)
			if err != nil {
				return 0, err
			}
			for _, run := range runs {
				if run.WorkflowID == workflowID {
					count++
				}
			}
			return budget, nil
		})
		if err != nil {
			return 0, err
		}
		if err := r.advanceRunIndexMonths(ctx, active); err != nil {
			return 0, err
		}
	}
	return count, nil
}

// OpenWorkflowIssueIDs checks persisted issue bindings across projects, since
// shared workflows may be used outside the project that owns them.
func (r *IssuesRepo) OpenWorkflowIssueIDs(ctx context.Context, workflowID string) ([]string, error) {
	if !validProjectID(workflowID) {
		return nil, apperr.New(apperr.Invalid, "invalid workflow ID")
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	group, reads := errgroup.WithContext(ctx)
	var ids []string
	var lock sync.Mutex
	for bucket := range issueIndexBuckets {
		group.Go(func() error {
			return r.walkIssueCandidates(reads, issueIndexGlobal, bucket, func(issue domain.Issue) {
				if slices.Contains(issuestore.OpenWorkflowIDs(issue), workflowID) {
					lock.Lock()
					ids = append(ids, issue.ID)
					lock.Unlock()
				}
			})
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	slices.Sort(ids)
	return slices.Compact(ids), nil
}
