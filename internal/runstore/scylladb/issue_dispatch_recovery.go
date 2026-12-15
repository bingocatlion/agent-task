// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	issueDispatchRecoveryTable   = "mantis_execution_issue_dispatch_recovery"
	issueDispatchRecoveryBuckets = 16
	issueDispatchRecoveryPage    = 12
	issueDispatchStageTimeout    = time.Minute
)

type issueDispatchCandidate struct {
	issue, key string
	revision   int64
	created    int64
}

// IssueDispatchRecoveryCursor keeps one Worker's place in bounded candidate
// discovery. Candidate rows can survive Worker or API process replacement.
type IssueDispatchRecoveryCursor struct {
	bucket int
	after  issueDispatchCandidate
}

func issueDispatchRecoveryBucket(issueID string) int {
	return int(sha256.Sum256([]byte(issueID))[0]) % issueDispatchRecoveryBuckets
}

func (r *IssueDispatches) stageIssueDispatchRecovery(ctx context.Context, receipt scyllaIssueDispatchReceipt) error {
	issueID, key := receipt.Intent.IssueID, receipt.Intent.Key
	bucket := issueDispatchRecoveryBucket(issueID)
	query := "INSERT INTO " + r.recovery + " (bucket,issue_id,head_revision,request_key,created_ms)" +
		" VALUES (?,?,?,?,toUnixTimestamp(now())) IF NOT EXISTS"
	_, err := r.issues.cas(ctx, query, bucket, issueID, receipt.HeadRevision, key)
	if err == nil {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	var created int64
	query = "SELECT created_ms FROM " + r.recovery + " WHERE bucket=? AND issue_id=? AND head_revision=? AND request_key=?"
	if readErr := r.issues.query(proof, query, bucket, issueID, receipt.HeadRevision, key).Consistency(gocql.LocalSerial).Scan(&created); readErr == nil && created > 0 {
		return nil
	}
	return errors.Join(ErrIssueContentCommitUnknown, err)
}

func (r *IssueDispatches) ReconcileIssueDispatches(ctx context.Context, cursor *IssueDispatchRecoveryCursor) error {
	for range 4 {
		page, err := r.readIssueDispatchRecoveryPage(ctx, *cursor)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			cursor.bucket = (cursor.bucket + 1) % issueDispatchRecoveryBuckets
			cursor.after = issueDispatchCandidate{}
			continue
		}
		var reconcileErr error
		for _, candidate := range page {
			candidateCtx, cancel := context.WithTimeout(ctx, commandTimeout)
			done, err := r.reconcileIssueDispatch(candidateCtx, candidate)
			if err == nil && done {
				err = r.dropIssueDispatchCandidate(candidateCtx, candidate)
			}
			cancel()
			reconcileErr = errors.Join(reconcileErr, err)
		}
		cursor.after = page[len(page)-1]
		if len(page) < issueDispatchRecoveryPage {
			cursor.bucket = (cursor.bucket + 1) % issueDispatchRecoveryBuckets
			cursor.after = issueDispatchCandidate{}
		}
		return reconcileErr
	}
	return nil
}

func (r *IssueDispatches) readIssueDispatchRecoveryPage(ctx context.Context, cursor IssueDispatchRecoveryCursor) ([]issueDispatchCandidate, error) {
	query := "SELECT issue_id,head_revision,request_key,created_ms FROM " + r.recovery + " WHERE bucket=?"
	args := []any{cursor.bucket}
	if cursor.after.issue != "" {
		query += " AND (issue_id,head_revision,request_key) > (?,?,?)"
		args = append(args, cursor.after.issue, cursor.after.revision, cursor.after.key)
	}
	rows := r.issues.query(ctx, query+" LIMIT ?", append(args, issueDispatchRecoveryPage)...).Consistency(gocql.LocalQuorum).Iter()
	page := make([]issueDispatchCandidate, 0, issueDispatchRecoveryPage)
	var candidate issueDispatchCandidate
	for rows.Scan(&candidate.issue, &candidate.revision, &candidate.key, &candidate.created) {
		if !validProjectID(candidate.issue) || candidate.revision <= 0 || !validIssueReservationKey(candidate.key) || candidate.created <= 0 {
			return nil, errors.Join(errIssueContentInvalid, rows.Close())
		}
		page = append(page, candidate)
	}
	return page, rows.Close()
}

func (r *IssueDispatches) dropIssueDispatchCandidate(ctx context.Context, candidate issueDispatchCandidate) error {
	query := "DELETE FROM " + r.recovery + " WHERE bucket=? AND issue_id=? AND head_revision=? AND request_key=? IF created_ms=?"
	_, err := r.issues.cas(ctx, query, issueDispatchRecoveryBucket(candidate.issue), candidate.issue, candidate.revision, candidate.key, candidate.created)
	return err
}

func (r *IssueDispatches) reconcileIssueDispatch(ctx context.Context, candidate issueDispatchCandidate) (bool, error) {
	receipt, found, err := r.issues.readIssueDispatch(ctx, candidate.issue, candidate.key)
	if err != nil {
		return false, err
	}
	if !found {
		return r.abandonUncommittedIssueCandidate(ctx, candidate)
	}
	if receipt.HeadRevision != candidate.revision || receipt.State == issueDispatchDenied {
		return true, nil
	}
	row, present, err := r.issues.issueRecord(ctx, receipt.Intent.IssueID, issueExecution|issueDispatch)
	if err != nil || !present {
		return false, errors.Join(errIssueContentInvalid, err)
	}
	if row.deletionState != "" {
		if row.project != receipt.Intent.ProjectID || receipt.State != issueDispatchPublished || row.dispatchKey != "" || row.executionPending != 0 {
			return false, errIssueContentInvalid
		}
		return true, nil
	}
	result, err := r.resumeIssueDispatch(ctx, receipt.Intent, nil)
	if err != nil {
		current, found, readErr := r.issues.readIssueDispatch(ctx, candidate.issue, candidate.key)
		if readErr == nil && found && current.HeadRevision == candidate.revision && current.State == issueDispatchDenied {
			return true, nil
		}
		if errors.Is(err, ErrIssueCalendarPublicationPending) && readErr == nil {
			return false, nil
		}
		return false, errors.Join(err, readErr)
	}
	if !domain.TerminalRunStatus(result.Run.Status) {
		return false, nil
	}
	settled, err := r.admission.runs.verifyIssueExecutionSettled(ctx, r.tasks, receipt.link())
	if err != nil || !settled {
		return false, err
	}
	if receipt.State != issueDispatchPublished {
		published, found, err := r.issues.readIssueDispatch(ctx, receipt.Intent.IssueID, receipt.Intent.Key)
		if err != nil || !found || published.Intent != receipt.Intent || published.HeadRevision != receipt.HeadRevision ||
			published.Task.ID != receipt.Task.ID || published.Task.DispatchGeneration != receipt.Task.DispatchGeneration {
			return false, errors.Join(errIssueContentInvalid, err)
		}
		receipt = published
	}
	row, issue, err := r.dispatchIssue(ctx, receipt.Intent)
	if err != nil {
		return false, err
	}
	return r.issues.settleIssueDispatchProgress(ctx, row, issue, receipt, result.Run)
}

// A producer may have staged the directory row without publishing an Issue
// reservation yet. Never delete it until that exact head can no longer commit.
func (r *IssueDispatches) abandonUncommittedIssueCandidate(ctx context.Context, candidate issueDispatchCandidate) (bool, error) {
	row, found, err := r.issues.issueRecord(ctx, candidate.issue, 0)
	if err != nil || !found {
		return false, err
	}
	if row.revision < candidate.revision {
		return false, errIssueContentInvalid
	}
	if row.revision == candidate.revision {
		if row.now.Sub(time.UnixMilli(candidate.created)) < issueDispatchStageTimeout || row.revision == math.MaxInt64 {
			return false, nil
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return false, err
		}
		query := "UPDATE " + r.issues.authority + " SET revision=?,operation_id=? WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?"
		applied, err := r.issues.cas(ctx, query, row.revision+1, op, row.id, row.revision, row.project)
		if err != nil || !applied {
			return false, err
		}
	}
	// The proposal may have won between our first receipt check and the head
	// read. Prove absence after fencing the old revision, never before it.
	receipt, found, err := r.issues.readIssueDispatch(ctx, candidate.issue, candidate.key)
	return err == nil && (!found || receipt.HeadRevision != candidate.revision), err
}
