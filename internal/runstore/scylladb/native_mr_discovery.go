// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const nativeMRDiscoveryBuckets = 64
const nativeMRDiscoveryPageSize = 8

type nativeMRCandidates struct {
	session *gocql.Session
	table   string
}

func newNativeMRCandidates(session *gocql.Session, keyspace string) *nativeMRCandidates {
	return &nativeMRCandidates{session: session, table: qualifiedTable(keyspace, nativeMRCandidateTable)}
}

func nativeMRCandidateBucket(runID string) int {
	return int(sha256.Sum256([]byte(runID))[0]) % nativeMRDiscoveryBuckets
}

func validNativeMRCandidate(run NativeMRRun) bool {
	intent := issuestore.DispatchIntent{IssueID: run.IssueID, Key: run.DispatchKey}
	id, err := runIDForCommand(run.ProjectID, intent.RunDispatchKey())
	return err == nil && id == run.RunID && validProjectID(run.IssueID) && validIssueReservationKey(run.DispatchKey)
}

func candidateNativeMRRun(receipt scyllaIssueDispatchReceipt, run domain.Run) (NativeMRRun, bool, error) {
	var zero NativeMRRun
	if receipt.State == issueDispatchDenied || receipt.ImportedGeneration != nil || receipt.Calendar != nil ||
		receipt.Task.TriggerOrigin != "manual" {
		return zero, false, nil
	}
	if !receipt.matchesRun(run) {
		return zero, false, errNativeMRUnavailable
	}
	if _, ok := directNativeMRCheckout(run); !ok || !slices.ContainsFunc(run.WorkflowSnapshot.Nodes, func(node domain.WorkflowNode) bool {
		return node.Type == "approval"
	}) {
		return zero, false, nil
	}
	for _, node := range run.WorkflowSnapshot.Nodes {
		if node.ID != "mr" {
			continue
		}
		for _, output := range node.ArtifactOutputs {
			if output.Name == "mr-body" {
				candidate := NativeMRRun{ProjectID: receipt.Intent.ProjectID, IssueID: receipt.Intent.IssueID, RunID: receipt.Task.RunID,
					DispatchKey: receipt.Intent.Key}
				if !validNativeMRCandidate(candidate) {
					return zero, false, errNativeMRUnavailable
				}
				return candidate, true, nil
			}
		}
	}
	return zero, false, nil
}

func (r *IssuesRepo) stageNativeMRDispatch(ctx context.Context, receipt scyllaIssueDispatchReceipt) error {
	if r.nativeMRCandidates == nil {
		return nil
	}
	if receipt.ImportedGeneration != nil || receipt.Task.TriggerOrigin != "manual" {
		return nil
	}
	draft, err := receipt.draftRun()
	if err != nil {
		return errors.Join(errNativeMRUnavailable, err)
	}
	run, found, err := candidateNativeMRRun(receipt, draft)
	if err != nil || !found {
		return err
	}
	return r.nativeMRCandidates.stage(ctx, run)
}

func (r *nativeMRCandidates) stage(ctx context.Context, run NativeMRRun) error {
	if !validNativeMRCandidate(run) {
		return errNativeMRUnavailable
	}
	query := "INSERT INTO " + r.table + " (bucket,run_id,project_id,issue_id,request_key) VALUES (?,?,?,?,?) IF NOT EXISTS"
	applied, err := assignmentCAS(r.session, ctx, query, nativeMRCandidateBucket(run.RunID), run.RunID, run.ProjectID, run.IssueID, run.DispatchKey)
	if err == nil && applied {
		return nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if readErr := r.require(proof, run); readErr != nil {
		return errors.Join(errNativeMRUnavailable, err, readErr)
	}
	return nil
}

func (r *nativeMRCandidates) require(ctx context.Context, run NativeMRRun) error {
	observed, err := r.lookup(ctx, run.RunID)
	if err != nil || observed != run {
		return errors.Join(errNativeMRUnavailable, err)
	}
	return nil
}

func (r *nativeMRCandidates) lookup(ctx context.Context, runID string) (NativeMRRun, error) {
	var observed NativeMRRun
	query := "SELECT run_id,project_id,issue_id,request_key FROM " + r.table + " WHERE bucket=? AND run_id=?"
	err := assignmentRead(r.session, ctx, query, nativeMRCandidateBucket(runID), runID).
		Scan(&observed.RunID, &observed.ProjectID, &observed.IssueID, &observed.DispatchKey)
	if err != nil || observed.RunID != runID || !validNativeMRCandidate(observed) {
		return NativeMRRun{}, errors.Join(errNativeMRUnavailable, err)
	}
	return observed, nil
}

// NativeMRDiscoveryCursor is only a bounded scan position. The candidate and
// its confirmed observations remain durable when workers restart or overlap.
type NativeMRDiscoveryCursor struct {
	bucket int
	after  string
}

func (r *nativeMRCandidates) page(ctx context.Context, cursor *NativeMRDiscoveryCursor) ([]NativeMRRun, error) {
	query := "SELECT run_id,project_id,issue_id,request_key FROM " + r.table + " WHERE bucket=?"
	args := []any{cursor.bucket}
	if cursor.after != "" {
		query += " AND run_id>?"
		args = append(args, cursor.after)
	}
	rows := r.session.QueryWithContext(ctx, query+" LIMIT ?", append(args, nativeMRDiscoveryPageSize)...).
		Consistency(gocql.LocalQuorum).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).Iter()
	page := make([]NativeMRRun, 0, nativeMRDiscoveryPageSize)
	var run NativeMRRun
	after := cursor.after
	for rows.Scan(&run.RunID, &run.ProjectID, &run.IssueID, &run.DispatchKey) {
		if run.RunID <= after {
			return nil, errors.Join(errNativeMRUnavailable, rows.Close())
		}
		if !validNativeMRCandidate(run) || nativeMRCandidateBucket(run.RunID) != cursor.bucket {
			// Invalid candidates cannot authorize requests. Resume past this
			// clustering position so one corrupt hint cannot starve peers.
			cursor.after = run.RunID
			return page, errors.Join(errNativeMRUnavailable, rows.Close())
		}
		page = append(page, run)
		after = run.RunID
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	cursor.after = after
	if len(page) < nativeMRDiscoveryPageSize {
		cursor.bucket = (cursor.bucket + 1) % nativeMRDiscoveryBuckets
		cursor.after = ""
	}
	return page, nil
}

// NextNativeMRPolls treats the durable queue as discovery only. Each poll is
// re-derived from the current authorized authorities with its exact prior
// observation. No result from this scan authorizes an aggregate MR count.
func (r *NativeMRObservationsRepo) NextNativeMRPolls(ctx context.Context, cursor *NativeMRDiscoveryCursor,
	staleBefore time.Time,
) ([]NativeMRPoll, error) {
	return r.nextNativeMRPolls(ctx, cursor, staleBefore, nil)
}

func (r *NativeMRObservationsRepo) nextNativeMRPolls(ctx context.Context, cursor *NativeMRDiscoveryCursor,
	staleBefore time.Time, current func(context.Context, NativeMRPoll) bool,
) ([]NativeMRPoll, error) {
	if r.native.issues.nativeMRCandidates == nil || cursor == nil {
		return nil, errNativeMRUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	out := make([]NativeMRPoll, 0, nativeMRDiscoveryPageSize)
	for range 4 {
		page, unavailable := r.native.issues.nativeMRCandidates.page(ctx, cursor)
		if len(page) == 0 {
			if unavailable != nil {
				return nil, unavailable
			}
			continue
		}
		for _, run := range page {
			address, err := commandAddress(run.RunID)
			if err != nil {
				return nil, errNativeMRUnavailable
			}
			head, err := r.native.runs.readCommandView(ctx, address, false)
			if errors.Is(err, runstore.ErrRunDispatchNotFound) || errors.Is(err, runstore.ErrRunDispatchDeleted) {
				continue // staged before publication or already removed
			}
			if err != nil {
				unavailable = errNativeMRUnavailable
				continue
			}
			if head.state != commandActive || head.run.Status != "succeeded" || !fixedRunDrained(head) {
				continue
			}
			poll, err := r.PrepareNativeMRPoll(ctx, run)
			if err != nil {
				unavailable = errors.Join(unavailable, errNativeMRUnavailable, err)
				continue
			}
			row := poll.Claim().Row
			if poll.previous.receipt.Binding == poll.binding &&
				(row.State == "merged" || row.State == "closed" || !row.CheckedAt.Before(staleBefore)) &&
				(current == nil || current(ctx, poll)) {
				continue
			}
			out = append(out, poll)
		}
		return out, unavailable
	}
	return out, nil
}

// NativeMRDiscoveryAvailable reports the audited candidate catalog capability.
func (r *IssuesRepo) NativeMRDiscoveryAvailable() bool {
	return r != nil && r.nativeMRCandidates != nil
}
