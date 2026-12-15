// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

func (db catalogDB) populateIssueDispatchLanes(ctx context.Context) error {
	issues := IssuesRepo{session: db.session, authority: qualifiedTable(db.keyspace, issueContentTable)}
	runs := versionedRunsRepo(db.session, db.keyspace, catalogIssueExecutionVersion)
	group, scanCtx := errgroup.WithContext(ctx)
	group.SetLimit(runReadParallelism)
	query := "SELECT DISTINCT issue_id FROM " + issues.authority
	rows := issues.query(scanCtx, query).Consistency(gocql.LocalQuorum).PageSize(128).Iter()
	var issueID string
	for scanCtx.Err() == nil && rows.Scan(&issueID) {
		id := issueID
		group.Go(func() error { return issues.backfillIssueDispatchLanes(scanCtx, runs, id) })
	}
	return errors.Join(rows.Close(), group.Wait(), ctx.Err())
}

func (r *IssuesRepo) backfillIssueDispatchLanes(ctx context.Context, runs *RunsRepo, issueID string) error {
	row, found, err := r.issueRecord(ctx, issueID, issueExecution|issueDispatch)
	if err != nil || !found || row.executionLinks == 0 {
		return err
	}
	query := "SELECT entry_id,payload FROM " + r.authority + " WHERE issue_id=? AND kind=?"
	rows := r.query(ctx, query, issueID, issueExecutionHistoryKind).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	var id string
	var payload []byte
	var seen int64
	for rows.Scan(&id, &payload) {
		link, err := decodeIssueExecutionLink(issueID, payload)
		if err != nil || link.ProjectID != row.project || link.RunID != id {
			return errors.Join(errIssueContentInvalid, err, rows.Close())
		}
		address, err := commandAddress(id)
		if err != nil {
			return errors.Join(err, rows.Close())
		}
		command, err := runs.readCommand(ctx, address)
		if err != nil || issueExecutionLinkFor(command) != link || !validProjectID(command.run.WorkflowID) {
			return errors.Join(errIssueContentInvalid, err, rows.Close())
		}
		if err := r.recordHistoricalWorkflowLane(ctx, command.run.WorkflowID, link); err != nil {
			return errors.Join(err, rows.Close())
		}
		seen++
	}
	if seen != row.executionLinks {
		return errors.Join(errIssueContentInvalid, rows.Close())
	}
	return rows.Close()
}

func (r *IssuesRepo) recordHistoricalWorkflowLane(ctx context.Context, workflow string, link issueExecutionLink) error {
	payload, err := json.Marshal(link)
	if err != nil {
		return err
	}
	for range issueMutationAttempts {
		row, found, err := r.issueRecord(ctx, link.IssueID, issueExecution|issueDispatch)
		if err != nil {
			return err
		}
		if !found || row.project != link.ProjectID || row.revision == math.MaxInt64 {
			return errIssueContentInvalid
		}
		lane, found, err := r.readIssueDispatchLane(ctx, link.IssueID, workflow)
		if err != nil {
			return err
		}
		if found {
			if lane.ProjectID != link.ProjectID {
				return errIssueContentInvalid
			}
			return nil
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return err
		}
		batch := r.issueExecutionBatch(ctx)
		batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=? WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
			row.revision+1, op, row.id, row.revision, row.project)
		r.insertIssueDispatchRow(batch, row, issueDispatchLaneKind, workflow, op, payload)
		applied, err := r.applyIssueDispatchBatch(batch)
		if err != nil || applied {
			return err
		}
	}
	return issuestore.ErrIssueEditStale
}
