// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

func (r *IssuesRepo) readIssueDeletion(ctx context.Context, row scyllaIssueRecord) (issueDeletionCommand, error) {
	var payload []byte
	var op gocql.UUID
	query := "SELECT payload,operation_id FROM " + r.authority + " WHERE issue_id=? AND kind=? AND entry_id=''"
	err := r.query(ctx, query, row.id, issueDeletionKind).Consistency(gocql.LocalSerial).Scan(&payload, &op)
	if errors.Is(err, gocql.ErrNotFound) {
		return issueDeletionCommand{}, issuestore.ErrIssueEditStale
	}
	if err != nil {
		return issueDeletionCommand{}, err
	}
	var command issueDeletionCommand
	if op == (gocql.UUID{}) || len(payload) > 4096 || json.Unmarshal(payload, &command) != nil || !command.valid() ||
		command.IssueID != row.id || command.ProjectID != row.project {
		return issueDeletionCommand{}, issuestore.ErrIssueDeletionUnverified
	}
	if command.State != row.deletionState {
		return issueDeletionCommand{}, issuestore.ErrIssueEditStale
	}
	command.writeOp = op
	return command, nil
}

func (r *IssuesRepo) writeIssueDeletion(ctx context.Context, row scyllaIssueRecord, command issueDeletionCommand, abort bool) (bool, error) {
	if !command.valid() || row.revision == math.MaxInt64 || command.ProjectID != row.project || command.IssueID != row.id ||
		abort && (row.deletionState != issueDeletionAuditing || command.State != issueDeletionAuditing) {
		return false, issuestore.ErrIssueDeletionUnverified
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	batch := r.issueExecutionBatch(ctx)
	state := command.State
	if abort {
		state = ""
	}
	fields := "revision=?,operation_id=?,deletion_state=?"
	if state == issueDeletionRetiring || state == issueDeletionComplete {
		fields += ",images=null"
	}
	if state == issueDeletionComplete {
		fields += ",payload=null"
	}
	batch.Query("UPDATE "+r.authority+" SET "+fields+" WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
		row.revision+1, op, state, row.id, row.revision, row.project)
	if abort {
		batch.Query("DELETE FROM "+r.authority+" WHERE issue_id=? AND kind=? AND entry_id='' IF operation_id=?",
			row.id, issueDeletionKind, command.writeOp)
	} else {
		payload, err := json.Marshal(command)
		if err != nil {
			return false, err
		}
		if row.deletionState == "" {
			r.insertIssueDispatchRow(batch, row, issueDeletionKind, "", op, payload)
		} else {
			batch.Query("UPDATE "+r.authority+" SET payload=?,operation_id=? WHERE issue_id=? AND kind=? AND entry_id='' IF operation_id=?",
				payload, op, row.id, issueDeletionKind, command.writeOp)
		}
	}
	applied, err := r.applyIssueDispatchBatch(batch)
	if err == nil {
		return applied, nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	current, found, readErr := r.issueRecord(proof, row.id, 0)
	if readErr == nil && found && current.operation == op && current.revision == row.revision+1 && current.deletionState == state {
		return true, nil
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, err, readErr)
}

func (r *IssuesRepo) nextIssueDeletionLink(ctx context.Context, row scyllaIssueRecord, after string) (issueExecutionLink, bool, error) {
	var id string
	var raw []byte
	query := "SELECT entry_id,payload FROM " + r.authority + " WHERE issue_id=? AND kind=? AND entry_id>? LIMIT 1"
	err := r.query(ctx, query, row.id, issueExecutionHistoryKind, after).Consistency(gocql.LocalQuorum).Scan(&id, &raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return issueExecutionLink{}, false, nil
	}
	if err != nil {
		return issueExecutionLink{}, false, err
	}
	link, err := decodeIssueExecutionLink(row.id, raw)
	if err != nil || link.RunID != id || link.ProjectID != row.project {
		return issueExecutionLink{}, false, issuestore.ErrIssueDeletionUnverified
	}
	return link, true, nil
}

func (r *issueExecutionDeletion) advanceIssueDeletion(ctx context.Context, row scyllaIssueRecord, command issueDeletionCommand,
	actor issuestore.ClosureActor, before issueClosureGrant,
) (issuestore.DeletionStep, error) {
	var zero issuestore.DeletionStep
	if row.executionLinks != command.History || row.executionPending != 0 || row.dispatchKey != "" {
		return zero, issuestore.ErrIssueDeletionUnverified
	}
	if command.State == issueDeletionRetiring {
		if err := r.confirmDeletionGrant(ctx, row, actor, before); err != nil {
			return zero, err
		}
		return r.retireIssueDeletion(ctx, row, command)
	}
	link, found, err := r.closure.issues.nextIssueDeletionLink(ctx, row, command.After)
	if err == nil && found != (command.Count < command.History) {
		err = issuestore.ErrIssueDeletionUnverified
	}
	var run runCommand
	if err == nil && found {
		run, err = r.verifyIssueDeletionRun(ctx, link)
	}
	if err != nil {
		if command.State == issueDeletionAuditing && (errors.Is(err, issuestore.ErrIssueDeletionUnverified) || errors.Is(err, issuestore.ErrIssueBusy)) {
			if grantErr := r.confirmDeletionGrant(ctx, row, actor, before); grantErr != nil {
				return zero, grantErr
			}
			if aborted, abortErr := r.closure.issues.writeIssueDeletion(ctx, row, command, true); abortErr != nil || !aborted {
				return zero, errors.Join(issuestore.ErrIssueEditStale, abortErr)
			}
		}
		return zero, err
	}
	if err := r.confirmDeletionGrant(ctx, row, actor, before); err != nil {
		return zero, err
	}
	if found {
		if command.State == issueDeletionApplying {
			applied, err := r.admission.runs.tombstoneIssueRun(ctx, command, run)
			if err != nil || !applied {
				return zero, err
			}
		}
		command.After, command.Count = link.RunID, command.Count+1
	} else if command.State == issueDeletionAuditing {
		command.State, command.After, command.Count = issueDeletionApplying, "", 0
	} else if err := command.retireIssueContent(row); err != nil {
		return zero, err
	}
	_, err = r.closure.issues.writeIssueDeletion(ctx, row, command, false)
	return zero, err
}

func (r *issueExecutionDeletion) retireIssueDeletion(ctx context.Context, row scyllaIssueRecord, command issueDeletionCommand) (issuestore.DeletionStep, error) {
	issues := r.closure.issues
	if len(row.images) != 0 || command.State != issueDeletionRetiring {
		return issuestore.DeletionStep{}, issuestore.ErrIssueDeletionUnverified
	}
	if command.Snapshot != (gocql.UUID{}) {
		query := "DELETE FROM " + issues.imageChunks + " WHERE snapshot_id=?"
		if err := issues.query(ctx, query, command.Snapshot).Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Idempotent(true).Exec(); err != nil {
			return issuestore.DeletionStep{}, err
		}
	}
	// The head is already fenced. New comments cannot enter this prefix and
	// retries can remove these rows without touching execution history.
	query := "DELETE FROM " + issues.authority + " WHERE issue_id=? AND kind=1"
	if err := issues.query(ctx, query, row.id).Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Idempotent(true).Exec(); err != nil {
		return issuestore.DeletionStep{}, err
	}
	command.State, command.FinishedMS, command.Snapshot = issueDeletionComplete, row.now.UnixMilli(), gocql.UUID{}
	applied, err := issues.writeIssueDeletion(ctx, row, command, false)
	return issuestore.DeletionStep{Done: applied}, err
}
