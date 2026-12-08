// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type checkpointResult struct {
	lease     *storage.TaskLease
	detail    storage.RuntimeTask
	scoped    bool
	detailErr error
}

func (p *taskStore) saveCheckpointTransaction(ctx context.Context, in storage.ActiveTaskLease, payload []byte, readDetail bool) (checkpointResult, error) {
	return withTaskActorBatch(ctx, p.pool, in.ProjectKey, credentialDigest(in.Credential),
		func(tx pgx.Tx, agent string, expiry time.Time, _ string) (checkpointResult, error) {
			return runCheckpointBatch(ctx, tx, in, agent, expiry, payload, readDetail)
		})
}

func commitCheckpointBatch(ctx context.Context, tx pgx.Tx, in storage.ActiveTaskLease, agent string, expiry time.Time, payload []byte) (*storage.TaskLease, error) {
	result, err := runCheckpointBatch(ctx, tx, in, agent, expiry, payload, false)
	return result.lease, err
}

func runCheckpointBatch(ctx context.Context, tx pgx.Tx, in storage.ActiveTaskLease, agent string, expiry time.Time, payload []byte, readDetail bool) (checkpointResult, error) {
	// Authorization has been checked. The lock, a fresh mutation statement and
	// COMMIT are sent together. All effects are derived from the renewed row,
	// so a missing project, expired credential or stale lease writes nothing.
	var batch pgx.Batch
	batch.Queue(projectRowWriteLockSQL, in.Tenant, in.Project)
	batch.Queue(saveActiveCheckpointSQL, in.Tenant, in.Project, in.TaskID, agent, credentialDigest(in.ClaimToken),
		in.LeaseGeneration, expiry, storage.DefaultTaskLease.Milliseconds(), payload)
	batch.Queue("commit")
	if readDetail {
		// Read in a separate snapshot, after COMMIT has released the project
		// write lock. Recheck read permission with the current credential.
		batch.Queue(readRuntimeTaskDetailWithAuthoritySQL, in.Tenant, in.Project, in.TaskID, 100,
			credentialDigest(in.Credential), storage.CredentialRequestChannel(ctx))
	}

	results := tx.SendBatch(ctx, &batch)
	defer results.Close()
	// Read each statement result even for logical rejection so the already
	// dispatched commit is drained before the connection can be reused.
	var project string
	lockErr := results.QueryRow().Scan(&project)
	var credentialActive bool
	lease, writeErr := scanIssuedLease(results.QueryRow(), in.TaskID, in.ClaimToken, &credentialActive)
	var finishErr error
	if readDetail {
		tag, commitErr := results.Exec()
		finishErr = checkTaskBatchCommit(tag, commitErr, lockErr, writeErr)
	} else {
		finishErr = finishTaskCommitBatch(results, lockErr, writeErr)
	}
	if finishErr != nil {
		return checkpointResult{}, finishErr
	}
	if errors.Is(lockErr, pgx.ErrNoRows) {
		return checkpointResult{}, claimFault("NOT_FOUND", "Project not found.")
	}
	if lockErr != nil || writeErr != nil {
		return checkpointResult{}, errUnknownTaskCommit
	}
	if !credentialActive {
		return checkpointResult{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if err := checkActiveLease(lease.AgentID != ""); err != nil {
		return checkpointResult{}, err
	}
	if !readDetail {
		return checkpointResult{lease: lease}, nil
	}

	read := storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	detail, scoped, detailErr := scanRuntimeTaskDetailWithAuthority(read, in.TaskAccess, results.QueryRow())
	if err := results.Close(); detailErr == nil && err != nil {
		detailErr = err
	}
	// Only errors from the write can retry that transaction. A read error
	// after an acknowledged COMMIT must never write another checkpoint.
	return checkpointResult{lease: lease, detail: detail, scoped: scoped, detailErr: detailErr}, nil
}
