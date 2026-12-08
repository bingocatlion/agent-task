// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (p *taskStore) saveCheckpointTransaction(ctx context.Context, in storage.ActiveTaskLease, payload []byte) (*storage.TaskLease, error) {
	return withTaskActorBatch(ctx, p.pool, in.ProjectKey, credentialDigest(in.Credential),
		func(tx pgx.Tx, agent string, expiry time.Time, _ string) (*storage.TaskLease, error) {
			return commitCheckpointBatch(ctx, tx, in, agent, expiry, payload)
		})
}

func commitCheckpointBatch(ctx context.Context, tx pgx.Tx, in storage.ActiveTaskLease, agent string, expiry time.Time, payload []byte) (*storage.TaskLease, error) {
	// Authorization has been checked. The lock, a fresh mutation statement and
	// COMMIT are sent together. All effects are derived from the renewed row,
	// so a missing project, expired credential or stale lease writes nothing.
	var batch pgx.Batch
	batch.Queue(projectRowWriteLockSQL, in.Tenant, in.Project)
	batch.Queue(saveActiveCheckpointSQL, in.Tenant, in.Project, in.TaskID, agent, credentialDigest(in.ClaimToken),
		in.LeaseGeneration, expiry, storage.DefaultTaskLease.Milliseconds(), payload)
	batch.Queue("commit")

	results := tx.SendBatch(ctx, &batch)
	// Read each statement result even for logical rejection so the already
	// dispatched commit is drained before the connection can be reused.
	var project string
	lockErr := results.QueryRow().Scan(&project)
	var credentialActive bool
	lease, writeErr := scanIssuedLease(results.QueryRow(), in.TaskID, in.ClaimToken, &credentialActive)
	if err := finishTaskCommitBatch(results, lockErr, writeErr); err != nil {
		return nil, err
	}
	if errors.Is(lockErr, pgx.ErrNoRows) {
		return nil, claimFault("NOT_FOUND", "Project not found.")
	}
	if lockErr != nil || writeErr != nil {
		return nil, errUnknownTaskCommit
	}
	if !credentialActive {
		return nil, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return lease, checkActiveLease(lease.AgentID != "")
}
