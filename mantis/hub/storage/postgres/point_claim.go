// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type lockedPointClaim struct {
	policy  string
	now     time.Time
	receipt *claimReceipt
	lease   *storage.TaskLease
}

const tryKeyedPointClaimSQL = `WITH observed AS MATERIALIZED (
	SELECT deps_unblock_on AS policy,clock_timestamp() AS at FROM mantis.projects WHERE tenant_id=$1 AND id=$2
), claim_receipt_key(tenant_id,project_id,principal_id,kind,request_id) AS (
	VALUES ($1::text,$2::text,$7::text,'claim-task',$8::text)
), prior AS MATERIALIZED (` + claimReceiptSelectSQL + `), claim_window AS MATERIALIZED (
	SELECT policy,at,at+($10::bigint * interval '1 microsecond') AS deadline FROM observed
	WHERE at<$4::timestamptz AND NOT EXISTS (SELECT 1 FROM prior)
), candidate AS MATERIALIZED (` + pointClaimCandidateSQL + `), ` + issuePointClaimSQL + `
SELECT observed.policy,observed.at,prior.fingerprint IS NOT NULL,
	COALESCE(prior.fingerprint,''),COALESCE(prior.credential_fingerprint,''),prior.body,COALESCE(prior.imported,false),
	issued.id IS NOT NULL,COALESCE(issued.holder_id,''),COALESCE(issued.attempt,0),COALESCE(issued.version,0),
	COALESCE(issued.lease_generation,0),COALESCE(issued.lease_until,observed.at),c.author_id,c.saved_at,c.payload
FROM observed LEFT JOIN prior ON true LEFT JOIN issued ON true` + pointClaimCheckpointJoinSQL

// Run separate statements in one batch so receipt and eligibility reads see
// commits that happened while the first statement waited on the project lock.
func lockAndTryKeyedPointClaim(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, agent string,
	expires time.Time,
) (lockedPointClaim, error) {
	var out lockedPointClaim
	token := generateTaskToken("claim_")
	var batch pgx.Batch
	if timing := storage.PostgresClaimTimingFrom(ctx); timing != nil {
		batch.Queue(timedHeartbeatProjectLockSQL, cmd.Tenant, cmd.Project).QueryRow(func(row pgx.Row) error {
			var project string
			var started, acquired time.Time
			err := row.Scan(&project, &started, &acquired)
			if errors.Is(err, pgx.ErrNoRows) {
				return claimFault("NOT_FOUND", "Project not found.")
			}
			if err == nil {
				timing.ProjectLock += max(acquired.Sub(started), 0)
				timing.ObservedProjectLock = true
			}
			return err
		})
	} else {
		batch.Queue(lockTaskProjectSQL, cmd.Tenant, cmd.Project).QueryRow(func(row pgx.Row) error {
			_, _, err := scanLockedTaskProject(row)
			return err
		})
	}
	batch.Queue(tryKeyedPointClaimSQL, cmd.Tenant, cmd.Project, cmd.TaskID, expires, cmd.Change, cmd.Labels, agent, cmd.RequestID,
		credentialDigest(token), storage.DefaultTaskLease.Microseconds()).QueryRow(func(row pgx.Row) error {
		var prior claimReceipt
		var found, issued bool
		lease, err := scanIssuedLease(row, cmd.TaskID, token, &out.policy, &out.now, &found,
			&prior.Fingerprint, &prior.CredentialFingerprint, &prior.Body, &prior.imported, &issued)
		if err != nil {
			return err
		}
		out.now = out.now.UTC()
		if !expires.After(out.now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		if found {
			out.receipt = &prior
		}
		if issued {
			out.lease = lease
		}
		return nil
	})
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return lockedPointClaim{}, err
	}
	return out, nil
}
