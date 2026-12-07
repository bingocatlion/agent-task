// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// PrepareResume issues a ticket without a retry identifier.
func (p *taskStore) PrepareResume(ctx context.Context, in storage.TaskAccess, generation int64) (storage.TaskRecoveryTicket, error) {
	return p.PrepareResumeWithReceipt(ctx, storage.TaskRecoveryPreparation{TaskAccess: in, LeaseGeneration: generation})
}

// PrepareResumeWithReceipt resolves an unknown issuance against the current lease.
func (p *taskStore) PrepareResumeWithReceipt(ctx context.Context, in storage.TaskRecoveryPreparation) (storage.TaskRecoveryTicket, error) {
	return p.prepareResumeOn(ctx, p.pool, in)
}

func (p *taskStore) prepareResumeOn(ctx context.Context, writer transactionStarter, in storage.TaskRecoveryPreparation) (storage.TaskRecoveryTicket, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	if in.LeaseGeneration <= 0 {
		return storage.TaskRecoveryTicket{}, claimFault("VALIDATION", "The current lease generation is required.")
	}
	digest := credentialDigest(in.Credential)
	apply := func(tx pgx.Tx, readbackOnly bool) (storage.TaskRecoveryTicket, error) {
		agent, now, err := lockResumeActor(ctx, tx, in.ProjectKey, digest, readbackOnly)
		if err != nil {
			return storage.TaskRecoveryTicket{}, err
		}
		return in.Record(ctx, commandReceipts{tx: tx, tenant: in.Tenant}, agent, digest, storage.ClaimReceiptKey(in.Credential),
			func(prior storage.TaskRecoveryTicket) (bool, error) {
				var active bool
				err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.task_lease_recoveries r JOIN mantis.tasks t
					ON t.tenant_id=r.tenant_id AND t.project_id=r.project_id AND t.id=r.task_id
					WHERE r.tenant_id=$1 AND r.project_id=$2 AND r.task_id=$3 AND t.holder_id=$4 AND t.status='doing'
					AND t.lease_until>$5 AND r.expires_at>$5 AND r.recovery_digest=$6 AND r.lease_generation=$7
					AND t.lease_generation=$7 AND NOT r.consumed AND NOT r.source_revoked
					AND (r.source_agent_id IS NULL OR r.source_agent_id=$4) AND `+noOccupation+`)`,
					in.Tenant, in.Project, in.TaskID, agent, now, credentialDigest(prior.Token), in.LeaseGeneration).Scan(&active)
				return active, err
			}, func() (storage.TaskRecoveryTicket, error) {
				if readbackOnly {
					return storage.TaskRecoveryTicket{}, errUnknownTaskCommit
				}
				return issueRecoveryTicket(ctx, tx, in, agent, now)
			})
	}
	var ticket storage.TaskRecoveryTicket
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		ticket, err = apply(tx, false)
		return err
	})
	if err != nil && (in.RequestID == "" || !errors.Is(err, errUnknownTaskCommit)) {
		return storage.TaskRecoveryTicket{}, err
	}
	return recoverTaskCommandReceipt(ctx, p.pool, in.RequestID, ticket, err, func(tx pgx.Tx) (storage.TaskRecoveryTicket, error) {
		return apply(tx, true)
	})
}

// issueRecoveryTicket replaces the active digest and records the issuance in the project timeline.
func issueRecoveryTicket(ctx context.Context, tx pgx.Tx, in storage.TaskRecoveryPreparation, agent string, now time.Time) (storage.TaskRecoveryTicket, error) {
	var until time.Time
	err := tx.QueryRow(ctx, `SELECT lease_until FROM mantis.tasks t WHERE tenant_id=$1 AND project_id=$2
		AND id=$3 AND status='doing' AND holder_id=$4 AND lease_generation=$5 AND lease_until>$6 AND `+noOccupation,
		in.Tenant, in.Project, in.TaskID, agent, in.LeaseGeneration, now).Scan(&until)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.TaskRecoveryTicket{}, claimFault("LEASE_LOST", "This Agent no longer holds the inspected lease.")
	}
	if err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	expires := now.Add(storage.TaskRecoveryLifetime)
	if until.Before(expires) {
		expires = until.UTC()
	}
	ticket := storage.TaskRecoveryTicket{Token: generateTaskToken(storage.TaskRecoveryPrefix), ExpiresAt: expires}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.task_lease_recoveries
		(tenant_id,project_id,task_id,lease_generation,recovery_digest,expires_at)
		VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(tenant_id,project_id,task_id) DO UPDATE SET
		lease_generation=excluded.lease_generation,recovery_digest=excluded.recovery_digest,
		expires_at=excluded.expires_at,consumed=false,
		source_agent_id=NULL,source_grant_epoch=NULL,source_result=NULL,source_revoked=false`, in.Tenant, in.Project, in.TaskID,
		in.LeaseGeneration, credentialDigest(ticket.Token), ticket.ExpiresAt)
	if err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	if in.RequestID != "" {
		if _, err := appendTaskEvent(ctx, tx, in.ProjectKey, in.TaskID, agent, storage.TaskRecoveryPreparedEvent, "doing", now); err != nil {
			return storage.TaskRecoveryTicket{}, err
		}
	}
	return ticket, nil
}

func (p *taskStore) Resume(ctx context.Context, in storage.TaskAccess, token string) (*storage.TaskLease, error) {
	return p.resumeOn(ctx, p.pool, in, token)
}

func (p *taskStore) resumeOn(ctx context.Context, writer transactionStarter, in storage.TaskAccess, token string) (*storage.TaskLease, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	if err := validateTaskAccess(in); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(token, storage.TaskRecoveryPrefix) || len(token) < 32 || len(token) > 512 || strings.ContainsAny(token, " \r\n\t") {
		return nil, claimFault("VALIDATION", "A valid recovery credential is required.")
	}
	apply := func(tx pgx.Tx, readbackOnly bool) (*storage.TaskLease, error) {
		agent, now, err := lockResumeActor(ctx, tx, in.ProjectKey, credentialDigest(in.Credential), readbackOnly)
		if err != nil {
			return nil, err
		}
		replacement := storage.ResumeTaskToken(token)
		return resumeTaskInTx(ctx, tx, in, agent, token, replacement, now, readbackOnly)
	}
	var lease *storage.TaskLease
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		lease, err = apply(tx, false)
		return err
	})
	lease, err = recoverTaskCommandReceipt(ctx, p.pool, "resume", lease, err, func(tx pgx.Tx) (*storage.TaskLease, error) {
		return apply(tx, true)
	})
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && fault.Code == "COMMIT_UNKNOWN" {
		return nil, claimFault("COMMIT_UNKNOWN", "Replay the same recovery ticket to reconcile the result.")
	}
	if err != nil {
		return nil, err
	}
	return lease, nil
}

func lockResumeActor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, digest string, readbackOnly bool) (string, time.Time, error) {
	if !readbackOnly {
		agent, _, now, err := lockAuthorizedTaskProject(ctx, tx, key, digest)
		return agent, now, err
	}
	agent, expiry, err := lockClaimActor(ctx, tx, key, digest)
	if err != nil {
		return "", time.Time{}, err
	}
	now, err := taskReadbackTime(ctx, tx, expiry)
	return agent, now, err
}

// resumeTaskInTx advances a live lease or returns the authenticated recovery receipt.
func resumeTaskInTx(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, agent, ticket, replacement string, now time.Time, readbackOnly bool) (*storage.TaskLease, error) {
	var issued, current int64
	var consumed, imported bool
	var currentDigest string
	var saved []byte
	err := tx.QueryRow(ctx, `SELECT r.lease_generation,r.consumed,t.lease_generation,t.claim_digest,r.source_agent_id IS NOT NULL,r.source_result
		FROM mantis.task_lease_recoveries r JOIN mantis.tasks t
		ON t.tenant_id=r.tenant_id AND t.project_id=r.project_id AND t.id=r.task_id
		WHERE r.tenant_id=$1 AND r.project_id=$2 AND r.task_id=$3 AND t.status='doing' AND t.holder_id=$4
			AND t.lease_until>$5 AND r.expires_at>$5 AND r.recovery_digest=$6
			AND NOT r.source_revoked AND (r.source_agent_id IS NULL OR r.source_agent_id=$4) AND `+noOccupation,
		in.Tenant, in.Project, in.TaskID, agent, now, credentialDigest(ticket)).Scan(&issued, &consumed, &current, &currentDigest, &imported, &saved)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, claimFault("LEASE_LOST", "The recovery credential is invalid, expired, or no longer current.")
	}
	if err != nil {
		return nil, err
	}
	digest := credentialDigest(replacement)
	if consumed && issued < math.MaxInt64 && current == issued+1 && currentDigest == digest {
		if imported {
			return replayImportedRecovery(in.TaskID, agent, current, replacement, saved)
		}
		return readIssuedLease(ctx, tx, in, replacement)
	}
	if consumed || current != issued || current == math.MaxInt64 {
		return nil, claimFault("LEASE_LOST", "The recovered lease has changed.")
	}
	if readbackOnly {
		return nil, errUnknownTaskCommit
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.tasks SET claim_digest=$4,lease_generation=lease_generation+1,version=version+1,
		lease_until=GREATEST(lease_until,$5) WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
		in.Tenant, in.Project, in.TaskID, digest, now.Add(storage.DefaultTaskLease)); err != nil {
		return nil, err
	}
	if err := updateAgentPresence(ctx, tx, in.Tenant, agent, "", "", now); err != nil {
		return nil, err
	}
	if _, err := appendTaskEvent(ctx, tx, in.ProjectKey, in.TaskID, agent, "task_resumed", "doing", now); err != nil {
		return nil, err
	}
	lease, err := readIssuedLease(ctx, tx, in, replacement)
	if err != nil {
		return nil, err
	}
	if imported {
		saved, err = marshalImportedRecovery(ctx, tx, in, lease)
		if err != nil {
			return nil, err
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.task_lease_recoveries SET consumed=true,source_result=$4 WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3`,
		in.Tenant, in.Project, in.TaskID, saved); err != nil {
		return nil, err
	}
	return lease, nil
}

// replayImportedRecovery restores the original result only for the still-current derived claim.
func replayImportedRecovery(task, agent string, generation int64, replacement string, saved []byte) (*storage.TaskLease, error) {
	var lease storage.TaskLease
	if err := json.Unmarshal(saved, &lease); err != nil || lease.TaskID != task || lease.AgentID != agent ||
		lease.LeaseGeneration != generation || lease.Token != "" || lease.Version < 1 || lease.LeaseUntil.IsZero() {
		return nil, errors.New("invalid archived recovery result")
	}
	lease.Token = replacement
	return &lease, nil
}

// marshalImportedRecovery preserves the exact first target result without recording its derived bearer.
func marshalImportedRecovery(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, lease *storage.TaskLease) ([]byte, error) {
	if lease.Checkpoint != nil {
		if err := tx.QueryRow(ctx, `SELECT version FROM mantis.task_checkpoint_versions
			WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 ORDER BY version DESC LIMIT 1`,
			in.Tenant, in.Project, in.TaskID).Scan(&lease.Checkpoint.Version); err != nil {
			return nil, err
		}
	}
	public := *lease
	public.Token = ""
	return json.Marshal(public)
}
