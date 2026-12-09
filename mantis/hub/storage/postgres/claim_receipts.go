// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type commandReceipts struct {
	tx     pgx.Tx
	tenant string
}

var _ storage.ReceiptWriter = commandReceipts{}

func (r commandReceipts) Find(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
	var receipt storage.Receipt
	err := r.tx.QueryRow(ctx, `SELECT fingerprint,credential_fingerprint,body FROM mantis.command_receipts
		WHERE tenant_id=$1 AND project_id=$2 AND principal_id=$3 AND kind=$4 AND request_id=$5`,
		r.tenant, key.Project, key.Principal, key.Kind, key.RequestID).
		Scan(&receipt.Fingerprint, &receipt.CredentialFingerprint, &receipt.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return receipt, false, nil
	}
	return receipt, err == nil, err
}

const insertCommandReceiptSQL = `INSERT INTO mantis.command_receipts
		(tenant_id,project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,body)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`

func (r commandReceipts) Save(ctx context.Context, key storage.CommandKey, receipt storage.Receipt) error {
	_, err := r.tx.Exec(ctx, insertCommandReceiptSQL, commandReceiptArgs(r.tenant, key, receipt)...)
	return err
}

func commandReceiptArgs(tenant string, key storage.CommandKey, receipt storage.Receipt) []any {
	return []any{tenant, key.Project, key.Principal, key.Kind, key.RequestID, receipt.Fingerprint, receipt.CredentialFingerprint, receipt.Body}
}

func claimCommandKind(cmd storage.TaskClaimCommand) string {
	if cmd.TaskID != "" {
		return "claim-task"
	}
	return "claim-next"
}

func recoverClaimReceipt(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand) (*storage.TaskLease, error) {
	digest, kind := credentialDigest(cmd.Credential), claimCommandKind(cmd)
	row := tx.QueryRow(ctx, claimActorReceiptSQL, cmd.Tenant, digest, cmd.Project, kind, cmd.RequestID)
	authority, err := scanClaimReceiptAuthority(ctx, cmd.Project, row)
	if err != nil {
		return nil, err
	}
	if authority.receipt == nil {
		return nil, errUnknownTaskCommit
	}
	key := storage.CommandKey{Project: cmd.Project, Principal: authority.agent, Kind: kind, RequestID: cmd.RequestID}
	query, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	return replayClaimReceipt(ctx, tx, cmd, key, digest, credentialDigest(string(query)), authority.now, *authority.receipt)
}

const claimActorReceiptSQL = `WITH actor AS MATERIALIZED (` + claimActorSQL + `),
	claim_receipt_key(tenant_id,project_id,principal_id,kind,request_id) AS (
		SELECT $1::text,$3::text,id,$4::text,$5::text FROM actor
	), prior AS MATERIALIZED (` + claimReceiptSelectSQL + `)
	SELECT actor.*,clock_timestamp(),prior.fingerprint IS NOT NULL,COALESCE(prior.fingerprint,''),
		COALESCE(prior.credential_fingerprint,''),prior.body,COALESCE(prior.imported,false)
	FROM actor LEFT JOIN prior ON true`

type claimReceiptAuthority struct {
	agent       string
	expiry, now time.Time
	receipt     *claimReceipt
}

func scanClaimReceiptAuthority(ctx context.Context, project string, row pgx.Row) (claimReceiptAuthority, error) {
	var authority claimReceiptAuthority
	var found bool
	var prior claimReceipt
	var err error
	authority.agent, authority.expiry, _, err = scanClaimActor(ctx, project, row, &authority.now, &found,
		&prior.Fingerprint, &prior.CredentialFingerprint, &prior.Body, &prior.imported)
	if err != nil {
		return claimReceiptAuthority{}, err
	}
	if !authority.expiry.After(authority.now) {
		return claimReceiptAuthority{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if found {
		authority.receipt = &prior
	}
	return authority, nil
}

// Check for committed evidence in the authorization round trip. A miss still
// takes the project lock and rechecks in a fresh statement before issuing work.
func (p *taskStore) runKeyedClaim(ctx context.Context, cmd storage.TaskClaimCommand, wrapTx func(pgx.Tx) pgx.Tx) (*storage.TaskLease, error) {
	digest := credentialDigest(cmd.Credential)
	kind := claimCommandKind(cmd)
	var authorized claimReceiptAuthority
	var authority pgx.Batch
	authority.BeginTx(pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	authority.Queue(claimActorReceiptSQL, cmd.Tenant, digest, cmd.Project, kind, cmd.RequestID).QueryRow(func(row pgx.Row) error {
		var err error
		authorized, err = scanClaimReceiptAuthority(ctx, cmd.Project, row)
		return err
	})

	return withTaskBatchStart(ctx, p.pool, &authority, func(tx pgx.Tx) (*storage.TaskLease, error) {
		if wrapTx != nil {
			tx = wrapTx(tx)
		}
		query, err := json.Marshal(cmd)
		if err != nil {
			return nil, err
		}
		key := storage.CommandKey{Project: cmd.Project, Principal: authorized.agent, Kind: kind, RequestID: cmd.RequestID}
		fingerprint := credentialDigest(string(query))
		var receipt pgx.Batch
		var lease *storage.TaskLease
		timing := storage.PostgresClaimTimingFrom(ctx)
		var started time.Time
		if timing != nil {
			started = time.Now()
		}
		if authorized.receipt != nil {
			lease, err = replayClaimReceipt(ctx, tx, cmd, key, digest, fingerprint, authorized.now, *authorized.receipt)
		} else {
			lease, err = resolveClaimReceipt(ctx, tx, cmd, key, digest, fingerprint, authorized.expiry, false, false, &receipt)
		}
		if timing != nil {
			timing.Mutation += time.Since(started)
			started = time.Now()
		}
		if err != nil {
			return nil, taskStatementError(err)
		}
		err = commitTaskReceipt(ctx, tx, &receipt)
		if timing != nil {
			timing.ReceiptCommit += time.Since(started)
		}
		if err != nil {
			return nil, err
		}
		return lease, nil
	})
}

func resolveClaimReceipt(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, key storage.CommandKey,
	digest, fingerprint string, expires time.Time, requireImported, readbackOnly bool, receiptBatch *pgx.Batch) (*storage.TaskLease, error) {
	point := cmd.TaskID != "" && !requireImported && !readbackOnly
	var current lockedPointClaim
	var err error
	switch {
	case readbackOnly:
		current.now, current.receipt, err = readClaimReceiptSnapshot(ctx, tx, cmd.ProjectKey, key, expires)
	case point:
		current, err = lockAndTryKeyedPointClaim(ctx, tx, cmd, key.Principal, expires)
	default:
		current.policy, current.now, current.receipt, err = lockTaskProjectAndClaimReceipt(ctx, tx, cmd.ProjectKey, key, expires)
	}
	if err != nil {
		return nil, err
	}
	prior := current.receipt
	if requireImported && (prior == nil || !prior.imported) {
		return nil, errors.New("the imported handoff is missing its sealed continuation receipt")
	}
	if prior != nil {
		return replayClaimReceipt(ctx, tx, cmd, key, digest, fingerprint, current.now, *prior)
	}
	if readbackOnly {
		return nil, errUnknownTaskCommit
	}
	aead, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(cmd.Credential))
	if err != nil {
		return nil, err
	}
	associated := storage.ClaimReceiptCoordinates(cmd.Tenant, key)
	lease := current.lease
	if !point {
		lease, err = selectClaim(ctx, tx, cmd, key.Principal, current.policy, current.now)
	} else if lease == nil {
		lease, err = reapAndClaimPointTask(ctx, tx, cmd, key.Principal, current.policy, current.now)
	}
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(lease)
	if err != nil {
		return nil, err
	}
	receipt := storage.Receipt{Fingerprint: fingerprint, CredentialFingerprint: digest,
		Body: aead.Seal(nil, nil, raw, associated)}
	if receiptBatch != nil {
		// A top-level claim has no further writes. A failed receipt insert
		// aborts the transaction before the queued COMMIT executes.
		receiptBatch.Queue(insertCommandReceiptSQL, commandReceiptArgs(cmd.Tenant, key, receipt)...)
		return lease, nil
	}
	writer := commandReceipts{tx: tx, tenant: cmd.Tenant}
	return lease, writer.Save(ctx, key, receipt)
}

func replayClaimReceipt(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, key storage.CommandKey,
	digest, fingerprint string, now time.Time, prior claimReceipt,
) (*storage.TaskLease, error) {
	if prior.imported {
		return nil, archivedClaimOutcome(cmd, key, digest, prior.Receipt)
	}
	if prior.Fingerprint != fingerprint {
		return nil, claimFault("CONFLICT", "Request ID was used for a different claim.")
	}
	if prior.CredentialFingerprint != digest {
		return nil, claimFault("LEASE_LOST", "The credential used for this claim is no longer active.")
	}
	aead, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(cmd.Credential))
	if err != nil {
		return nil, err
	}
	raw, err := aead.Open(nil, nil, prior.Body, storage.ClaimReceiptCoordinates(cmd.Tenant, key))
	defer clear(raw)
	if err != nil {
		return nil, err
	}
	return replayTaskLease(ctx, tx, cmd.ProjectKey, raw, now)
}

const claimReceiptKeyPredicate = `(tenant_id,project_id,principal_id,kind,request_id) =
	(SELECT tenant_id,project_id,principal_id,kind,request_id FROM claim_receipt_key)`

const claimReceiptSelectSQL = `SELECT fingerprint,credential_fingerprint,body,false AS imported
	FROM mantis.command_receipts WHERE ` + claimReceiptKeyPredicate + `
	UNION ALL
	SELECT fingerprint,credential_fingerprint,body,true
	FROM mantis.cutover_claim_receipts WHERE ` + claimReceiptKeyPredicate + `
	ORDER BY imported LIMIT 1`

const findClaimReceiptSQL = `WITH claim_receipt_key(tenant_id,project_id,principal_id,kind,request_id) AS (
	VALUES ($1::text,$2::text,$3::text,$4::text,$5::text)
) ` + claimReceiptSelectSQL

type claimReceipt struct {
	storage.Receipt
	imported bool
}

// Recovery already holds the credential and grant locks in a fresh repeatable
// read transaction. Read the receipt and its lease without joining the project's write queue.
func readClaimReceiptSnapshot(ctx context.Context, tx pgx.Tx, project storage.ProjectKey, key storage.CommandKey,
	expires time.Time,
) (time.Time, *claimReceipt, error) {
	now, err := taskReadbackTime(ctx, tx, expires)
	if err != nil {
		return time.Time{}, nil, err
	}
	var prior claimReceipt
	err = tx.QueryRow(ctx, findClaimReceiptSQL, project.Tenant, key.Project, key.Principal, key.Kind, key.RequestID).
		Scan(&prior.Fingerprint, &prior.CredentialFingerprint, &prior.Body, &prior.imported)
	if errors.Is(err, pgx.ErrNoRows) {
		return now, nil, nil
	}
	return now, &prior, err
}

// Keep the receipt lookup in a separate statement so it sees commits made
// while the preceding project lock was waiting under Read Committed.
func lockTaskProjectAndClaimReceipt(ctx context.Context, tx pgx.Tx, project storage.ProjectKey, key storage.CommandKey,
	expires time.Time) (string, time.Time, *claimReceipt, error) {
	var batch pgx.Batch
	var policy string
	var now time.Time
	var receipt *claimReceipt
	batch.Queue(lockTaskProjectSQL, project.Tenant, project.Project).QueryRow(func(row pgx.Row) error {
		var err error
		policy, now, err = scanLockedTaskProject(row)
		if err == nil && !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		return err
	})
	batch.Queue(findClaimReceiptSQL, project.Tenant, key.Project, key.Principal, key.Kind, key.RequestID).QueryRow(func(row pgx.Row) error {
		var prior claimReceipt
		err := row.Scan(&prior.Fingerprint, &prior.CredentialFingerprint, &prior.Body, &prior.imported)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err == nil {
			receipt = &prior
		}
		return err
	})
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return "", time.Time{}, nil, err
	}
	return policy, now, receipt, nil
}

func archivedClaimOutcome(cmd storage.TaskClaimCommand, key storage.CommandKey, digest string, prior storage.Receipt) error {
	if prior.Fingerprint != cmd.SQLiteInputSHA256 {
		return claimFault("CONFLICT", "Request ID was used for a different claim.")
	}
	if prior.CredentialFingerprint != digest {
		return claimFault("LEASE_LOST", "The credential used for this claim is no longer active.")
	}
	empty, err := storage.ArchivedClaimIsEmpty(prior.Body, storage.ClaimReceiptKey(cmd.Credential), "", key)
	if err != nil {
		return err
	}
	if empty {
		return nil
	}
	// Staging requires the source to drain active leases. Historical lease
	// credentials are never returned or installed on the target.
	return claimFault("LEASE_LOST", "The original lease ended before the storage cutover.")
}

func replayTaskLease(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, raw []byte, now time.Time) (*storage.TaskLease, error) {
	var lease *storage.TaskLease
	if err := json.Unmarshal(raw, &lease); err != nil || lease == nil {
		return lease, err
	}
	if err := requireActiveTask(ctx, tx, key, lease.TaskID, lease.AgentID, lease.Token, lease.LeaseGeneration, now); err != nil {
		return nil, err
	}
	return lease, nil
}
