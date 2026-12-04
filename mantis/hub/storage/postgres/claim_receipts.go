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

func (r commandReceipts) Save(ctx context.Context, key storage.CommandKey, receipt storage.Receipt) error {
	_, err := r.tx.Exec(ctx, `INSERT INTO mantis.command_receipts
		(tenant_id,project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,body)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
		r.tenant, key.Project, key.Principal, key.Kind, key.RequestID, receipt.Fingerprint, receipt.CredentialFingerprint, receipt.Body)
	return err
}

func claimWithReceipt(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, agent, policy, digest string, now time.Time) (*storage.TaskLease, error) {
	kind := "claim-next"
	if cmd.TaskID != "" {
		kind = "claim-task"
	}
	key := storage.CommandKey{Project: cmd.Project, Principal: agent, Kind: kind, RequestID: cmd.RequestID}
	query, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	return resolveClaimReceipt(ctx, tx, cmd, key, policy, digest, credentialDigest(string(query)), now, false)
}

func resolveClaimReceipt(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, key storage.CommandKey,
	policy, digest, fingerprint string, now time.Time, requireImported bool) (*storage.TaskLease, error) {
	writer := commandReceipts{tx: tx, tenant: cmd.Tenant}
	prior, found, imported, err := writer.findClaim(ctx, key)
	if err != nil {
		return nil, err
	}
	if requireImported && (!found || !imported) {
		return nil, errors.New("the imported handoff is missing its sealed continuation receipt")
	}
	if imported {
		return nil, archivedClaimOutcome(cmd, key, digest, prior)
	}
	if found && prior.Fingerprint != fingerprint {
		return nil, claimFault("CONFLICT", "Request ID was used for a different claim.")
	}
	if found && prior.CredentialFingerprint != digest {
		return nil, claimFault("LEASE_LOST", "The credential used for this claim is no longer active.")
	}
	aead, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(cmd.Credential))
	if err != nil {
		return nil, err
	}
	associated := storage.ClaimReceiptCoordinates(cmd.Tenant, key)
	if found {
		raw, err := aead.Open(nil, nil, prior.Body, associated)
		defer clear(raw)
		if err != nil {
			return nil, err
		}
		return replayTaskLease(ctx, tx, cmd.ProjectKey, raw, now)
	}
	lease, err := selectClaim(ctx, tx, cmd, key.Principal, policy, now)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(lease)
	if err != nil {
		return nil, err
	}
	return lease, writer.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, CredentialFingerprint: digest,
		Body: aead.Seal(nil, nil, raw, associated)})
}

func (r commandReceipts) findClaim(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, bool, error) {
	var receipt storage.Receipt
	var imported bool
	err := r.tx.QueryRow(ctx, `SELECT fingerprint,credential_fingerprint,body,false AS imported FROM mantis.command_receipts
		WHERE tenant_id=$1 AND project_id=$2 AND principal_id=$3 AND kind=$4 AND request_id=$5
		UNION ALL
		SELECT fingerprint,credential_fingerprint,body,true FROM mantis.cutover_claim_receipts
		WHERE tenant_id=$1 AND project_id=$2 AND principal_id=$3 AND kind=$4 AND request_id=$5
		ORDER BY imported LIMIT 1`, r.tenant, key.Project, key.Principal, key.Kind, key.RequestID).
		Scan(&receipt.Fingerprint, &receipt.CredentialFingerprint, &receipt.Body, &imported)
	if errors.Is(err, pgx.ErrNoRows) {
		return receipt, false, false, nil
	}
	return receipt, err == nil, imported, err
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
