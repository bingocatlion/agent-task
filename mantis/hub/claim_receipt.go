package hub

import (
	"context"
	"crypto/cipher"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func claimReceiptKey(bearer string) [32]byte {
	return storage.ClaimReceiptKey(bearer)
}

func (s *Store) executeClaim(ctx context.Context, actor Actor, key storage.CommandKey, input any,
	selectClaim func(*sql.Tx, int64) (*Claim, error)) (*Claim, error) {
	var fingerprint string
	if key.RequestID != "" {
		if !validID(key.RequestID) {
			return nil, fault("VALIDATION", "A valid request ID is required.")
		}
		data, err := json.Marshal(input)
		if err != nil {
			return nil, err
		}
		fingerprint = hash(string(data))
	}
	apply := func(tx *sql.Tx, readbackOnly bool) (*Claim, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return nil, err
		}
		if key.RequestID == "" {
			return selectClaim(tx, now)
		}
		writer := sqlite.Receipts(tx)
		prior, found, err := writer.Find(ctx, key)
		if err != nil {
			return nil, err
		}
		if found {
			return s.replayClaim(ctx, tx, actor, key, fingerprint, prior, now)
		}
		if found, err := replayReturnedPostgresClaim(ctx, tx, actor, key, input); err != nil || found {
			return nil, err
		}
		if readbackOnly {
			return nil, errSQLiteReceiptMissing
		}
		issued, err := selectClaim(tx, now)
		if err != nil {
			return nil, err
		}
		return issued, saveClaimReceipt(ctx, writer, actor, key, fingerprint, issued)
	}
	if key.RequestID != "" {
		// An existing receipt and its lease can be checked in one committed
		// snapshot while another Hub owns the writer slot.
		prior, err := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (*Claim, error) {
			return apply(tx, true)
		})
		if !errors.Is(err, errSQLiteReceiptMissing) {
			return prior, err
		}
	}
	claim, err := commandTx(ctx, s.db, key.RequestID, func(tx *sql.Tx) (*Claim, error) {
		return apply(tx, false)
	})
	return recoverSQLiteCommandReceipt(ctx, s.db, key.RequestID, claim, err, func(tx *sql.Tx, _ error) (*Claim, error) {
		return apply(tx, true)
	})
}

func saveClaimReceipt(ctx context.Context, writer storage.ReceiptWriter, actor Actor, key storage.CommandKey, fingerprint string, issued *Claim) error {
	body, err := sealClaim(actor, key, issued)
	if err != nil {
		return err
	}
	return writer.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, CredentialFingerprint: actor.credentialHash, Body: body})
}

func (s *Store) replayClaim(ctx context.Context, tx *sql.Tx, actor Actor, key storage.CommandKey, fingerprint string,
	prior storage.Receipt, now int64) (*Claim, error) {
	if prior.Fingerprint != fingerprint {
		return nil, fault("CONFLICT", "Request ID was used for a different claim.")
	}
	if prior.CredentialFingerprint != actor.credentialHash {
		return nil, fault("LEASE_LOST", "The credential used for this claim is no longer active.")
	}
	aead, associated, err := claimReceiptCipher(actor, key)
	if err != nil {
		return nil, err
	}
	raw, err := aead.Open(nil, nil, prior.Body, associated)
	if err != nil {
		return nil, err
	}
	var claim *Claim
	if err := json.Unmarshal(raw, &claim); err != nil || claim == nil {
		return claim, err
	}
	if err := s.requireLease(ctx, tx, actor, LeaseInput{
		Project: key.Project, TaskID: claim.ID, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration,
	}, now); err != nil {
		return nil, err
	}
	return claim, nil
}

func sealClaim(actor Actor, key storage.CommandKey, claim *Claim) ([]byte, error) {
	raw, err := json.Marshal(claim)
	if err != nil {
		return nil, err
	}
	aead, associated, err := claimReceiptCipher(actor, key)
	if err != nil {
		return nil, err
	}
	return aead.Seal(nil, nil, raw, associated), nil
}

// The bearer-derived encryption key is distinct from the authentication
// digest. Only the authentication digest is persisted.
func claimReceiptCipher(actor Actor, key storage.CommandKey) (cipher.AEAD, []byte, error) {
	aead, err := storage.NewClaimReceiptCipher(actor.claimReceiptKey)
	return aead, storage.ClaimReceiptCoordinates("", key), err
}
